import crypto from 'node:crypto';
import path from 'node:path';
import { EventEmitter } from 'node:events';

const DEFAULT_FILE_MODE = 0o644;
const DEFAULT_DIR_MODE = 0o755;

const DEFAULT_FAULT_CONFIG = Object.freeze({
    ioDelayMs: { min: 0, max: 0 },
    shortWriteProb: 0,
    eioReadProb: 0,
    eioWriteProb: 0,
    eioSyncProb: 0,
    enospcProb: 0,
    tornWriteOnCrashProb: 0,
    partialUnfsyncedFlushProb: 0,
    shuffleReaddir: false
});

/**
 * Construct a Node-compatible filesystem Error with `.code`, `.syscall`, and `.path`.
 * @param {string} code - POSIX error code (e.g. `'ENOENT'`, `'EIO'`)
 * @param {string} message - Human-readable diagnostic message
 * @param {string} syscall - Syscall name
 * @param {string} targetPath - Normalized file path
 * @returns {Error}
 */
function makeFsError(code, message, syscall, targetPath) {
    const err = new Error(`${code}: ${message}, ${syscall} '${targetPath}'`);
    err.code = code;
    err.syscall = syscall;
    err.path = targetPath;
    return err;
}

/**
 * Normalize a filesystem path onto POSIX `/` roots so Windows/macOS/Linux simulations match identically.
 * @param {string} targetPath - Input path
 * @returns {string}
 */
function normalizeSimPath(targetPath) {
    if (typeof targetPath !== 'string' || targetPath.length === 0) {
        throw makeFsError('ENOENT', 'no such file or directory', 'open', String(targetPath));
    }
    const posixInput = targetPath.replace(/\\/g, '/');
    return path.posix.resolve('/', posixInput);
}

/**
 * Parse open flags into capability booleans.
 * @param {string} flags - Node `fs.open` flag string
 * @returns {{ read: boolean, write: boolean, create: boolean, exclusive: boolean, truncate: boolean, append: boolean }}
 */
function parseOpenFlags(flags) {
    switch (flags) {
        case 'r':
            return { read: true, write: false, create: false, exclusive: false, truncate: false, append: false };
        case 'r+':
            return { read: true, write: true, create: false, exclusive: false, truncate: false, append: false };
        case 'w':
            return { read: false, write: true, create: true, exclusive: false, truncate: true, append: false };
        case 'w+':
            return { read: true, write: true, create: true, exclusive: false, truncate: true, append: false };
        case 'wx':
        case 'xw':
            return { read: false, write: true, create: true, exclusive: true, truncate: true, append: false };
        case 'wx+':
        case 'xw+':
            return { read: true, write: true, create: true, exclusive: true, truncate: true, append: false };
        case 'a':
            return { read: false, write: true, create: true, exclusive: false, truncate: false, append: true };
        case 'a+':
            return { read: true, write: true, create: true, exclusive: false, truncate: false, append: true };
        case 'ax':
        case 'xa':
            return { read: false, write: true, create: true, exclusive: true, truncate: false, append: true };
        case 'ax+':
        case 'xa+':
            return { read: true, write: true, create: true, exclusive: true, truncate: false, append: true };
        default:
            throw new TypeError(`Unsupported SimFS open flag "${flags}"`);
    }
}

/**
 * Create a Node `fs.Stats`-like metadata object for a simulated inode.
 * @param {Object} inode - Internal file or directory inode
 * @returns {Object}
 */
function buildStats(inode) {
    const isDir = inode.type === 'dir';
    return {
        size: isDir ? 0 : inode.volatileData.length,
        mode: inode.mode,
        mtimeMs: inode.mtimeMs,
        isFile: () => !isDir,
        isDirectory: () => isDir,
        isSymbolicLink: () => false
    };
}

/**
 * Simulated `FileHandle` backed by `SimFS` volatile page cache and explicit `sync()` durability boundaries.
 */
export class SimFileHandle {
    /**
     * @param {SimFS} fs - Owning virtual filesystem
     * @param {number} inodeId - Target inode ID
     * @param {string} filePath - Path used when opening this handle
     * @param {string} flags - Open flags string
     * @param {Object} parsedFlags - Parsed capability flags
     */
    constructor(fs, inodeId, filePath, flags, parsedFlags) {
        this._fs = fs;
        this._inodeId = inodeId;
        this.path = filePath;
        this._flags = flags;
        this._caps = parsedFlags;
        this._position = 0;
        this.closed = false;
    }

    /**
     * Ensure the handle is open and return its backing inode.
     * @param {string} syscall - Calling operation name for errors
     * @returns {Object}
     * @private
     */
    _requireInode(syscall) {
        if (this.closed) {
            throw makeFsError('EBADF', 'bad file descriptor', syscall, this.path);
        }
        const inode = this._fs._inodes.get(this._inodeId);
        if (!inode) {
            throw makeFsError('EBADF', 'bad file descriptor', syscall, this.path);
        }
        return inode;
    }

    /**
     * Read up to `length` bytes into `buffer` starting at `offset` from `position`.
     * @param {Buffer|Uint8Array} buffer - Destination buffer
     * @param {number} [offset=0] - Destination buffer offset
     * @param {number} [length=buffer.length - offset] - Maximum bytes to read
     * @param {number|null} [position=null] - File offset (`null` uses and advances internal cursor)
     * @returns {Promise<{ bytesRead: number, buffer: Buffer|Uint8Array }>}
     */
    async read(buffer, offset = 0, length = buffer.length - offset, position = null) {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('read');
            if (!this._caps.read) {
                throw makeFsError('EBADF', 'bad file descriptor', 'read', this.path);
            }
            if (inode.type === 'dir') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'read', this.path);
            }
            this._fs._maybeInjectReadFault('read', this.path);

            const readPos = position === null || position === undefined ? this._position : position;
            if (readPos < 0) {
                throw makeFsError('EINVAL', 'invalid argument', 'read', this.path);
            }
            const available = Math.max(0, inode.volatileData.length - readPos);
            const bytesRead = Math.min(length, available, buffer.length - offset);
            if (bytesRead > 0) {
                inode.volatileData.copy(buffer, offset, readPos, readPos + bytesRead);
                if (position === null || position === undefined) {
                    this._position += bytesRead;
                }
            }
            return { bytesRead, buffer };
        });
    }

    /**
     * Write a Buffer/TypedArray or string to the file's volatile page cache.
     * Supports simulated short writes when `faultConfig.shortWriteProb > 0`.
     * @param {Buffer|Uint8Array|string} data - Bytes or string to write
     * @param {number|string} [offsetOrPos] - Buffer offset (for Buffers) or file position/encoding (for strings)
     * @param {number|string} [length] - Byte length (for Buffers) or encoding (for strings)
     * @param {number|null} [position=null] - File offset (for Buffers)
     * @returns {Promise<{ bytesWritten: number, buffer: Buffer }>}
     */
    async write(data, offsetOrPos, length, position) {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('write');
            if (!this._caps.write) {
                throw makeFsError('EBADF', 'bad file descriptor', 'write', this.path);
            }
            if (inode.type === 'dir') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'write', this.path);
            }
            this._fs._maybeInjectWriteFault('write', this.path);

            let srcBuf;
            let srcOffset;
            let requestedLen;
            let writePos;

            if (typeof data === 'string') {
                const posArg = typeof offsetOrPos === 'number' ? offsetOrPos : null;
                const encoding = typeof offsetOrPos === 'string'
                    ? offsetOrPos
                    : (typeof length === 'string' ? length : 'utf8');
                srcBuf = Buffer.from(data, encoding);
                srcOffset = 0;
                requestedLen = srcBuf.length;
                writePos = posArg;
            } else {
                srcBuf = Buffer.isBuffer(data)
                    ? data
                    : Buffer.from(data.buffer, data.byteOffset, data.byteLength);
                srcOffset = offsetOrPos ?? 0;
                requestedLen = length ?? (srcBuf.length - srcOffset);
                writePos = position ?? null;
            }

            if (srcOffset < 0 || requestedLen < 0 || srcOffset + requestedLen > srcBuf.length) {
                throw new RangeError('SimFileHandle.write offset/length out of range');
            }

            const targetPos = this._caps.append
                ? inode.volatileData.length
                : (writePos === null || writePos === undefined ? this._position : writePos);

            if (targetPos < 0) {
                throw makeFsError('EINVAL', 'invalid argument', 'write', this.path);
            }

            let actualLen = requestedLen;
            if (actualLen > 1 && this._fs._faultConfig.shortWriteProb > 0 &&
                this._fs._rng.chance(this._fs._faultConfig.shortWriteProb)) {
                actualLen = this._fs._rng.nextInt(1, actualLen - 1);
            }

            if (actualLen > 0) {
                const endPos = targetPos + actualLen;
                if (endPos > inode.volatileData.length) {
                    const grown = Buffer.alloc(endPos);
                    inode.volatileData.copy(grown, 0, 0, inode.volatileData.length);
                    inode.volatileData = grown;
                }
                srcBuf.copy(inode.volatileData, targetPos, srcOffset, srcOffset + actualLen);
                inode.dirtyRanges.push({ offset: targetPos, length: actualLen });
                inode.mtimeMs = this._fs._scheduler.now();
                if (this._caps.append) {
                    this._position = inode.volatileData.length;
                } else if (writePos === null || writePos === undefined) {
                    this._position += actualLen;
                }
            }

            return { bytesWritten: actualLen, buffer: srcBuf };
        });
    }

    /**
     * Flush volatile file data or directory entries to the durable disk image.
     * @returns {Promise<void>}
     */
    async sync() {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('fsync');
            this._fs._maybeInjectSyncFault('fsync', this.path);
            this._fs._syncInode(inode);
        });
    }

    /**
     * Flush volatile file data to the durable disk image (equivalent to `sync()` in simulation).
     * @returns {Promise<void>}
     */
    async datasync() {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('fdatasync');
            this._fs._maybeInjectSyncFault('fdatasync', this.path);
            this._fs._syncInode(inode);
        });
    }

    /**
     * Return file or directory metadata for this open handle.
     * @returns {Promise<Object>}
     */
    async stat() {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('fstat');
            return buildStats(inode);
        });
    }

    /**
     * Resize the volatile file contents to `len` bytes.
     * @param {number} [len=0] - New byte length
     * @returns {Promise<void>}
     */
    async truncate(len = 0) {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('ftruncate');
            if (!this._caps.write) {
                throw makeFsError('EBADF', 'bad file descriptor', 'ftruncate', this.path);
            }
            if (inode.type === 'dir') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'ftruncate', this.path);
            }
            this._fs._maybeInjectWriteFault('ftruncate', this.path);

            const targetLen = Math.max(0, Math.floor(len));
            if (targetLen === inode.volatileData.length) {
                return;
            }
            const nextBuf = Buffer.alloc(targetLen);
            const copyLen = Math.min(targetLen, inode.volatileData.length);
            if (copyLen > 0) {
                inode.volatileData.copy(nextBuf, 0, 0, copyLen);
            }
            inode.volatileData = nextBuf;
            inode.dirtyRanges.push({ offset: 0, length: targetLen });
            inode.mtimeMs = this._fs._scheduler.now();
            if (this._position > targetLen) {
                this._position = targetLen;
            }
        });
    }

    /**
     * Read the full volatile contents of this open handle.
     * @param {Object|string} [options] - Encoding string or `{ encoding }` object
     * @returns {Promise<Buffer|string>}
     */
    async readFile(options) {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('read');
            if (!this._caps.read) {
                throw makeFsError('EBADF', 'bad file descriptor', 'read', this.path);
            }
            if (inode.type === 'dir') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'read', this.path);
            }
            this._fs._maybeInjectReadFault('read', this.path);

            const encoding = typeof options === 'string' ? options : options?.encoding;
            const copy = Buffer.from(inode.volatileData);
            return encoding ? copy.toString(encoding) : copy;
        });
    }

    /**
     * Replace or append volatile contents via this open handle.
     * @param {Buffer|Uint8Array|string} data - Data to write
     * @param {Object|string} [options] - Encoding string or `{ encoding }` object
     * @returns {Promise<void>}
     */
    async writeFile(data, options) {
        return this._fs._scheduleIo(() => {
            const inode = this._requireInode('write');
            if (!this._caps.write) {
                throw makeFsError('EBADF', 'bad file descriptor', 'write', this.path);
            }
            if (inode.type === 'dir') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'write', this.path);
            }
            this._fs._maybeInjectWriteFault('write', this.path);

            const encoding = typeof options === 'string' ? options : (options?.encoding ?? 'utf8');
            const buf = Buffer.isBuffer(data)
                ? Buffer.from(data)
                : (ArrayBuffer.isView(data)
                    ? Buffer.from(data.buffer, data.byteOffset, data.byteLength)
                    : Buffer.from(String(data), encoding));

            if (this._caps.append) {
                const start = inode.volatileData.length;
                inode.volatileData = Buffer.concat([inode.volatileData, buf]);
                inode.dirtyRanges.push({ offset: start, length: buf.length });
            } else {
                inode.volatileData = buf;
                inode.dirtyRanges.push({ offset: 0, length: buf.length });
            }
            inode.mtimeMs = this._fs._scheduler.now();
        });
    }

    /**
     * Close the handle. Idempotent across repeated calls.
     * @returns {Promise<void>}
     */
    async close() {
        return this._fs._scheduleIo(() => {
            if (this.closed) {
                return;
            }
            this.closed = true;
            this._fs._openHandles.delete(this);
        });
    }
}

/**
 * Minimal simulated readable stream over a `SimFS` file snapshot.
 */
class SimReadStream extends EventEmitter {
    /**
     * @param {SimFS} fs
     * @param {string} filePath
     * @param {Object} [options={}]
     */
    constructor(fs, filePath, options = {}) {
        super();
        this._fs = fs;
        this._path = filePath;
        this._options = options;
        this._destroyed = false;
        this._start();
    }

    /**
     * @private
     */
    _start() {
        this._fs.readFile(this._path).then(
            (buf) => {
                if (this._destroyed) {
                    return;
                }
                const start = Math.max(0, this._options.start ?? 0);
                const end = this._options.end != null ? Math.min(buf.length - 1, this._options.end) : buf.length - 1;
                const slice = start <= end ? buf.subarray(start, end + 1) : Buffer.alloc(0);
                const highWaterMark = Math.max(1, this._options.highWaterMark ?? 65536);
                for (let off = 0; off < slice.length; off += highWaterMark) {
                    const chunk = slice.subarray(off, Math.min(slice.length, off + highWaterMark));
                    this.emit('data', this._options.encoding ? chunk.toString(this._options.encoding) : chunk);
                }
                this.emit('end');
                this.emit('close');
            },
            (err) => {
                if (!this._destroyed) {
                    this.emit('error', err);
                    this.emit('close');
                }
            }
        );
    }

    /**
     * Destroy the stream early.
     * @param {Error} [err]
     */
    destroy(err) {
        this._destroyed = true;
        if (err) {
            this.emit('error', err);
        }
        this.emit('close');
        return this;
    }
}

/**
 * Minimal simulated writable stream writing into `SimFS` volatile cache on `end()`.
 */
class SimWriteStream extends EventEmitter {
    /**
     * @param {SimFS} fs
     * @param {string} filePath
     * @param {Object} [options={}]
     */
    constructor(fs, filePath, options = {}) {
        super();
        this._fs = fs;
        this._path = filePath;
        this._options = options;
        this._chunks = [];
        this._ended = false;
        this._destroyed = false;
    }

    /**
     * Queue a chunk for writing.
     * @param {Buffer|string} chunk
     * @param {string} [encoding='utf8']
     * @param {Function} [cb]
     * @returns {boolean}
     */
    write(chunk, encoding = 'utf8', cb) {
        const callback = typeof encoding === 'function' ? encoding : cb;
        const enc = typeof encoding === 'string' ? encoding : 'utf8';
        if (this._destroyed || this._ended) {
            const err = makeFsError('ERR_STREAM_WRITE_AFTER_END', 'write after end', 'write', this._path);
            if (callback) {
                callback(err);
            } else {
                this.emit('error', err);
            }
            return false;
        }
        this._chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), enc));
        if (callback) {
            this._fs._scheduler.setImmediate(callback);
        }
        return true;
    }

    /**
     * Flush buffered chunks to `SimFS` and emit `finish`/`close`.
     * @param {Buffer|string|Function} [chunk]
     * @param {string|Function} [encoding]
     * @param {Function} [cb]
     */
    end(chunk, encoding, cb) {
        let callback = cb;
        if (typeof chunk === 'function') {
            callback = chunk;
        } else if (chunk !== undefined) {
            this.write(chunk, typeof encoding === 'string' ? encoding : 'utf8');
            if (typeof encoding === 'function') {
                callback = encoding;
            }
        }
        this._ended = true;
        const payload = Buffer.concat(this._chunks);
        const flags = this._options.flags || 'w';
        this._fs.open(this._path, flags).then(async (handle) => {
            try {
                await handle.writeFile(payload);
            } finally {
                await handle.close();
            }
        }).then(
            () => {
                if (callback) {
                    callback();
                }
                this.emit('finish');
                this.emit('close');
            },
            (err) => {
                if (callback) {
                    callback(err);
                }
                this.emit('error', err);
                this.emit('close');
            }
        );
    }

    /**
     * Destroy the writable stream.
     * @param {Error} [err]
     */
    destroy(err) {
        this._destroyed = true;
        if (err) {
            this.emit('error', err);
        }
        this.emit('close');
        return this;
    }
}

/**
 * Crash-consistent in-memory virtual filesystem separating volatile page cache
 * from durable disk state, with configurable fault injection.
 */
export class SimFS {
    /**
     * @param {import('./SimScheduler.js').SimScheduler} scheduler - Virtual clock & I/O scheduler
     * @param {import('./SimRng.js').SimRng} rng - Seeded PRNG for fault injection & ordering
     * @param {Object} [options={}]
     * @param {Object} [options.faultConfig={}] - Initial fault probabilities and I/O latency bounds
     */
    constructor(scheduler, rng, options = {}) {
        this._scheduler = scheduler;
        this._rng = rng;
        this._faultConfig = {
            ...DEFAULT_FAULT_CONFIG,
            ...(options.faultConfig || {}),
            ioDelayMs: {
                ...DEFAULT_FAULT_CONFIG.ioDelayMs,
                ...(options.faultConfig?.ioDelayMs || {})
            }
        };
        this._nextInodeId = 2;
        this._inodes = new Map();
        this._openHandles = new Set();

        // Root `/` exists durably from boot.
        this._inodes.set(1, {
            id: 1,
            type: 'dir',
            volatileEntries: new Map(),
            durableEntries: new Map(),
            mode: DEFAULT_DIR_MODE,
            mtimeMs: this._scheduler.now()
        });
    }

    /**
     * Merge new fault-injection parameters into the active configuration.
     * @param {Object} partial - Partial fault configuration overrides
     */
    setFaultConfig(partial) {
        if (!partial || typeof partial !== 'object') {
            return;
        }
        const nextDelay = partial.ioDelayMs
            ? { ...this._faultConfig.ioDelayMs, ...partial.ioDelayMs }
            : this._faultConfig.ioDelayMs;
        this._faultConfig = {
            ...this._faultConfig,
            ...partial,
            ioDelayMs: nextDelay
        };
    }

    /**
     * Return the number of currently open file/directory handles.
     * @returns {number}
     */
    openHandleCount() {
        return this._openHandles.size;
    }

    /**
     * Open a file (or directory with `'r'`) and return a `SimFileHandle`.
     * @param {string} filePath - Target path
     * @param {string} [flags='r'] - POSIX/Node open flags
     * @returns {Promise<SimFileHandle>}
     */
    async open(filePath, flags = 'r') {
        const norm = normalizeSimPath(filePath);
        const caps = parseOpenFlags(flags);
        return this._scheduleIo(() => {
            if (norm === '/') {
                if (caps.write || caps.truncate || caps.exclusive) {
                    throw makeFsError('EISDIR', 'illegal operation on a directory', 'open', norm);
                }
                const handle = new SimFileHandle(this, 1, norm, flags, caps);
                this._openHandles.add(handle);
                return handle;
            }

            const { parent, name, inode } = this._lookup(norm, 'open');
            if (inode) {
                if (caps.exclusive) {
                    throw makeFsError('EEXIST', 'file already exists', 'open', norm);
                }
                if (inode.type === 'dir') {
                    if (caps.write || caps.truncate) {
                        throw makeFsError('EISDIR', 'illegal operation on a directory', 'open', norm);
                    }
                    const handle = new SimFileHandle(this, inode.id, norm, flags, caps);
                    this._openHandles.add(handle);
                    return handle;
                }
                if (caps.truncate) {
                    inode.volatileData = Buffer.alloc(0);
                    inode.dirtyRanges.push({ offset: 0, length: 0 });
                    inode.mtimeMs = this._scheduler.now();
                }
                const handle = new SimFileHandle(this, inode.id, norm, flags, caps);
                this._openHandles.add(handle);
                return handle;
            }

            if (!caps.create) {
                throw makeFsError('ENOENT', 'no such file or directory', 'open', norm);
            }

            const newInode = this._createFileInode();
            parent.volatileEntries.set(name, newInode.id);
            parent.mtimeMs = this._scheduler.now();
            const handle = new SimFileHandle(this, newInode.id, norm, flags, caps);
            this._openHandles.add(handle);
            return handle;
        });
    }

    /**
     * Read the full volatile contents of a file.
     * @param {string} filePath - Target file path
     * @param {Object|string} [options] - Encoding string or `{ encoding }` object
     * @returns {Promise<Buffer|string>}
     */
    async readFile(filePath, options) {
        const handle = await this.open(filePath, 'r');
        try {
            return await handle.readFile(options);
        } finally {
            await handle.close();
        }
    }

    /**
     * Write data to a file's volatile page cache (creating or truncating as needed).
     * @param {string} filePath - Target file path
     * @param {Buffer|Uint8Array|string} data - Data to write
     * @param {Object|string} [options] - Encoding string or `{ encoding, flag }` object
     * @returns {Promise<void>}
     */
    async writeFile(filePath, data, options) {
        const flag = typeof options === 'object' && options?.flag ? options.flag : 'w';
        const handle = await this.open(filePath, flag);
        try {
            await handle.writeFile(data, options);
        } finally {
            await handle.close();
        }
    }

    /**
     * Retrieve metadata for a file or directory.
     * @param {string} filePath - Target path
     * @returns {Promise<Object>}
     */
    async stat(filePath) {
        const norm = normalizeSimPath(filePath);
        return this._scheduleIo(() => {
            const { inode } = this._lookup(norm, 'stat');
            if (!inode) {
                throw makeFsError('ENOENT', 'no such file or directory', 'stat', norm);
            }
            return buildStats(inode);
        });
    }

    /**
     * Atomically move/rename a volatile directory entry.
     * Durable persistence requires `fsyncDirectory` (opening parent directory and calling `sync()`).
     * @param {string} oldPath - Existing source path
     * @param {string} newPath - Destination path
     * @returns {Promise<void>}
     */
    async rename(oldPath, newPath) {
        const srcNorm = normalizeSimPath(oldPath);
        const dstNorm = normalizeSimPath(newPath);
        return this._scheduleIo(() => {
            if (srcNorm === '/' || dstNorm === '/') {
                throw makeFsError('EBUSY', 'resource busy or locked', 'rename', srcNorm);
            }
            const src = this._lookup(srcNorm, 'rename');
            if (!src.inode) {
                throw makeFsError('ENOENT', 'no such file or directory', 'rename', srcNorm);
            }
            if (srcNorm === dstNorm) {
                return;
            }
            // Prevent moving a directory inside its own subtree.
            if (src.inode.type === 'dir' && dstNorm.startsWith(`${srcNorm}/`)) {
                throw makeFsError('EINVAL', 'invalid argument', 'rename', dstNorm);
            }

            const dst = this._lookup(dstNorm, 'rename');
            if (dst.inode) {
                if (src.inode.type === 'dir' && dst.inode.type !== 'dir') {
                    throw makeFsError('ENOTDIR', 'not a directory', 'rename', dstNorm);
                }
                if (src.inode.type !== 'dir' && dst.inode.type === 'dir') {
                    throw makeFsError('EISDIR', 'illegal operation on a directory', 'rename', dstNorm);
                }
                if (dst.inode.type === 'dir' && dst.inode.volatileEntries.size > 0) {
                    throw makeFsError('ENOTEMPTY', 'directory not empty', 'rename', dstNorm);
                }
            }

            src.parent.volatileEntries.delete(src.name);
            dst.parent.volatileEntries.set(dst.name, src.inode.id);
            const now = this._scheduler.now();
            src.parent.mtimeMs = now;
            dst.parent.mtimeMs = now;
        });
    }

    /**
     * Remove a volatile file entry from its parent directory.
     * @param {string} filePath - Target file path
     * @returns {Promise<void>}
     */
    async unlink(filePath) {
        const norm = normalizeSimPath(filePath);
        return this._scheduleIo(() => {
            if (norm === '/') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'unlink', norm);
            }
            const { parent, name, inode } = this._lookup(norm, 'unlink');
            if (!inode) {
                throw makeFsError('ENOENT', 'no such file or directory', 'unlink', norm);
            }
            if (inode.type === 'dir') {
                throw makeFsError('EISDIR', 'illegal operation on a directory', 'unlink', norm);
            }
            parent.volatileEntries.delete(name);
            parent.mtimeMs = this._scheduler.now();
        });
    }

    /**
     * Create a directory (or hierarchy when `options.recursive` is true).
     * @param {string} dirPath - Directory path to create
     * @param {Object} [options={}]
     * @param {boolean} [options.recursive=false] - Create missing parent directories
     * @param {number} [options.mode=0o755] - Directory mode
     * @returns {Promise<string|undefined>}
     */
    async mkdir(dirPath, options = {}) {
        const norm = normalizeSimPath(dirPath);
        const recursive = Boolean(options.recursive);
        const mode = options.mode ?? DEFAULT_DIR_MODE;
        return this._scheduleIo(() => {
            if (norm === '/') {
                if (recursive) {
                    return undefined;
                }
                throw makeFsError('EEXIST', 'file already exists', 'mkdir', norm);
            }

            const parts = norm.split('/').filter(Boolean);
            let cur = this._inodes.get(1);
            let firstCreated;

            for (let i = 0; i < parts.length; i++) {
                const part = parts[i];
                const isLast = i === parts.length - 1;
                const childId = cur.volatileEntries.get(part);

                if (childId === undefined) {
                    if (!isLast && !recursive) {
                        throw makeFsError('ENOENT', 'no such file or directory', 'mkdir', norm);
                    }
                    const dirInode = this._createDirInode(mode);
                    cur.volatileEntries.set(part, dirInode.id);
                    cur.mtimeMs = this._scheduler.now();
                    if (firstCreated === undefined) {
                        firstCreated = `/${parts.slice(0, i + 1).join('/')}`;
                    }
                    cur = dirInode;
                } else {
                    const child = this._inodes.get(childId);
                    if (child.type !== 'dir') {
                        throw makeFsError(isLast ? 'EEXIST' : 'ENOTDIR', 'not a directory', 'mkdir', norm);
                    }
                    if (isLast && !recursive) {
                        throw makeFsError('EEXIST', 'file already exists', 'mkdir', norm);
                    }
                    cur = child;
                }
            }
            return firstCreated;
        });
    }

    /**
     * List entries in a directory (sorted deterministically, or shuffled if `faultConfig.shuffleReaddir`).
     * @param {string} dirPath - Directory path
     * @param {Object} [options={}]
     * @param {boolean} [options.withFileTypes=false] - Return Dirent-like objects instead of strings
     * @returns {Promise<Array<string|Object>>}
     */
    async readdir(dirPath, options = {}) {
        const norm = normalizeSimPath(dirPath);
        const withFileTypes = Boolean(options.withFileTypes);
        return this._scheduleIo(() => {
            const { inode } = this._lookup(norm, 'scandir');
            if (!inode) {
                throw makeFsError('ENOENT', 'no such file or directory', 'scandir', norm);
            }
            if (inode.type !== 'dir') {
                throw makeFsError('ENOTDIR', 'not a directory', 'scandir', norm);
            }
            const names = Array.from(inode.volatileEntries.keys()).sort();
            if (this._faultConfig.shuffleReaddir) {
                this._rng.shuffle(names);
            }
            if (!withFileTypes) {
                return names;
            }
            return names.map((name) => {
                const child = this._inodes.get(inode.volatileEntries.get(name));
                const isDir = child?.type === 'dir';
                return {
                    name,
                    isFile: () => !isDir,
                    isDirectory: () => isDir,
                    isSymbolicLink: () => false
                };
            });
        });
    }

    /**
     * Remove a file or directory (optionally recursive and force-ignoring ENOENT).
     * @param {string} targetPath - Path to delete
     * @param {Object} [options={}]
     * @param {boolean} [options.recursive=false] - Recursively delete directory contents
     * @param {boolean} [options.force=false] - Ignore missing path errors
     * @returns {Promise<void>}
     */
    async rm(targetPath, options = {}) {
        const norm = normalizeSimPath(targetPath);
        const recursive = Boolean(options.recursive);
        const force = Boolean(options.force);
        return this._scheduleIo(() => {
            if (norm === '/') {
                throw makeFsError('EBUSY', 'cannot remove root directory', 'rm', norm);
            }
            let lookup;
            try {
                lookup = this._lookup(norm, 'rm');
            } catch (err) {
                if (force && (err.code === 'ENOENT' || err.code === 'ENOTDIR')) {
                    return;
                }
                throw err;
            }
            if (!lookup.inode) {
                if (force) {
                    return;
                }
                throw makeFsError('ENOENT', 'no such file or directory', 'rm', norm);
            }
            if (lookup.inode.type === 'dir') {
                if (!recursive) {
                    throw makeFsError('EISDIR', 'is a directory', 'rm', norm);
                }
                this._removeSubtreeVolatile(lookup.inode);
            }
            lookup.parent.volatileEntries.delete(lookup.name);
            lookup.parent.mtimeMs = this._scheduler.now();
        });
    }

    /**
     * Create a unique temporary directory prefixed by `prefix` using deterministic RNG bytes.
     * @param {string} prefix - Directory prefix path
     * @returns {Promise<string>} Created directory path
     */
    async mkdtemp(prefix) {
        const suffix = this._rng.randomBytes(4).toString('hex');
        const fullPath = normalizeSimPath(`${prefix}${suffix}`);
        await this.mkdir(fullPath, { recursive: false });
        return fullPath;
    }

    /**
     * Update POSIX permission bits on an existing file or directory.
     * @param {string} filePath - Target path
     * @param {number} mode - New permission mode
     * @returns {Promise<void>}
     */
    async chmod(filePath, mode) {
        const norm = normalizeSimPath(filePath);
        return this._scheduleIo(() => {
            const { inode } = this._lookup(norm, 'chmod');
            if (!inode) {
                throw makeFsError('ENOENT', 'no such file or directory', 'chmod', norm);
            }
            inode.mode = mode;
        });
    }

    /**
     * Verify `filePath` exists and return its normalized canonical path.
     * @param {string} filePath - Target path
     * @returns {Promise<string>}
     */
    async realpath(filePath) {
        const norm = normalizeSimPath(filePath);
        return this._scheduleIo(() => {
            const { inode } = this._lookup(norm, 'realpath');
            if (!inode) {
                throw makeFsError('ENOENT', 'no such file or directory', 'realpath', norm);
            }
            return norm;
        });
    }

    /**
     * Create a simulated readable stream for `filePath`.
     * @param {string} filePath - Target file path
     * @param {Object} [options] - Stream options (`start`, `end`, `encoding`, `highWaterMark`)
     * @returns {SimReadStream}
     */
    createReadStream(filePath, options) {
        return new SimReadStream(this, filePath, options);
    }

    /**
     * Create a simulated writable stream for `filePath`.
     * @param {string} filePath - Target file path
     * @param {Object} [options] - Stream options (`flags`)
     * @returns {SimWriteStream}
     */
    createWriteStream(filePath, options) {
        return new SimWriteStream(this, filePath, options);
    }

    /**
     * Flip one bit in a file's durable and volatile contents to exercise checksum verification.
     * @param {string} filePath - Existing non-empty file path
     * @param {number|null} [byteOffset=null] - Byte offset to corrupt (`null` picks deterministically via RNG)
     */
    injectBitrot(filePath, byteOffset = null) {
        const norm = normalizeSimPath(filePath);
        const { inode } = this._lookup(norm, 'bitrot');
        if (!inode || inode.type !== 'file') {
            throw makeFsError('ENOENT', 'no such file', 'bitrot', norm);
        }
        const len = Math.min(inode.durableData.length, inode.volatileData.length);
        if (len === 0) {
            throw new RangeError(`Cannot inject bitrot into empty file "${norm}"`);
        }
        const off = byteOffset === null || byteOffset === undefined
            ? this._rng.nextInt(0, len - 1)
            : byteOffset;
        if (!Number.isSafeInteger(off) || off < 0 || off >= len) {
            throw new RangeError(`Bitrot offset ${off} out of bounds [0, ${len})`);
        }
        const mask = 1 << this._rng.nextInt(0, 7);
        inode.durableData[off] ^= mask;
        inode.volatileData[off] ^= mask;
    }

    /**
     * Simulate sudden power loss: invalidate all open handles, discard un-fsynced page cache
     * (subject to configurable partial/torn writeback faults), and GC unreachable inodes.
     */
    crash() {
        for (const handle of this._openHandles) {
            handle.closed = true;
        }
        this._openHandles.clear();

        for (const inode of this._inodes.values()) {
            if (inode.type === 'dir') {
                if (this._faultConfig.partialUnfsyncedFlushProb > 0 &&
                    this._rng.chance(this._faultConfig.partialUnfsyncedFlushProb)) {
                    inode.durableEntries = new Map(inode.volatileEntries);
                }
                inode.volatileEntries = new Map(inode.durableEntries);
                continue;
            }

            if (inode.dirtyRanges.length > 0) {
                if (this._faultConfig.partialUnfsyncedFlushProb > 0 &&
                    this._rng.chance(this._faultConfig.partialUnfsyncedFlushProb)) {
                    inode.durableData = Buffer.from(inode.volatileData);
                } else if (this._faultConfig.tornWriteOnCrashProb > 0 &&
                    this._rng.chance(this._faultConfig.tornWriteOnCrashProb)) {
                    this._applyTornWrite(inode);
                }
            }
            inode.volatileData = Buffer.from(inode.durableData);
            inode.dirtyRanges.length = 0;
        }

        // Reclaim inodes unreachable from durable root `/` so leaked un-fsynced files disappear cleanly.
        const reachable = new Set();
        const stack = [1];
        while (stack.length > 0) {
            const id = stack.pop();
            if (reachable.has(id)) {
                continue;
            }
            reachable.add(id);
            const node = this._inodes.get(id);
            if (node && node.type === 'dir') {
                for (const childId of node.durableEntries.values()) {
                    stack.push(childId);
                }
            }
        }
        for (const id of Array.from(this._inodes.keys())) {
            if (!reachable.has(id)) {
                this._inodes.delete(id);
            }
        }
    }

    /**
     * Compute a deterministic SHA-256 digest of the durable filesystem tree and file contents.
     * @returns {string}
     */
    stateHash() {
        const hash = crypto.createHash('sha256');
        const visit = (dirId, prefix) => {
            const dir = this._inodes.get(dirId);
            const names = Array.from(dir.durableEntries.keys()).sort();
            for (const name of names) {
                const childPath = prefix === '/' ? `/${name}` : `${prefix}/${name}`;
                const childId = dir.durableEntries.get(name);
                const child = this._inodes.get(childId);
                if (!child) {
                    continue;
                }
                if (child.type === 'dir') {
                    hash.update(`D:${childPath}\n`);
                    visit(childId, childPath);
                } else {
                    hash.update(`F:${childPath}:${child.durableData.length}:`);
                    hash.update(child.durableData);
                    hash.update('\n');
                }
            }
        };
        visit(1, '/');
        return hash.digest('hex');
    }

    /**
     * @private
     */
    _scheduleIo(fn) {
        const { min, max } = this._faultConfig.ioDelayMs;
        return this._scheduler.scheduleIo(fn, { minDelayMs: min, maxDelayMs: max });
    }

    /**
     * @private
     */
    _createFileInode() {
        const id = this._nextInodeId++;
        const inode = {
            id,
            type: 'file',
            volatileData: Buffer.alloc(0),
            durableData: Buffer.alloc(0),
            dirtyRanges: [],
            mode: DEFAULT_FILE_MODE,
            mtimeMs: this._scheduler.now()
        };
        this._inodes.set(id, inode);
        return inode;
    }

    /**
     * @private
     */
    _createDirInode(mode = DEFAULT_DIR_MODE) {
        const id = this._nextInodeId++;
        const inode = {
            id,
            type: 'dir',
            volatileEntries: new Map(),
            durableEntries: new Map(),
            mode,
            mtimeMs: this._scheduler.now()
        };
        this._inodes.set(id, inode);
        return inode;
    }

    /**
     * @private
     */
    _syncInode(inode) {
        if (inode.type === 'dir') {
            inode.durableEntries = new Map(inode.volatileEntries);
            return;
        }
        inode.durableData = Buffer.from(inode.volatileData);
        inode.dirtyRanges.length = 0;
    }

    /**
     * Persist only a partial prefix (with optional zeroed tail) of dirty volatile writes into durableData.
     * @private
     */
    _applyTornWrite(inode) {
        const targetLen = inode.volatileData.length;
        const oldLen = inode.durableData.length;
        const nextDurable = Buffer.alloc(Math.max(oldLen, targetLen));
        inode.durableData.copy(nextDurable, 0, 0, oldLen);

        for (const range of inode.dirtyRanges) {
            if (range.length <= 0) {
                continue;
            }
            const partialLen = range.length === 1
                ? 0
                : this._rng.nextInt(0, range.length - 1);
            if (partialLen > 0) {
                inode.volatileData.copy(
                    nextDurable,
                    range.offset,
                    range.offset,
                    range.offset + partialLen
                );
            }
            const zeroTail = range.length - partialLen;
            if (zeroTail > 0 && range.offset + partialLen < nextDurable.length) {
                nextDurable.fill(0, range.offset + partialLen, Math.min(nextDurable.length, range.offset + range.length));
            }
        }
        inode.durableData = nextDurable.subarray(0, targetLen);
    }

    /**
     * @private
     */
    _removeSubtreeVolatile(dirInode) {
        for (const childId of dirInode.volatileEntries.values()) {
            const child = this._inodes.get(childId);
            if (child && child.type === 'dir') {
                this._removeSubtreeVolatile(child);
            }
        }
        dirInode.volatileEntries.clear();
    }

    /**
     * Resolve `normPath` in volatile directory entries, returning `{ parent, name, inode }`.
     * @private
     */
    _lookup(normPath, syscall) {
        if (normPath === '/') {
            return { parent: null, name: '', inode: this._inodes.get(1) };
        }
        const parts = normPath.split('/').filter(Boolean);
        let cur = this._inodes.get(1);
        for (let i = 0; i < parts.length - 1; i++) {
            const childId = cur.volatileEntries.get(parts[i]);
            if (childId === undefined) {
                throw makeFsError('ENOENT', 'no such file or directory', syscall, normPath);
            }
            const child = this._inodes.get(childId);
            if (!child) {
                throw makeFsError('ENOENT', 'no such file or directory', syscall, normPath);
            }
            if (child.type !== 'dir') {
                throw makeFsError('ENOTDIR', 'not a directory', syscall, normPath);
            }
            cur = child;
        }
        const name = parts[parts.length - 1];
        const targetId = cur.volatileEntries.get(name);
        return {
            parent: cur,
            name,
            inode: targetId !== undefined ? (this._inodes.get(targetId) || null) : null
        };
    }

    /**
     * @private
     */
    _maybeInjectReadFault(syscall, targetPath) {
        if (this._faultConfig.eioReadProb > 0 && this._rng.chance(this._faultConfig.eioReadProb)) {
            throw makeFsError('EIO', 'i/o error (simulated read fault)', syscall, targetPath);
        }
    }

    /**
     * @private
     */
    _maybeInjectWriteFault(syscall, targetPath) {
        if (this._faultConfig.enospcProb > 0 && this._rng.chance(this._faultConfig.enospcProb)) {
            throw makeFsError('ENOSPC', 'no space left on device (simulated)', syscall, targetPath);
        }
        if (this._faultConfig.eioWriteProb > 0 && this._rng.chance(this._faultConfig.eioWriteProb)) {
            throw makeFsError('EIO', 'i/o error (simulated write fault)', syscall, targetPath);
        }
    }

    /**
     * @private
     */
    _maybeInjectSyncFault(syscall, targetPath) {
        if (this._faultConfig.eioSyncProb > 0 && this._rng.chance(this._faultConfig.eioSyncProb)) {
            throw makeFsError('EIO', 'i/o error (simulated sync fault)', syscall, targetPath);
        }
    }
}
