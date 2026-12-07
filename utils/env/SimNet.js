import { EventEmitter } from 'node:events';
import net from 'node:net';

/**
 * Create a POSIX-style TCP network error carrying `code` and `syscall`.
 * @param {string} code
 * @param {string} message
 * @param {string} syscall
 * @returns {Error}
 */
function makeNetError(code, message, syscall = 'connect') {
    const err = new Error(`${code}: ${message}`);
    err.code = code;
    err.syscall = syscall;
    return err;
}

/**
 * Normalize an endpoint host pair key symmetrically for partition tracking.
 * @param {string} hostA
 * @param {string} hostB
 * @returns {string}
 */
function normalizePartitionKey(hostA, hostB) {
    const a = String(hostA || '127.0.0.1');
    const b = String(hostB || '127.0.0.1');
    return a <= b ? `${a}|${b}` : `${b}|${a}`;
}

/**
 * In-memory deterministic TCP socket wired to `SimScheduler` and `SimRng`.
 * Preserves byte-stream ordering while simulating chunk fragmentation,
 * transport latency, pause/resume backpressure, idle timeouts, and TCP resets.
 */
export class SimSocket extends EventEmitter {
    /**
     * @param {SimNet} simNet
     * @param {Object} [options={}]
     */
    constructor(simNet, options = {}) {
        super();
        this._simNet = simNet;
        this._peer = null;
        this._connected = Boolean(options.connected);
        this._connecting = Boolean(options.connecting);
        this.localAddress = options.localAddress || '127.0.0.1';
        this.localPort = options.localPort ?? 0;
        this.remoteAddress = options.remoteAddress || '127.0.0.1';
        this.remotePort = options.remotePort ?? 0;

        this.destroyed = false;
        this.writableEnded = false;
        this.readableEnded = false;
        this.writableLength = 0;
        this.highWaterMark = options.highWaterMark ?? 64 * 1024;
        this._needDrain = false;

        this._paused = false;
        this._pausedChunks = [];
        this._pendingEndAfterDrain = false;
        this._nextDeliverAtMs = 0;
        this._preConnectQueue = [];
        this._peerEnded = false;

        this._idleTimeoutMs = 0;
        this._idleTimer = null;
        this._pendingTimers = new Set();

        this._simNet._activeSockets.add(this);
    }

    /**
     * Bind peer socket after handshake completes.
     * @param {SimSocket} peer
     * @private
     */
    _attachPeer(peer) {
        this._peer = peer;
        this._connected = true;
        this._connecting = false;
        this.remoteAddress = peer.localAddress;
        this.remotePort = peer.localPort;
        this._resetIdleTimer();

        if (this._preConnectQueue.length > 0) {
            const items = this._preConnectQueue.splice(0, this._preConnectQueue.length);
            for (const item of items) {
                if (item.type === 'write') {
                    this._transmitBuffer(item.buf, item.cb);
                } else if (item.type === 'end') {
                    this._transmitEnd(item.cb);
                }
            }
        }
    }

    /**
     * Enable/disable Nagle's algorithm (no-op in deterministic simulation).
     * @returns {this}
     */
    setNoDelay() {
        return this;
    }

    /**
     * Configure TCP keepalive (no-op in deterministic simulation).
     * @returns {this}
     */
    setKeepAlive() {
        return this;
    }

    /**
     * Allow the Node.js event loop to exit if idle (no-op in simulation).
     * @returns {this}
     */
    unref() {
        return this;
    }

    /**
     * Configure or clear an idle socket timeout using `SimScheduler`.
     * @param {number} timeoutMs - Timeout in ms (`0` disables)
     * @param {Function} [callback] - Optional one-shot `'timeout'` listener
     * @returns {this}
     */
    setTimeout(timeoutMs, callback) {
        if (typeof callback === 'function') {
            this.once('timeout', callback);
        }
        this._idleTimeoutMs = Number.isFinite(timeoutMs) && timeoutMs > 0 ? timeoutMs : 0;
        this._resetIdleTimer();
        return this;
    }

    /**
     * Reset the idle socket timer on connect or network activity.
     * @private
     */
    _resetIdleTimer() {
        if (this._idleTimer !== null) {
            this._simNet._scheduler.clearTimeout(this._idleTimer);
            this._idleTimer = null;
        }
        if (!this.destroyed && this._connected && this._idleTimeoutMs > 0) {
            this._idleTimer = this._simNet._scheduler.setTimeout(() => {
                this._idleTimer = null;
                if (!this.destroyed) {
                    this.emit('timeout');
                }
            }, this._idleTimeoutMs);
        }
    }

    /**
     * Pause incoming `'data'` events and buffer subsequent deliveries.
     * @returns {this}
     */
    pause() {
        this._paused = true;
        return this;
    }

    /**
     * Resume emitting buffered and future `'data'` events.
     * @returns {this}
     */
    resume() {
        if (!this._paused) {
            return this;
        }
        this._paused = false;
        while (!this._paused && !this.destroyed && this._pausedChunks.length > 0) {
            const chunk = this._pausedChunks.shift();
            this.emit('data', chunk);
        }
        if (!this._paused && !this.destroyed && this._pausedChunks.length === 0 && this._pendingEndAfterDrain) {
            this._pendingEndAfterDrain = false;
            this._finishRemoteEnd();
        }
        return this;
    }

    /**
     * Write data onto the simulated TCP connection.
     * @param {Buffer|Uint8Array|string} chunk
     * @param {string|Function} [encodingOrCb]
     * @param {Function} [cb]
     * @returns {boolean}
     */
    write(chunk, encodingOrCb, cb) {
        let callback = typeof cb === 'function' ? cb : null;
        let encoding = 'utf8';
        if (typeof encodingOrCb === 'function') {
            callback = encodingOrCb;
        } else if (typeof encodingOrCb === 'string') {
            encoding = encodingOrCb;
        }

        if (this.destroyed || this.writableEnded) {
            const err = makeNetError('EPIPE', 'socket write after end/destroy', 'write');
            if (callback) {
                this._scheduleCallback(() => callback(err));
            }
            return false;
        }

        const buf = Buffer.isBuffer(chunk)
            ? Buffer.from(chunk)
            : (ArrayBuffer.isView(chunk)
                ? Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
                : Buffer.from(String(chunk), encoding));

        this._resetIdleTimer();
        this.writableLength += buf.length;
        if (this.writableLength >= this.highWaterMark) {
            this._needDrain = true;
        }

        if (!this._connected) {
            this._preConnectQueue.push({ type: 'write', buf, cb: callback });
            return !this._needDrain;
        }

        this._transmitBuffer(buf, callback);
        return !this._needDrain;
    }

    /**
     * Half-close the writable side of the simulated TCP connection.
     * @param {Buffer|Uint8Array|string|Function} [chunk]
     * @param {string|Function} [encodingOrCb]
     * @param {Function} [cb]
     * @returns {this}
     */
    end(chunk, encodingOrCb, cb) {
        let data = chunk;
        let enc = encodingOrCb;
        let callback = cb;
        if (typeof data === 'function') {
            callback = data;
            data = null;
            enc = undefined;
        } else if (typeof enc === 'function') {
            callback = enc;
            enc = undefined;
        }

        if (data !== undefined && data !== null) {
            this.write(data, enc);
        }
        if (this.writableEnded) {
            if (typeof callback === 'function') {
                this._scheduleCallback(callback);
            }
            return this;
        }
        this.writableEnded = true;

        if (!this._connected) {
            this._preConnectQueue.push({ type: 'end', cb: callback });
            return this;
        }

        this._transmitEnd(callback);
        return this;
    }

    /**
     * Close the socket immediately, optionally emitting an `'error'` before `'close'`.
     * @param {Error} [err]
     * @returns {this}
     */
    destroy(err = undefined) {
        if (this.destroyed) {
            return this;
        }
        this.destroyed = true;
        this.writableEnded = true;
        this._connected = false;
        this._connecting = false;
        this._simNet._activeSockets.delete(this);

        if (this._idleTimer !== null) {
            this._simNet._scheduler.clearTimeout(this._idleTimer);
            this._idleTimer = null;
        }
        for (const tid of this._pendingTimers) {
            this._simNet._scheduler.clearTimeout(tid);
        }
        this._pendingTimers.clear();
        this._pausedChunks.length = 0;

        const hadErr = Boolean(err);
        if (err) {
            this._scheduleCallback(() => {
                if (this.listenerCount('error') > 0) {
                    this.emit('error', err);
                }
                this.emit('close', true);
            });
        } else {
            this._scheduleCallback(() => {
                this.emit('close', hadErr);
            });
        }

        const peer = this._peer;
        this._peer = null;
        if (peer && !peer.destroyed) {
            peer._peer = null;
            peer._deliverPeerClose(hadErr);
        }
        return this;
    }

    /**
     * Schedule an inline callback on `SimScheduler` tracked by this socket.
     * @param {Function} fn
     * @param {number} [delayMs=0]
     * @private
     */
    _scheduleCallback(fn, delayMs = 0) {
        let tid = null;
        tid = this._simNet._scheduler.setTimeout(() => {
            this._pendingTimers.delete(tid);
            fn();
        }, delayMs);
        this._pendingTimers.add(tid);
    }

    /**
     * Compute deterministic next delivery timestamp preserving strict TCP byte ordering.
     * @returns {number}
     * @private
     */
    _reserveDeliveryTime() {
        const delayMs = this._simNet._sampleLatencyMs();
        const minAt = this._simNet._scheduler.now() + delayMs;
        const at = Math.max(minAt, this._nextDeliverAtMs);
        this._nextDeliverAtMs = at;
        return Math.max(0, at - this._simNet._scheduler.now());
    }

    /**
     * Slice `buf` into deterministic chunks and schedule ordered delivery to `_peer`.
     * @param {Buffer} buf
     * @param {Function|null} callback
     * @private
     */
    _transmitBuffer(buf, callback) {
        const peer = this._peer;
        if (!peer || peer.destroyed || this._simNet.isPartitioned(this.localAddress, this.remoteAddress)) {
            const err = makeNetError('ECONNRESET', 'connection reset by simulated network partition', 'write');
            if (callback) {
                this._scheduleCallback(() => callback(err));
            }
            this.destroy(err);
            return;
        }

        if (this._simNet._faultConfig.resetProb > 0 && this._simNet._rng.chance(this._simNet._faultConfig.resetProb)) {
            const err = makeNetError('ECONNRESET', 'connection reset (simulated fault)', 'write');
            if (callback) {
                this._scheduleCallback(() => callback(err));
            }
            this.destroy(err);
            return;
        }

        const maxChunk = this._simNet._faultConfig.maxChunkBytes;
        const slices = [];
        if (maxChunk > 0 && buf.length > maxChunk) {
            let offset = 0;
            while (offset < buf.length) {
                const sz = this._simNet._rng.nextInt(1, Math.min(maxChunk, buf.length - offset));
                slices.push(buf.subarray(offset, offset + sz));
                offset += sz;
            }
        } else {
            slices.push(buf);
        }

        for (let i = 0; i < slices.length; i++) {
            const slice = slices[i];
            const isLast = i === slices.length - 1;
            const waitMs = this._reserveDeliveryTime();
            this._scheduleCallback(() => {
                if (this.destroyed) {
                    if (isLast && callback) {
                        callback(makeNetError('ECONNRESET', 'socket destroyed before flush', 'write'));
                    }
                    return;
                }
                this.writableLength = Math.max(0, this.writableLength - slice.length);
                const shouldEmitDrain = isLast && this._needDrain && this.writableLength < this.highWaterMark;
                if (shouldEmitDrain) {
                    this._needDrain = false;
                }
                if (peer && !peer.destroyed && !peer.readableEnded) {
                    if (this._simNet.isPartitioned(this.localAddress, this.remoteAddress)) {
                        this.destroy(makeNetError('ECONNRESET', 'network partition during transit', 'write'));
                        return;
                    }
                    peer._receiveChunk(slice);
                }
                if (isLast && callback) {
                    callback();
                }
                if (shouldEmitDrain) {
                    this.emit('drain');
                }
            }, waitMs);
        }
    }

    /**
     * Schedule ordered FIN delivery to `_peer`.
     * @param {Function|null} callback
     * @private
     */
    _transmitEnd(callback) {
        const peer = this._peer;
        const waitMs = this._reserveDeliveryTime();
        this._scheduleCallback(() => {
            if (typeof callback === 'function') {
                callback();
            }
            if (peer && !peer.destroyed) {
                peer._receiveRemoteEnd();
            }
        }, waitMs);
    }

    /**
     * Receive a delivered chunk from the peer socket, respecting `pause()` buffering.
     * @param {Buffer} chunk
     * @private
     */
    _receiveChunk(chunk) {
        if (this.destroyed || this.readableEnded) {
            return;
        }
        this._resetIdleTimer();
        if (this._paused) {
            this._pausedChunks.push(chunk);
            return;
        }
        this.emit('data', chunk);
    }

    /**
     * Handle FIN received from peer after all queued data has been delivered.
     * @private
     */
    _receiveRemoteEnd() {
        if (this.destroyed || this.readableEnded) {
            return;
        }
        if (this._paused && this._pausedChunks.length > 0) {
            this._pendingEndAfterDrain = true;
            return;
        }
        this._finishRemoteEnd();
    }

    /**
     * Emit `'end'` and complete socket teardown once peer closes.
     * @private
     */
    _finishRemoteEnd() {
        if (this.readableEnded) {
            return;
        }
        this.readableEnded = true;
        this.emit('end');
        if (this.writableEnded && !this.destroyed) {
            this.destroy();
        }
    }

    /**
     * Handle abrupt peer destruction without emitting `'end'` cleanly when `hadError`.
     * @param {boolean} hadError
     * @private
     */
    _deliverPeerClose(hadError) {
        const waitMs = this._reserveDeliveryTime();
        this._scheduleCallback(() => {
            if (this.destroyed) {
                return;
            }
            if (hadError) {
                this.destroy(makeNetError('ECONNRESET', 'peer socket reset', 'read'));
            } else {
                this._receiveRemoteEnd();
                if (!this.destroyed) {
                    this.destroy();
                }
            }
        }, waitMs);
    }
}

/**
 * Deterministic in-memory TCP listening server registered on `SimNet`.
 */
export class SimServer extends EventEmitter {
    /**
     * @param {SimNet} simNet
     * @param {(socket: SimSocket) => void} [connectionListener]
     */
    constructor(simNet, connectionListener = null) {
        super();
        this._simNet = simNet;
        this._host = '127.0.0.1';
        this._port = 0;
        this.listening = false;
        if (typeof connectionListener === 'function') {
            this.on('connection', connectionListener);
        }
    }

    /**
     * Start listening for simulated TCP connections on `(host, port)`.
     * @param {number} [port=0] - Port number (`0` allocates a deterministic ephemeral port)
     * @param {string|Function} [hostOrCb] - Bind host or listening callback
     * @param {Function} [cb] - Listening callback
     * @returns {this}
     */
    listen(port = 0, hostOrCb = '127.0.0.1', cb = undefined) {
        let host = '127.0.0.1';
        let callback = cb;
        if (typeof hostOrCb === 'function') {
            callback = hostOrCb;
        } else if (typeof hostOrCb === 'string' && hostOrCb.length > 0) {
            host = hostOrCb;
        }

        const resolvedPort = port === 0 ? this._simNet._allocatePort() : Number(port);
        const key = `${host}:${resolvedPort}`;
        if (this._simNet._servers.has(key)) {
            const err = makeNetError('EADDRINUSE', `address already in use ${key}`, 'listen');
            this._simNet._scheduler.setImmediate(() => this.emit('error', err));
            return this;
        }

        this._host = host;
        this._port = resolvedPort;
        this.listening = true;
        this._simNet._servers.set(key, this);

        this._simNet._scheduler.setImmediate(() => {
            if (typeof callback === 'function') {
                callback();
            }
            this.emit('listening');
        });
        return this;
    }

    /**
     * Return bound simulated endpoint address metadata.
     * @returns {{ address: string, port: number, family: 'IPv4' }|null}
     */
    address() {
        if (!this.listening) {
            return null;
        }
        return {
            address: this._host,
            port: this._port,
            family: 'IPv4'
        };
    }

    /**
     * Allow event loop to exit (no-op in simulation).
     * @returns {this}
     */
    unref() {
        return this;
    }

    /**
     * Stop listening for new simulated connections.
     * @param {Function} [cb]
     * @returns {this}
     */
    close(cb) {
        const key = `${this._host}:${this._port}`;
        this._simNet._servers.delete(key);
        this.listening = false;
        this._simNet._scheduler.setImmediate(() => {
            if (typeof cb === 'function') {
                cb();
            }
            this.emit('close');
        });
        return this;
    }
}

/**
 * Deterministic in-memory network fabric implementing `node:net`-compatible
 * `createServer`, `connect`, and `isIP` plus latency, chunking, resets, and partitions.
 */
export class SimNet {
    /**
     * @param {import('./SimScheduler.js').SimScheduler} scheduler
     * @param {import('./SimRng.js').SimRng} rng
     * @param {Object} [options={}]
     * @param {Object} [options.faultConfig={}]
     */
    constructor(scheduler, rng, options = {}) {
        this._scheduler = scheduler;
        this._rng = rng;
        this._servers = new Map();
        this._activeSockets = new Set();
        this._partitions = new Set();
        this._nextEphemeralPort = 40000;
        this._faultConfig = {
            latencyMs: { min: 0, max: 0 },
            maxChunkBytes: 0,
            resetProb: 0,
            ...(options.faultConfig || {})
        };
    }

    /**
     * Update active network fault/latency injection configuration.
     * @param {Object} partial
     */
    setFaultConfig(partial = {}) {
        this._faultConfig = {
            ...this._faultConfig,
            ...partial
        };
    }

    /**
     * Drop and block packets between `hostA` and `hostB` symmetrically.
     * @param {string} hostA
     * @param {string} hostB
     */
    partition(hostA, hostB) {
        this._partitions.add(normalizePartitionKey(hostA, hostB));
    }

    /**
     * Restore connectivity between `hostA` and `hostB`.
     * @param {string} hostA
     * @param {string} hostB
     */
    heal(hostA, hostB) {
        this._partitions.delete(normalizePartitionKey(hostA, hostB));
    }

    /**
     * Remove all active network partitions.
     */
    clearPartitions() {
        this._partitions.clear();
    }

    /**
     * Return whether traffic between `hostA` and `hostB` is currently partitioned.
     * @param {string} hostA
     * @param {string} hostB
     * @returns {boolean}
     */
    isPartitioned(hostA, hostB) {
        return this._partitions.has(normalizePartitionKey(hostA, hostB));
    }

    /**
     * Forcibly reset all active sockets attached to `(host, port)` with `ECONNRESET`.
     * @param {string} host
     * @param {number} port
     */
    resetAllConnections(host, port) {
        const targetPort = Number(port);
        for (const sock of [...this._activeSockets]) {
            const matchesLocal = sock.localPort === targetPort && (!host || sock.localAddress === host || sock.localAddress === '0.0.0.0');
            const matchesRemote = sock.remotePort === targetPort && (!host || sock.remoteAddress === host);
            if (matchesLocal || matchesRemote) {
                sock.destroy(makeNetError('ECONNRESET', 'connection reset by simulated endpoint crash', 'read'));
            }
        }
    }

    /**
     * Allocate a deterministic ephemeral client/server port.
     * @returns {number}
     * @private
     */
    _allocatePort() {
        const port = this._nextEphemeralPort;
        this._nextEphemeralPort += 1;
        return port;
    }

    /**
     * Sample simulated one-way packet delivery latency in virtual milliseconds.
     * @returns {number}
     * @private
     */
    _sampleLatencyMs() {
        const cfg = this._faultConfig.latencyMs;
        if (!cfg) {
            return 0;
        }
        if (typeof cfg === 'number') {
            return Math.max(0, Math.floor(cfg));
        }
        const low = Math.max(0, Math.floor(cfg.min ?? 0));
        const high = Math.max(low, Math.floor(cfg.max ?? low));
        return high > low ? this._rng.nextInt(low, high) : low;
    }

    /**
     * Create a deterministic in-memory TCP server.
     * @param {(socket: SimSocket) => void} [connectionListener]
     * @returns {SimServer}
     */
    createServer(connectionListener) {
        return new SimServer(this, connectionListener);
    }

    /**
     * Open a simulated TCP connection matching `net.connect` semantics.
     * @param {number|Object} portOrOptions
     * @param {string|Function} [hostOrCb]
     * @param {Function} [cb]
     * @returns {SimSocket}
     */
    connect(portOrOptions, hostOrCb, cb) {
        let host = '127.0.0.1';
        let port = 0;
        let localAddress = '127.0.0.1';
        let connectListener = null;

        if (typeof portOrOptions === 'object' && portOrOptions !== null) {
            port = Number(portOrOptions.port);
            host = portOrOptions.host || '127.0.0.1';
            localAddress = portOrOptions.localAddress || '127.0.0.1';
            if (typeof hostOrCb === 'function') {
                connectListener = hostOrCb;
            }
        } else {
            port = Number(portOrOptions);
            if (typeof hostOrCb === 'function') {
                connectListener = hostOrCb;
            } else {
                if (typeof hostOrCb === 'string' && hostOrCb.length > 0) {
                    host = hostOrCb;
                }
                if (typeof cb === 'function') {
                    connectListener = cb;
                }
            }
        }

        const localPort = this._allocatePort();
        const clientSocket = new SimSocket(this, {
            connecting: true,
            connected: false,
            localAddress,
            localPort,
            remoteAddress: host,
            remotePort: port
        });

        if (typeof connectListener === 'function') {
            clientSocket.once('connect', connectListener);
        }

        const latencyMs = this._sampleLatencyMs();
        clientSocket._scheduleCallback(() => {
            if (clientSocket.destroyed) {
                return;
            }
            const server = this._servers.get(`${host}:${port}`) || this._servers.get(`0.0.0.0:${port}`);
            if (!server || !server.listening || this.isPartitioned(localAddress, host)) {
                clientSocket.destroy(makeNetError('ECONNREFUSED', `connect ECONNREFUSED ${host}:${port}`, 'connect'));
                return;
            }

            const serverSocket = new SimSocket(this, {
                connecting: false,
                connected: true,
                localAddress: host,
                localPort: port,
                remoteAddress: localAddress,
                remotePort: localPort
            });
            serverSocket._attachPeer(clientSocket);
            clientSocket._attachPeer(serverSocket);

            server.emit('connection', serverSocket);
            if (!clientSocket.destroyed) {
                clientSocket.emit('connect');
                clientSocket.emit('ready');
            }
        }, latencyMs);

        return clientSocket;
    }

    /**
     * Delegate IP address classification to `net.isIP`.
     * @param {string} input
     * @returns {number}
     */
    isIP(input) {
        return net.isIP(input);
    }

    /**
     * Cancel all active sockets on simulated node/fabric reset.
     */
    reset() {
        for (const sock of [...this._activeSockets]) {
            sock.destroy(makeNetError('ECONNRESET', 'network reset', 'read'));
        }
        this._servers.clear();
        this._partitions.clear();
    }
}
