import fs from 'node:fs/promises';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import {
    CopyStreamParser,
    coerceCopyFieldValue,
    encodeCopyCsvField,
    encodeCopyTextField,
    formatCopyHeader,
    formatCopyRow,
    normalizeCopyOptions
} from '../execution-engine/CopyFormat.js';

function buildStartupMessage(params) {
    const parts = [];
    for (const [k, v] of Object.entries(params)) {
        parts.push(Buffer.from(`${k}\0${v}\0`, 'utf8'));
    }
    parts.push(Buffer.from([0]));
    const body = Buffer.concat(parts);
    const header = Buffer.alloc(8);
    header.writeUInt32BE(8 + body.length, 0);
    header.writeUInt32BE(196608, 4);
    return Buffer.concat([header, body]);
}

function buildFrame(type, payload = Buffer.alloc(0)) {
    const header = Buffer.alloc(5);
    header.write(type, 0, 1, 'ascii');
    header.writeUInt32BE(4 + payload.length, 1);
    return Buffer.concat([header, payload]);
}

function buildSimpleQuery(sql) {
    return buildFrame('Q', Buffer.from(`${sql}\0`, 'utf8'));
}

function buildCopyData(data) {
    return buildFrame('d', Buffer.isBuffer(data) ? data : Buffer.from(data, 'utf8'));
}

function buildCopyDone() {
    return buildFrame('c');
}

function buildCopyFail(message) {
    return buildFrame('f', Buffer.from(`${message}\0`, 'utf8'));
}

/**
 * Minimal async frame-level PgWire client supporting Simple Query, CopyInResponse ('G'),
 * CopyOutResponse ('H'), CopyData ('d'), CopyDone ('c'), and ReadyForQuery ('Z').
 */
class CopyWireClient {
    constructor(port) {
        this.port = port;
        this.socket = null;
        this.buffer = Buffer.alloc(0);
        this.waiter = null;
    }

    connect(user = 'postgres', database = 'relational') {
        return new Promise((resolve, reject) => {
            this.socket = net.createConnection({ port: this.port, host: '127.0.0.1' }, () => {
                this.socket.write(buildStartupMessage({ user, database }));
            });
            this.socket.on('data', (chunk) => {
                this.buffer = Buffer.concat([this.buffer, chunk]);
                if (this.waiter) {
                    this.waiter();
                }
            });
            this.socket.on('error', reject);

            this.readUntilReady().then(resolve, reject);
        });
    }

    nextFrame(timeoutMs = 5000) {
        return new Promise((resolve, reject) => {
            let settled = false;
            const timer = setTimeout(() => {
                if (!settled) {
                    settled = true;
                    this.waiter = null;
                    reject(new Error('Timed out waiting for PgWire backend frame'));
                }
            }, timeoutMs);

            const tryParse = () => {
                if (this.buffer.length < 5) return false;
                const type = String.fromCharCode(this.buffer[0]);
                const len = this.buffer.readUInt32BE(1);
                if (this.buffer.length < 1 + len) return false;
                const payload = this.buffer.subarray(5, 1 + len);
                this.buffer = this.buffer.subarray(1 + len);
                settled = true;
                clearTimeout(timer);
                this.waiter = null;
                resolve({ type, payload });
                return true;
            };

            if (tryParse()) return;
            this.waiter = () => {
                tryParse();
            };
        });
    }

    async readUntilReady() {
        const frames = [];
        while (true) {
            const frame = await this.nextFrame();
            frames.push(frame);
            if (frame.type === 'Z') {
                return frames;
            }
        }
    }

    async simpleQuery(sql) {
        this.socket.write(buildSimpleQuery(sql));
        const frames = await this.readUntilReady();
        return this._parseFrames(frames);
    }

    async copyIn(sql, sendStreamFn) {
        this.socket.write(buildSimpleQuery(sql));
        const first = await this.nextFrame();
        if (first.type === 'E') {
            await this.readUntilReady();
            return { copyInStarted: false, error: this._parseError(first.payload), frames: [first] };
        }
        if (first.type !== 'G') {
            throw new Error(`Expected CopyInResponse ('G'), got '${first.type}'`);
        }

        const overallFormat = first.payload.readUInt8(0);
        const colCount = first.payload.readUInt16BE(1);

        await sendStreamFn({
            sendData: (chunk) => this.socket.write(buildCopyData(chunk)),
            sendDone: () => this.socket.write(buildCopyDone()),
            sendFail: (msg) => this.socket.write(buildCopyFail(msg))
        });

        const frames = await this.readUntilReady();
        return {
            copyInStarted: true,
            overallFormat,
            colCount,
            ...this._parseFrames(frames)
        };
    }

    async copyOut(sql) {
        this.socket.write(buildSimpleQuery(sql));
        const frames = await this.readUntilReady();
        const parsed = this._parseFrames(frames);
        const copyOutStart = frames.find((f) => f.type === 'H') || null;
        const copyDataChunks = frames.filter((f) => f.type === 'd').map((f) => f.payload);
        const hasCopyDone = frames.some((f) => f.type === 'c');
        return {
            ...parsed,
            colCount: copyOutStart ? copyOutStart.payload.readUInt16BE(1) : 0,
            hasCopyDone,
            data: Buffer.concat(copyDataChunks).toString('utf8')
        };
    }

    _parseError(payload) {
        let off = 0;
        const fields = {};
        while (off < payload.length) {
            const codeByte = String.fromCharCode(payload[off++]);
            if (codeByte === '\0') break;
            const end = payload.indexOf(0, off);
            const val = payload.subarray(off, end === -1 ? payload.length : end).toString('utf8');
            off = end === -1 ? payload.length : end + 1;
            fields[codeByte] = val;
        }
        return { severity: fields.S, code: fields.C, message: fields.M };
    }

    _parseFrames(frames) {
        const rows = [];
        let command = null;
        let error = null;
        for (const f of frames) {
            if (f.type === 'D') {
                const colCount = f.payload.readInt16BE(0);
                let off = 2;
                const row = [];
                for (let c = 0; c < colCount; c++) {
                    const len = f.payload.readInt32BE(off);
                    off += 4;
                    if (len === -1) {
                        row.push(null);
                    } else {
                        row.push(f.payload.subarray(off, off + len).toString('utf8'));
                        off += len;
                    }
                }
                rows.push(row);
            } else if (f.type === 'C') {
                const nul = f.payload.indexOf(0);
                command = f.payload.subarray(0, nul === -1 ? f.payload.length : nul).toString('utf8');
            } else if (f.type === 'E') {
                error = this._parseError(f.payload);
            }
        }
        return { rows, command, error, frames };
    }

    close() {
        this.waiter = null;
        if (this.socket && !this.socket.destroyed) {
            this.socket.write(buildFrame('X'));
            this.socket.end();
        }
    }
}

describe('CopyFormat unit tests', () => {
    test('normalizeCopyOptions enforces text/csv defaults and rejects invalid combinations', () => {
        expect(normalizeCopyOptions()).toEqual({
            format: 'text',
            delimiter: '\t',
            nullString: '\\N',
            header: false,
            quote: '"',
            escape: '"'
        });
        expect(normalizeCopyOptions({ format: 'csv', header: true })).toEqual({
            format: 'csv',
            delimiter: ',',
            nullString: '',
            header: true,
            quote: '"',
            escape: '"'
        });
        expect(() => normalizeCopyOptions({ format: 'binary' })).toThrow(/not supported/);
        expect(() => normalizeCopyOptions({ format: 'text', quote: '"' })).toThrow(/only allowed in CSV/);
        expect(() => normalizeCopyOptions({ format: 'csv', delimiter: '"' })).toThrow(/cannot be the same/);
    });

    test('CopyStreamParser parses text escapes, NULLs, UTF-8 splits, and \\. EOF cleanly', () => {
        const opts = normalizeCopyOptions();
        const parser = new CopyStreamParser(opts);

        const raw = Buffer.from('1\ta\\tb\\nc\t\\\\N\t\\N\n2\télan\tok\t123\n\\.\n99\tignored\n', 'utf8');
        const rows = [];
        // Split deliberately at byte 17 and inside UTF-8 multi-byte sequence
        rows.push(...parser.push(raw.subarray(0, 17)));
        rows.push(...parser.push(raw.subarray(17, 27)));
        rows.push(...parser.push(raw.subarray(27)));
        rows.push(...parser.finish());

        expect(parser.eofReached).toBe(true);
        expect(rows).toEqual([
            ['1', 'a\tb\nc', '\\N', null],
            ['2', 'élan', 'ok', '123']
        ]);
    });

    test('CopyStreamParser parses CSV headers, doubled quotes, multiline fields, and NULL vs empty string', () => {
        const opts = normalizeCopyOptions({ format: 'csv', header: true });
        const parser = new CopyStreamParser(opts);
        const input = 'id,name,notes\n1,"Alice, ""A""",\n2,"line1\nline2",""\n3,Bob,"end"';

        const rows = [];
        for (let i = 0; i < input.length; i += 5) {
            rows.push(...parser.push(Buffer.from(input.slice(i, i + 5), 'utf8')));
        }
        rows.push(...parser.finish());

        expect(rows).toEqual([
            ['1', 'Alice, "A"', null],
            ['2', 'line1\nline2', ''],
            ['3', 'Bob', 'end']
        ]);

        const unterminated = new CopyStreamParser(normalizeCopyOptions({ format: 'csv' }));
        unterminated.push('1,"unclosed');
        expect(() => unterminated.finish()).toThrow(/unterminated CSV quoted field/);
    });

    test('encodeCopyTextField, encodeCopyCsvField, formatCopyRow, and coerceCopyFieldValue handle types properly', () => {
        const textOpts = normalizeCopyOptions();
        const csvOpts = normalizeCopyOptions({ format: 'csv' });

        expect(encodeCopyTextField(null, 'TEXT', textOpts)).toBe('\\N');
        expect(encodeCopyTextField(true, 'BOOLEAN', textOpts)).toBe('t');
        expect(encodeCopyTextField('a\tb\n\\c', 'TEXT', textOpts)).toBe('a\\tb\\n\\\\c');
        expect(encodeCopyCsvField('', 'TEXT', csvOpts)).toBe('""');
        expect(encodeCopyCsvField(null, 'TEXT', csvOpts)).toBe('');
        expect(encodeCopyCsvField('hi "there", buddy', 'TEXT', csvOpts)).toBe('"hi ""there"", buddy"');

        expect(formatCopyHeader(['id', 'name'], csvOpts)).toBe('id,name\n');
        expect(formatCopyRow([1, 'x'], ['INTEGER', 'TEXT'], csvOpts)).toBe('1,x\n');

        expect(coerceCopyFieldValue('true', { name: 'b', dataType: 'BOOLEAN' })).toBe(true);
        expect(coerceCopyFieldValue('f', { name: 'b', dataType: 'BOOLEAN' })).toBe(false);
        expect(coerceCopyFieldValue('42', { name: 'i', dataType: 'INTEGER' })).toBe(42);
        expect(coerceCopyFieldValue('9007199254740993', { name: 'bi', dataType: 'BIGINT' })).toBe(9007199254740993n);
        expect(() => coerceCopyFieldValue('not-an-int', { name: 'i', dataType: 'INTEGER' })).toThrow(/Invalid input syntax/);
    });
});

describe('PgWire COPY protocol integration tests', () => {
    let tempDir;
    let prevDataDir;
    let server;
    let port;
    let shutdownFn;

    beforeAll(async () => {
        tempDir = await fs.mkdtemp(path.join(os.tmpdir(), 'relational-copy-test-'));
        prevDataDir = process.env.DATA_DIR;
        process.env.DATA_DIR = tempDir;

        const { shutdown } = await import('../execution-engine/index.js');
        const { PgWireServer } = await import('../networking/pgwire/PgWireServer.js');
        shutdownFn = shutdown;

        server = new PgWireServer(0, '127.0.0.1', 0, { method: 'trust' });
        server.start();
        await new Promise((resolve) => server.server.once('listening', resolve));
        port = server.server.address().port;
    });

    afterAll(async () => {
        if (server) {
            await server.drainAndClose(500).catch(() => {});
        }
        if (shutdownFn) {
            await shutdownFn().catch(() => {});
        }
        if (prevDataDir === undefined) {
            delete process.env.DATA_DIR;
        } else {
            process.env.DATA_DIR = prevDataDir;
        }
        if (tempDir) {
            await fs.rm(tempDir, { recursive: true, force: true });
        }
    });

    test('COPY FROM STDIN and COPY TO STDOUT work in text and CSV modes with indexes and SERIAL columns', async () => {
        const client = new CopyWireClient(port);
        await client.connect();

        try {
            await client.simpleQuery(
                'CREATE TABLE copy_users (id SERIAL PRIMARY KEY, name TEXT NOT NULL, active BOOLEAN, note TEXT, score INT CHECK (score IS NULL OR score >= 0))'
            );
            await client.simpleQuery('CREATE UNIQUE INDEX idx_copy_users_name ON copy_users (name)');

            // 1. COPY FROM STDIN in default text mode, split across CopyData frames
            const textCopyRes = await client.copyIn(
                'COPY copy_users (name, active, note, score) FROM STDIN',
                async ({ sendData, sendDone }) => {
                    sendData('Alice\tt\thello\\tworld\t10\n');
                    sendData('Bob\tf\t\\N\t20\n');
                    sendData('\\.\n');
                    sendDone();
                }
            );
            expect(textCopyRes.error).toBeNull();
            expect(textCopyRes.colCount).toBe(4);
            expect(textCopyRes.command).toBe('COPY 2');

            // 2. COPY (cols) FROM STDIN WITH (FORMAT csv, HEADER true, NULL 'NULL')
            const csvCopyRes = await client.copyIn(
                "COPY copy_users (name, active, note, score) FROM STDIN WITH (FORMAT csv, HEADER true, NULL 'NULL')",
                async ({ sendData, sendDone }) => {
                    sendData('name,active,note,score\n');
                    sendData('"Carol, ""C""",true,"multi\nline",30\n');
                    sendData('Dave,false,"",NULL\n');
                    sendDone();
                }
            );
            expect(csvCopyRes.error).toBeNull();
            expect(csvCopyRes.command).toBe('COPY 2');

            // Verify secondary index lookup and SERIAL IDs
            const idxQuery = await client.simpleQuery("SELECT id, name, active, note FROM copy_users WHERE name = 'Bob'");
            expect(idxQuery.error).toBeNull();
            expect(idxQuery.rows).toEqual([['2', 'Bob', 'false', null]]);

            // Verify COPY TO STDOUT in text format
            const textOut = await client.copyOut('COPY copy_users (id, name, note, score) TO STDOUT');
            expect(textOut.error).toBeNull();
            expect(textOut.hasCopyDone).toBe(true);
            expect(textOut.command).toBe('COPY 4');
            expect(textOut.data).toContain('1\tAlice\thello\\tworld\t10\n');
            expect(textOut.data).toContain('2\tBob\t\\N\t20\n');

            // Verify COPY (SELECT ...) TO STDOUT WITH (FORMAT csv, HEADER true)
            const queryOut = await client.copyOut(
                'COPY (SELECT id, name, active, note FROM copy_users WHERE id >= 3 ORDER BY id) TO STDOUT WITH (FORMAT csv, HEADER true)'
            );
            expect(queryOut.error).toBeNull();
            expect(queryOut.colCount).toBe(4);
            expect(queryOut.command).toBe('COPY 2');
            expect(queryOut.data).toBe(
                'id,name,active,note\n' +
                '3,"Carol, ""C""",t,"multi\nline"\n' +
                '4,Dave,f,""\n'
            );
        } finally {
            client.close();
        }
    });

    test('COPY FROM STDIN aborts atomically on CopyFail, constraint violation, ROLLBACK, and RBAC denial', async () => {
        const client = new CopyWireClient(port);
        await client.connect();

        try {
            await client.simpleQuery('CREATE TABLE copy_safe (id INT PRIMARY KEY, val INT CHECK (val > 0))');

            // 1. CopyFail aborts without committing anything
            const failRes = await client.copyIn('COPY copy_safe FROM STDIN', async ({ sendData, sendFail }) => {
                sendData('1\t10\n');
                sendFail('client aborted transfer');
            });
            expect(failRes.copyInStarted).toBe(true);
            expect(failRes.error).not.toBeNull();
            expect(failRes.error.message).toMatch(/client aborted/);

            const afterFail = await client.simpleQuery('SELECT count(*) FROM copy_safe');
            expect(afterFail.rows).toEqual([['0']]);

            // 2. CHECK violation mid-stream aborts atomically (row 1 NOT committed!)
            const checkErrRes = await client.copyIn('COPY copy_safe FROM STDIN', async ({ sendData, sendDone }) => {
                sendData('10\t5\n11\t-1\n');
                sendDone();
            });
            expect(checkErrRes.error).not.toBeNull();
            expect(checkErrRes.error.code).toBe('23514');

            const afterCheckErr = await client.simpleQuery('SELECT count(*) FROM copy_safe');
            expect(afterCheckErr.rows).toEqual([['0']]);

            // 3. Transactional COPY FROM STDIN rolls back cleanly
            await client.simpleQuery('BEGIN');
            const txCopy = await client.copyIn('COPY copy_safe FROM STDIN', async ({ sendData, sendDone }) => {
                sendData('1\t100\n2\t200\n');
                sendDone();
            });
            expect(txCopy.error).toBeNull();
            expect(txCopy.command).toBe('COPY 2');

            const txCount = await client.simpleQuery('SELECT count(*) FROM copy_safe');
            expect(txCount.rows).toEqual([['2']]);
            await client.simpleQuery('ROLLBACK');

            const postRollback = await client.simpleQuery('SELECT count(*) FROM copy_safe');
            expect(postRollback.rows).toEqual([['0']]);

            // 4. Unauthorized role is rejected with 42501 before CopyInResponse ('G')
            await client.simpleQuery('CREATE ROLE copy_unpriv WITH LOGIN');
            await client.simpleQuery('SET ROLE copy_unpriv');
            const deniedRes = await client.copyIn('COPY copy_safe FROM STDIN', async () => {});
            expect(deniedRes.copyInStarted).toBe(false);
            expect(deniedRes.error.code).toBe('42501');
            await client.simpleQuery('RESET ROLE');
        } finally {
            client.close();
        }
    });
});
