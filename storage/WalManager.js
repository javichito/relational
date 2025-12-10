import fs from 'fs';
import path from 'path';
import readline from 'readline';

/**
 * Write-Ahead Logging Manager.
 * 
 * This class is responsible for managing the Write-Ahead Logging (WAL) system.
 * It provides methods for logging entries, flushing and replaying the log.
 */
export default class WalManager {
    constructor(directory, filename = 'relational.wal') {
        this.path = path.join(directory, filename);

        if (!fs.existsSync(directory)) {
            fs.mkdirSync(directory, { recursive: true });
        }

        this.fd = fs.openSync(this.path, 'a+');
        this.snapshotPath = path.join(path.dirname(this.path), 'snapshot.wal');
        this.writeBuffer = [];// group commit buffer
        this.flushTimer = null;
        this.COMMIT_INTERVAL_MS = 10;
        this.MAX_BATCH_SIZE = 100;
        this.isFlushing = false;
    }

    /**
     * Logs an entry to the WAL.
     * 
     * @param {Object} entry - The entry to log.
     * @returns {Promise<void>}
     */
    async log(entry) {
        return new Promise((resolve, reject) => {
            this.writeBuffer.push({
                line: JSON.stringify(entry) + '\n',
                resolve,
                reject
            });

            if (this.writeBuffer.length >= this.MAX_BATCH_SIZE) {
                this._flush();
            } else if (!this.flushTimer) {
                this.flushTimer = setTimeout(() => this._flush(), this.COMMIT_INTERVAL_MS);
            }
        });
    }

    async _flush() {
        if (this.writeBuffer.length === 0) return;

        if (this.flushTimer) {
            clearTimeout(this.flushTimer);
            this.flushTimer = null;
        }

        // Swap buffer immediately to allow new writes while we are flushing
        const currentBatch = this.writeBuffer;
        this.writeBuffer = [];

        try {
            const chunk = currentBatch.map(item => item.line).join('');
            const buffer = Buffer.from(chunk, 'utf8');

            await new Promise((resolve, reject) => {
                fs.write(this.fd, buffer, 0, buffer.length, null, (err) => {
                    if (err) return reject(err);
                    fs.fsync(this.fd, (err) => {
                        if (err) return reject(err);
                        resolve();
                    });
                });
            });

            currentBatch.forEach(item => item.resolve());
        } catch (e) {
            console.error('WAL Flush Error:', e);
            currentBatch.forEach(item => item.reject(e));
        }
    }

    /**
     * Creates a checkpoint of the database by writing the current state of the tables to the WAL.
     * 
     * @param {Map<string, Table>} tables - The tables to checkpoint.
     */
    async checkpoint(tables) {
        // Phase 1: Snapshot Isolation (Shallow Copy)
        // We capture the state of tables to write.
        // This blocks for a tiny amount of time (copying references).
        const snapshotData = [];
        for (const [tableName, table] of tables) {
            snapshotData.push({
                tableName,
                columns: table.columns,
                values: [...table.values] // Shallow copy of the array
            });
        }

        // Phase 2: Stream to disk, write to a temporary file then rename.
        const tempPath = this.snapshotPath + '.tmp';
        const stream = fs.createWriteStream(tempPath, { flags: 'w' });

        return new Promise((resolve, reject) => {
            stream.on('error', reject);

            // Helper to handle backpressure
            const write = (data) => {
                const canWrite = stream.write(JSON.stringify(data) + '\n');
                if (!canWrite) {
                    return new Promise(resolveDrain => stream.once('drain', resolveDrain));
                }
                return Promise.resolve();
            };

            (async () => {
                try {
                    for (const table of snapshotData) {
                        // eslint-disable-next-line no-await-in-loop
                        await write({
                            type: 'CREATE_TABLE',
                            tableName: table.tableName,
                            columns: table.columns
                        });

                        // Write INSERTs in chunks
                        const CHUNK_SIZE = 1000;
                        for (let i = 0; i < table.values.length; i += CHUNK_SIZE) {
                            const chunk = table.values.slice(i, i + CHUNK_SIZE);
                            // eslint-disable-next-line no-await-in-loop
                            await write({
                                type: 'INSERT',
                                tableName: table.tableName,
                                rows: chunk
                            });
                        }
                    }

                    stream.end(async () => {
                        // Phase 3: Atomicity
                        fs.renameSync(tempPath, this.snapshotPath);

                        // Phase 4: Truncate main WAL
                        fs.closeSync(this.fd);
                        fs.truncateSync(this.path, 0);
                        this.fd = fs.openSync(this.path, 'a+');

                        resolve();
                    });
                } catch (e) {
                    stream.end();
                    reject(e);
                }
            })();
        });
    }

    /**
     * Replays the WAL file.
     * 
     * @param {function} callback - The callback function to process each entry.
     */
    async replay(callback) {
        // Helper to process a file line-by-line
        const processFile = async (filePath) => {
            if (!fs.existsSync(filePath)) return;

            const fileStream = fs.createReadStream(filePath);
            const rl = readline.createInterface({
                input: fileStream,
                crlfDelay: Infinity
            });

            for await (const line of rl) {
                if (!line.trim()) continue;
                try {
                    const entry = JSON.parse(line);
                    callback(entry);
                } catch (e) {
                    console.error('Error replaying WAL entry:', e.message);
                }
            }
        };

        // 1. Load Snapshot
        await processFile(this.snapshotPath);

        // 2. Load Main WAL
        await processFile(this.path);
    }
}
