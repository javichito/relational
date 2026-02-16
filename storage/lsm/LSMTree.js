import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { MemTable } from './MemTable.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { SSTable } from './SSTable.js';
import { Merger } from './Merger.js';

const MEMTABLE_THRESHOLD = 4 * 1024 * 1024; // 4MB flush threshold

export class LSMTree {
    constructor(directory) {
        this.directory = directory;
        this.memtable = new MemTable(directory);
        this.sstables = []; // List of SSTable instances (newest first)
        this.flushing = false;
        this.compacting = false;
        this.activeWorker = null;
        this.nextSstId = 1;
        this.flushPromise = null;
    }

    async open() {
        if (!fs.existsSync(this.directory)) {
            fs.mkdirSync(this.directory, { recursive: true });
        }

        // Recover MemTable (WAL)
        await this.memtable.init();

        // Load existing SSTables
        const files = fs.readdirSync(this.directory).filter(f => f.endsWith('.sst')).sort().reverse();
        // Reverse sort: zzz.sst (newest), aaa.sst (oldest). 
        // Actually, we should use timestamps or IDs. Assuming standard naming `L0_001.sst`.
        // Let's assume numeric IDs. `001.sst`.
        // Sort descending ID -> Newest first.

        for (const file of files) {
            const sst = new SSTable(path.join(this.directory, file));
            // eslint-disable-next-line no-await-in-loop
            await sst.open();
            this.sstables.push(sst);
            // Update nextId
            const id = parseInt(file.split('.')[0]);
            if (id >= this.nextSstId) this.nextSstId = id + 1;
        }
    }

    async put(key, value) {
        if (this.flushPromise) await this.flushPromise;
        await this.memtable.put(key, value);
        await this.checkFlush();
    }

    async delete(key) {
        if (this.flushPromise) await this.flushPromise;
        await this.memtable.delete(key);
        await this.checkFlush();
    }

    async get(key) {
        // 1. Check MemTable
        const memVal = this.memtable.get(key);
        if (memVal !== undefined) {
            // Found in memory (value or tombstone)
            if (memVal && memVal._type === 'DEL') return null;
            return memVal;
        }

        // 2. Check SSTables (Newest to Oldest)
        for (const sst of this.sstables) {
            // eslint-disable-next-line no-await-in-loop
            const val = await sst.get(key);
            if (val !== undefined && val !== null) {
                if (val._type === 'DEL') return null;
                return val;
            }
        }

        return null;
    }

    async checkFlush() {
        if (this.memtable.size >= MEMTABLE_THRESHOLD && !this.flushing) {
            this.flushing = true;

            this.flushPromise = (async () => {
                const id = this.nextSstId++;
                const filename = String(id).padStart(6, '0') + '.sst';
                const sstPath = path.join(this.directory, filename);

                await SSTableBuilder.build(this.memtable.iterator(), sstPath);
                await this.memtable.clear();

                const sst = new SSTable(sstPath);
                await sst.open();
                this.sstables.unshift(sst);
            })();

            try {
                await this.flushPromise;
            } finally {
                this.flushPromise = null;
                this.flushing = false;
                // Trigger background compaction if needed
                this.triggerCompaction();
            }
        }
    }

    async checkpoint() {
        // If already flushing, just wait for it
        if (this.flushPromise) {
            await this.flushPromise;
            return;
        }

        // Force flush if memtable has data
        if (this.memtable.size > 0) {
            this.flushing = true;
            this.flushPromise = (async () => {
                const id = this.nextSstId++;
                const filename = String(id).padStart(6, '0') + '.sst';
                const sstPath = path.join(this.directory, filename);
                await SSTableBuilder.build(this.memtable.iterator(), sstPath);
                await this.memtable.clear();
                const sst = new SSTable(sstPath);
                await sst.open();
                this.sstables.unshift(sst);
            })();

            try {
                await this.flushPromise;
            } finally {
                this.flushPromise = null;
                this.flushing = false;
            }
        }
    }

    /**
     * Alias for checkpoint() to satisfy UnifiedWal interface.
     */
    async flush() {
        await this.checkpoint();
    }

    triggerCompaction() {
        if (this.compacting || this.sstables.length < 5) return;

        this.compacting = true;
        const tablesToCompact = [...this.sstables]; // Snapshot current tables
        // In a real generic implementation, we might only pick the oldest N tables.
        // For simplicity, we compact ALL current SSTables into one (Major Compaction).

        const files = tablesToCompact.map(t => t.filePath);
        const id = this.nextSstId++;
        const filename = String(id).padStart(6, '0') + '.sst';
        const output = path.join(this.directory, filename);

        import('worker_threads').then(({ Worker }) => {
            // Robust path resolution relative to this file (cross-platform)
            const __dirname = path.dirname(fileURLToPath(import.meta.url));
            const workerPath = path.join(__dirname, 'compactionWorker.js');
            const worker = new Worker(workerPath);
            this.activeWorker = worker;

            worker.on('message', async (msg) => {
                if (msg.status === 'done') {
                    const newSst = new SSTable(msg.output);
                    await newSst.open();

                    // Atomic Swap
                    this.sstables = this.sstables.filter(t => !tablesToCompact.includes(t));
                    this.sstables.push(newSst);

                    for (const sst of tablesToCompact) {
                        // eslint-disable-next-line no-await-in-loop
                        await sst.close();
                        fs.unlinkSync(sst.filePath);
                    }

                    this.compacting = false;
                    this.activeWorker = null;
                    await worker.terminate();

                    // Trigger again if needed
                    this.triggerCompaction();
                } else {
                    console.error("Compaction Worker Error:", msg.error);
                    this.compacting = false;
                    this.activeWorker = null;
                    await worker.terminate();
                }
            });

            worker.on('error', async (err) => {
                console.error("Compaction Worker Failed:", err);
                this.compacting = false;
                this.activeWorker = null;
                await worker.terminate();
            });

            worker.postMessage({ files, output });
        }).catch((err) => {
            console.error("Failed to start compaction worker:", err);
            this.compacting = false;
        });
    }

    async compact() {
        if (this.sstables.length < 2) return;

        return new Promise((resolve, reject) => {
            if (this.compacting) {
                resolve(); // Already running
                return;
            }

            // Hijack trigger logic but force run
            this.compacting = true;
            const tablesToCompact = [...this.sstables];
            const files = tablesToCompact.map(t => t.filePath);
            const id = this.nextSstId++;
            const filename = String(id).padStart(6, '0') + '.sst';
            const output = path.join(this.directory, filename);

            import('worker_threads').then(({ Worker }) => {
                // Robust path resolution relative to this file
                const __dirname = path.dirname(fileURLToPath(import.meta.url));
                const workerPath = path.join(__dirname, 'compactionWorker.js');
                const worker = new Worker(workerPath);
                this.activeWorker = worker;

                worker.on('message', async (msg) => {
                    if (msg.status === 'done') {
                        const newSst = new SSTable(msg.output);
                        await newSst.open();
                        this.sstables = this.sstables.filter(t => !tablesToCompact.includes(t));
                        this.sstables.push(newSst);
                        for (const sst of tablesToCompact) {
                            // eslint-disable-next-line no-await-in-loop
                            await sst.close();
                            fs.unlinkSync(sst.filePath);
                        }
                        this.compacting = false;
                        this.activeWorker = null;
                        await worker.terminate();
                        resolve();
                    } else {
                        this.compacting = false;
                        this.activeWorker = null;
                        await worker.terminate();
                        reject(new Error(msg.error));
                    }
                });

                worker.on('error', async (err) => {
                    this.compacting = false;
                    this.activeWorker = null;
                    await worker.terminate();
                    reject(err);
                });

                worker.postMessage({ files, output });
            });
        });
    }

    // Merge Iterator for Scanning
    async *scan(startKey, endKey) {
        // Create iterators for Memtable and all SSTables
        const iterators = [];
        iterators.push({
            id: -1,
            iter: this.memtable.iterator(startKey, endKey),
            next: null
        });

        for (let i = 0; i < this.sstables.length; i++) {
            iterators.push({
                id: i,
                iter: this.sstables[i].iterator(startKey, endKey),
                next: null
            });
        }

        // Prime iterators
        for (const it of iterators) {
            // eslint-disable-next-line no-await-in-loop
            const res = await it.iter.next();
            if (!res.done) it.next = res.value;
        }

        yield* Merger.merge(iterators);
    }

    async batch(entries) {
        if (this.flushPromise) await this.flushPromise;
        // entries: { type: 'put'|'del', key, value }[]
        await this.memtable.batchPut(entries);
        await this.checkFlush();
    }

    async close() {
        if (this.activeWorker) {
            await this.activeWorker.terminate();
            this.activeWorker = null;
        }
        await this.memtable.close();
        for (const sst of this.sstables) {
            // eslint-disable-next-line no-await-in-loop
            await sst.close();
        }
    }
}
