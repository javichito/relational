import { parentPort } from 'worker_threads';
import { SSTable } from './SSTable.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { Merger } from './Merger.js';



if (!parentPort) throw new Error("Must be run as a worker");

parentPort.on('message', async (task) => {
    try {
        const { files, output } = task;

        // 1. Open all source SSTables
        const sstables = [];
        for (let i = 0; i < files.length; i++) {
            const sst = new SSTable(files[i]);
            // eslint-disable-next-line no-await-in-loop
            await sst.open();
            sstables.push(sst);
        }

        // 2. Create Iterators
        const iterators = [];
        for (let i = 0; i < sstables.length; i++) {
            iterators.push({
                id: i, // 0 is newest (highest priority)
                iter: sstables[i].iterator(),
                next: null
            });
        }

        // Prime iterators
        for (const it of iterators) {
            // eslint-disable-next-line no-await-in-loop
            const res = await it.iter.next();
            if (!res.done) it.next = res.value;
        }

        // 3. Merge and Build
        const mergeIter = Merger.merge(iterators);
        await SSTableBuilder.build(mergeIter, output);

        // 4. Close resources
        for (const sst of sstables) {
            // eslint-disable-next-line no-await-in-loop
            await sst.close();
        }

        parentPort.postMessage({ status: 'done', output });

    } catch (err) {
        parentPort.postMessage({ status: 'error', error: err.message });
    }
});
