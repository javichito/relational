import { parentPort } from 'worker_threads';
import { SSTable } from './SSTable.js';
import { SSTableBuilder } from './SSTableBuilder.js';
import { Merger } from './Merger.js';

if (!parentPort) throw new Error('Must be run as a worker');

parentPort.on('message', async (task) => {
    const sstables = [];
    try {
        const { files, output, safeGcTs = null } = task;

        for (let i = 0; i < files.length; i++) {
            const sst = new SSTable(files[i]);
            // eslint-disable-next-line no-await-in-loop
            await sst.open();
            sstables.push(sst);
        }

        const iterators = [];
        for (let i = 0; i < sstables.length; i++) {
            iterators.push({
                id: i,
                iter: sstables[i].iterator(),
                next: null
            });
        }

        for (const it of iterators) {
            // eslint-disable-next-line no-await-in-loop
            const res = await it.iter.next();
            if (!res.done) it.next = res.value;
        }

        const mergeIter = (safeGcTs !== null && safeGcTs !== undefined)
            ? Merger.mergeWithGc(iterators, safeGcTs)
            : Merger.merge(iterators);
        await SSTableBuilder.build(mergeIter, output);

        parentPort.postMessage({ status: 'done', output });
    } catch (err) {
        parentPort.postMessage({ status: 'error', error: err.message });
    } finally {
        for (const sst of sstables) {
            // eslint-disable-next-line no-await-in-loop
            await sst.close().catch(() => {});
        }
    }
});
