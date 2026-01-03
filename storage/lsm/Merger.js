export class Merger {
    static async *merge(iterators) {
        // K-Way Merge
        // Priority determined by `id` (lowest id = freshest)

        while (true) {
            // Find candidate with min Key
            let minKey = null;
            let candidates = [];

            for (const it of iterators) {
                if (it.next) {
                    if (minKey === null || it.next.key < minKey) {
                        minKey = it.next.key;
                        candidates = [it];
                    } else if (it.next.key === minKey) {
                        candidates.push(it);
                    }
                }
            }

            if (minKey === null) break; // All exhausted

            // candidates contains all sources with the same minKey.
            // Sort by freshness (id ascending: -1 is freshest, 0 is next, etc.)
            candidates.sort((a, b) => a.id - b.id);

            // The first one is the winner (freshest value)
            const winner = candidates[0];
            const value = winner.next.value;

            // Advance all candidates (consume the key from all levels to shadow older versions)
            for (const it of candidates) {
                // eslint-disable-next-line no-await-in-loop
                const res = await it.iter.next();
                it.next = res.done ? null : res.value;
            }

            // Yield if not deleted
            if (value !== undefined && value !== null && value._type !== 'DEL') {
                yield { key: minKey, value };
            }
        }
    }
}
