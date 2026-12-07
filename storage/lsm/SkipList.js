import { defaultRealEnv } from '../../utils/env/index.js';

export class SkipListNode {
    constructor(key, value, level) {
        this.key = key;
        this.value = value;
        this.forward = new Array(level + 1).fill(null);
    }
}

export class SkipList {
    constructor(maxLevel = 16, p = 0.5, env = defaultRealEnv) {
        this.maxLevel = maxLevel;
        this.p = p;
        this.env = env || defaultRealEnv;
        this.level = 0;
        this.head = new SkipListNode(null, null, maxLevel);
        this.size = 0;
    }

    // Generate a random level for a new node
    randomLevel() {
        let lvl = 0;
        while (this.env.rng.nextFloat() < this.p && lvl < this.maxLevel) {
            lvl++;
        }
        return lvl;
    }

    put(key, value) {
        const update = new Array(this.maxLevel + 1).fill(null);
        let x = this.head;

        // Traverse to find the insertion point
        for (let i = this.level; i >= 0; i--) {
            while (x.forward[i] && x.forward[i].key < key) {
                x = x.forward[i];
            }
            update[i] = x;
        }

        x = x.forward[0];

        // If key exists, update value
        if (x && x.key === key) {
            x.value = value;
            return;
        }

        // Insert new node
        const lvl = this.randomLevel();
        if (lvl > this.level) {
            for (let i = this.level + 1; i <= lvl; i++) {
                update[i] = this.head;
            }
            this.level = lvl;
        }

        x = new SkipListNode(key, value, lvl);
        for (let i = 0; i <= lvl; i++) {
            x.forward[i] = update[i].forward[i];
            update[i].forward[i] = x;
        }
        this.size++;
    }

    get(key) {
        let x = this.head;
        for (let i = this.level; i >= 0; i--) {
            while (x.forward[i] && x.forward[i].key < key) {
                x = x.forward[i];
            }
        }
        x = x.forward[0];
        if (x && x.key === key) {
            return x.value;
        }
        return undefined;
    }

    /**
     * Remove an exact key from the skip list if present.
     * @param {string} key
     * @returns {{ deleted: boolean, value: any }}
     */
    delete(key) {
        const update = new Array(this.maxLevel + 1).fill(null);
        let x = this.head;

        for (let i = this.level; i >= 0; i--) {
            while (x.forward[i] && x.forward[i].key < key) {
                x = x.forward[i];
            }
            update[i] = x;
        }

        x = x.forward[0];
        if (!x || x.key !== key) {
            return { deleted: false, value: undefined };
        }

        const removedValue = x.value;
        for (let i = 0; i <= this.level; i++) {
            if (update[i].forward[i] !== x) {
                break;
            }
            update[i].forward[i] = x.forward[i];
        }

        while (this.level > 0 && this.head.forward[this.level] === null) {
            this.level--;
        }
        this.size--;
        return { deleted: true, value: removedValue };
    }

    // Iterator to scan range [startKey, endKey)
    // If startKey is null, start from beginning.
    // If endKey is null, go until end.
    *iterator(startKey = null, endKey = null) {
        let x = this.head;

        // Find start node
        if (startKey) {
            for (let i = this.level; i >= 0; i--) {
                while (x.forward[i] && x.forward[i].key < startKey) {
                    x = x.forward[i];
                }
            }
            x = x.forward[0]; // This should be >= startKey
        } else {
            x = x.forward[0];
        }

        // Iterate forward
        while (x) {
            if (endKey && x.key >= endKey) {
                break;
            }
            yield { key: x.key, value: x.value };
            x = x.forward[0];
        }
    }

    /**
     * Reverse-iterate entries in `[startKey, endKey)` from highest key to lowest.
     * Uses skip-list levels to seek to `startKey` in O(log N) before collecting the slice.
     * @param {string|null} [startKey=null]
     * @param {string|null} [endKey=null]
     */
    *reverseIterator(startKey = null, endKey = null) {
        const collected = [];
        for (const entry of this.iterator(startKey, endKey)) {
            collected.push(entry);
        }
        for (let i = collected.length - 1; i >= 0; i--) {
            yield collected[i];
        }
    }

    // Rough size estimation (bytes) - simplistic
    estimateSize() {
        // This is a rough heuristic. In a real LSM, we track actual bytes.
        // Assuming average key=30 bytes, value=100 bytes + overhead
        return this.size * 150;
    }
}
