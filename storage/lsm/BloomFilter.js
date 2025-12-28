
// FNV-1a Hash
function fnv1a(str, seed = 0x811c9dc5) {
    let hval = seed;
    for (let i = 0; i < str.length; i++) {
        hval ^= str.charCodeAt(i);
        hval += (hval << 1) + (hval << 4) + (hval << 7) + (hval << 8) + (hval << 24);
    }
    return hval >>> 0;
}

export class BloomFilter {
    constructor(size = 4096, hashes = 3) {
        this.size = size; // bits
        this.hashes = hashes;
        // Calculate needed Uint8 bytes
        const bytes = Math.ceil(size / 8);
        this.bitArray = new Uint8Array(bytes);
    }

    add(key) {
        for (let i = 0; i < this.hashes; i++) {
            const h = fnv1a(key, i + 0x1234) % this.size;
            const byteIdx = Math.floor(h / 8);
            const bitIdx = h % 8;
            this.bitArray[byteIdx] |= (1 << bitIdx);
        }
    }

    mightContain(key) {
        for (let i = 0; i < this.hashes; i++) {
            const h = fnv1a(key, i + 0x1234) % this.size;
            const byteIdx = Math.floor(h / 8);
            const bitIdx = h % 8;
            if (!(this.bitArray[byteIdx] & (1 << bitIdx))) {
                return false;
            }
        }
        return true;
    }

    serialize() {
        return Buffer.from(this.bitArray.buffer);
    }

    static deserialize(buffer, hashes = 3) {
        // Size is bits, buffer.length * 8 matches
        const filter = new BloomFilter(buffer.length * 8, hashes);
        filter.bitArray = new Uint8Array(buffer);
        return filter;
    }
}
