
export const streamFilter = async function* (iterator, predicate) {
    for await (const row of iterator) {
        if (await predicate(row)) {
            yield row;
        }
    }
};

export const streamTake = async function* (iterator, limit) {
    let count = 0;
    for await (const row of iterator) {
        if (count >= limit) return;
        yield row;
        count++;
    }
};

export const streamSkip = async function* (iterator, offset) {
    let count = 0;
    for await (const row of iterator) {
        if (count >= offset) {
            yield row;
        }
        count++;
    }
};
