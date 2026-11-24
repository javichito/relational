/**
 * Sliding-window authentication failure rate limiter keyed by both `(ip, user)` and `ip`
 * to mitigate credential stuffing and brute-force attacks on PgWire endpoints.
 */
export class AuthRateLimiter {
    /**
     * @param {Object} [options={}]
     * @param {number} [options.maxFailures=10] - Max failures per `(ip, user)` inside `windowMs` (`0` disables)
     * @param {number} [options.windowMs=60000] - Sliding window length in milliseconds
     * @param {number} [options.maxTrackedKeys=10000] - Upper bound on tracked keys to prevent map growth DoS
     */
    constructor({ maxFailures = 10, windowMs = 60_000, maxTrackedKeys = 10_000 } = {}) {
        this.maxFailures = maxFailures;
        this.windowMs = windowMs;
        this.maxTrackedKeys = maxTrackedKeys;
        /** @type {Map<string, number[]>} */
        this.userFailures = new Map();
        /** @type {Map<string, number[]>} */
        this.ipFailures = new Map();
    }

    /**
     * Prunes timestamps outside the active sliding window and returns the surviving array.
     * @param {Map<string, number[]>} map
     * @param {string} key
     * @param {number} cutoff
     * @returns {number[]}
     * @private
     */
    _pruneKey(map, key, cutoff) {
        const list = map.get(key);
        if (!list) {
            return [];
        }
        const active = list.filter((ts) => ts > cutoff);
        if (active.length === 0) {
            map.delete(key);
        } else if (active.length !== list.length) {
            map.set(key, active);
        }
        return active;
    }

    /**
     * Appends a failure timestamp to `map[key]` while enforcing `maxTrackedKeys`.
     * @param {Map<string, number[]>} map
     * @param {string} key
     * @param {number} now
     * @param {number} cutoff
     * @private
     */
    _pushTimestamp(map, key, now, cutoff) {
        const active = this._pruneKey(map, key, cutoff);
        if (!map.has(key) && map.size >= this.maxTrackedKeys) {
            const oldestKey = map.keys().next().value;
            if (oldestKey !== undefined) {
                map.delete(oldestKey);
            }
        }
        active.push(now);
        map.set(key, active);
    }

    /**
     * Checks whether `(ip, username)` or `ip` is currently rate-limited.
     * @param {string} ip - Client remote IP address
     * @param {string} username - Target startup username
     * @param {number} [now=Date.now()] - Current epoch time in ms
     * @returns {boolean}
     */
    isBlocked(ip, username, now = Date.now()) {
        if (this.maxFailures <= 0 || this.windowMs <= 0) {
            return false;
        }
        const cutoff = now - this.windowMs;
        const userKey = `${ip}:${username}`;
        const userHits = this._pruneKey(this.userFailures, userKey, cutoff);
        if (userHits.length >= this.maxFailures) {
            return true;
        }
        const ipHits = this._pruneKey(this.ipFailures, ip, cutoff);
        return ipHits.length >= this.maxFailures * 2;
    }

    /**
     * Records a failed authentication attempt for `(ip, username)` and `ip`.
     * @param {string} ip - Client remote IP address
     * @param {string} username - Target startup username
     * @param {number} [now=Date.now()] - Current epoch time in ms
     */
    recordFailure(ip, username, now = Date.now()) {
        if (this.maxFailures <= 0 || this.windowMs <= 0) {
            return;
        }
        const cutoff = now - this.windowMs;
        this._pushTimestamp(this.userFailures, `${ip}:${username}`, now, cutoff);
        this._pushTimestamp(this.ipFailures, ip, now, cutoff);
    }

    /**
     * Clears per-user failure history for `(ip, username)` after a successful login.
     * @param {string} ip - Client remote IP address
     * @param {string} username - Authenticated username
     */
    recordSuccess(ip, username) {
        this.userFailures.delete(`${ip}:${username}`);
    }
}
