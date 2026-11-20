const MAX_SOCKET_TIMEOUT_MS = 2147483647;

/**
 * Parses and validates a socket idle timeout value (e.g. from SOCKET_TIMEOUT_MS)
 * as a non-negative integer in milliseconds. Node.js v24 rejects string arguments
 * to socket.setTimeout() with ERR_INVALID_ARG_TYPE, and values above 2^31 - 1
 * overflow internal timers.
 *
 * Returns `defaultMs` (0 = disabled) when `rawValue` is undefined, null, or blank.
 * @param {string|number|undefined|null} rawValue - Raw timeout value from environment or caller
 * @param {number} [defaultMs=0] - Fallback timeout when rawValue is unset
 * @returns {number} Non-negative integer timeout in milliseconds (0 disables idle timeout)
 */
export function parseSocketTimeoutMs(rawValue, defaultMs = 0) {
    if (rawValue === undefined || rawValue === null) {
        return defaultMs;
    }
    if (typeof rawValue === 'number') {
        if (!Number.isSafeInteger(rawValue) || rawValue < 0 || rawValue > MAX_SOCKET_TIMEOUT_MS) {
            throw new Error(
                `Invalid SOCKET_TIMEOUT_MS value "${rawValue}": expected a non-negative integer up to ${MAX_SOCKET_TIMEOUT_MS}`
            );
        }
        return rawValue;
    }
    if (typeof rawValue !== 'string') {
        throw new Error(
            `Invalid SOCKET_TIMEOUT_MS value "${rawValue}": expected a non-negative integer`
        );
    }
    const trimmed = rawValue.trim();
    if (trimmed === '') {
        return defaultMs;
    }
    if (!/^\d+$/.test(trimmed)) {
        throw new Error(
            `Invalid SOCKET_TIMEOUT_MS value "${rawValue}": expected a non-negative integer`
        );
    }
    const parsed = Number(trimmed);
    if (!Number.isSafeInteger(parsed) || parsed > MAX_SOCKET_TIMEOUT_MS) {
        throw new Error(
            `Invalid SOCKET_TIMEOUT_MS value "${rawValue}": exceeds maximum supported timeout (${MAX_SOCKET_TIMEOUT_MS} ms)`
        );
    }
    return parsed;
}

/**
 * Returns whether the unauthenticated legacy TCP JSON server should be started.
 * Disabled by default to prevent exposing an unauthenticated execution endpoint;
 * opt in via ENABLE_LEGACY_TCP=true or NODE_ENV=development.
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {boolean}
 */
export function isLegacyTcpEnabled(env = process.env) {
    return env.ENABLE_LEGACY_TCP === 'true' || env.NODE_ENV === 'development';
}
