const MAX_SOCKET_TIMEOUT_MS = 2147483647;
export const DEFAULT_WAL_CHECKPOINT_BYTES = 16 * 1024 * 1024; // 16 MB
export const DEFAULT_WAL_CHECKPOINT_INTERVAL_MS = 5 * 60 * 1000; // 5 minutes

/**
 * Parses and validates a non-negative integer configuration setting up to an optional ceiling.
 * Returns `defaultValue` when `rawValue` is undefined, null, or blank.
 * @param {string|number|undefined|null} rawValue - Raw configuration value
 * @param {number} defaultValue - Fallback value when unset
 * @param {string} envName - Configuration key name for error messages
 * @param {number} [maxValue=Number.MAX_SAFE_INTEGER] - Inclusive maximum allowed integer
 * @returns {number}
 */
function parseNonNegativeIntSetting(rawValue, defaultValue, envName, maxValue = Number.MAX_SAFE_INTEGER) {
    if (rawValue === undefined || rawValue === null) {
        return defaultValue;
    }
    if (typeof rawValue === 'number') {
        if (!Number.isSafeInteger(rawValue) || rawValue < 0 || rawValue > maxValue) {
            throw new Error(
                `Invalid ${envName} value "${rawValue}": expected a non-negative integer up to ${maxValue}`
            );
        }
        return rawValue;
    }
    if (typeof rawValue !== 'string') {
        throw new Error(
            `Invalid ${envName} value "${rawValue}": expected a non-negative integer`
        );
    }
    const trimmed = rawValue.trim();
    if (trimmed === '') {
        return defaultValue;
    }
    if (!/^\d+$/.test(trimmed)) {
        throw new Error(
            `Invalid ${envName} value "${rawValue}": expected a non-negative integer`
        );
    }
    const parsed = Number(trimmed);
    if (!Number.isSafeInteger(parsed) || parsed > maxValue) {
        throw new Error(
            `Invalid ${envName} value "${rawValue}": exceeds maximum supported value (${maxValue})`
        );
    }
    return parsed;
}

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
    return parseNonNegativeIntSetting(rawValue, defaultMs, 'SOCKET_TIMEOUT_MS', MAX_SOCKET_TIMEOUT_MS);
}

/**
 * Parses and validates the WAL size threshold (`WAL_CHECKPOINT_BYTES`) in bytes that triggers
 * automatic background checkpointing. A value of `0` disables size-based auto-checkpointing.
 * @param {string|number|undefined|null} rawValue - Raw byte threshold
 * @param {number} [defaultBytes=DEFAULT_WAL_CHECKPOINT_BYTES] - Fallback threshold when unset
 * @returns {number} Non-negative safe integer byte count (`0` disables size trigger)
 */
export function parseWalCheckpointBytes(rawValue, defaultBytes = DEFAULT_WAL_CHECKPOINT_BYTES) {
    return parseNonNegativeIntSetting(rawValue, defaultBytes, 'WAL_CHECKPOINT_BYTES');
}

/**
 * Parses and validates the periodic checkpoint interval (`WAL_CHECKPOINT_INTERVAL_MS`) in milliseconds.
 * A value of `0` disables timer-based auto-checkpointing.
 * @param {string|number|undefined|null} rawValue - Raw interval in milliseconds
 * @param {number} [defaultMs=DEFAULT_WAL_CHECKPOINT_INTERVAL_MS] - Fallback interval when unset
 * @returns {number} Non-negative integer milliseconds up to 2^31 - 1 (`0` disables timer trigger)
 */
export function parseWalCheckpointIntervalMs(rawValue, defaultMs = DEFAULT_WAL_CHECKPOINT_INTERVAL_MS) {
    return parseNonNegativeIntSetting(rawValue, defaultMs, 'WAL_CHECKPOINT_INTERVAL_MS', MAX_SOCKET_TIMEOUT_MS);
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
