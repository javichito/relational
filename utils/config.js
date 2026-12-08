import fs from 'node:fs';
import { configureLogger } from './Logger.js';
import { normalizeCompressionConfig } from '../storage/lsm/BlockCompression.js';
import {
    DEFAULT_MAX_MEMTABLE_COUNT,
    DEFAULT_L0_SLOWDOWN_TRIGGER,
    DEFAULT_L0_STOP_TRIGGER,
    DEFAULT_SOFT_PENDING_COMPACTION_LIMIT,
    DEFAULT_HARD_PENDING_COMPACTION_LIMIT
} from '../storage/lsm/WriteController.js';

const MAX_SOCKET_TIMEOUT_MS = 2147483647;
export const DEFAULT_WAL_CHECKPOINT_BYTES = 16 * 1024 * 1024; // 16 MB
export const DEFAULT_WAL_CHECKPOINT_INTERVAL_MS = 5 * 60 * 1000; // 5 minutes
export const VALID_SSL_MODES = new Set(['disable', 'allow', 'prefer', 'require', 'verify-ca', 'verify-full']);
export const VALID_PG_AUTH_METHODS = new Set(['trust', 'md5', 'scram-sha-256', 'auto']);
export const VALID_LOG_LEVELS = new Set(['debug', 'info', 'warn', 'error', 'silent']);
export const VALID_LOG_FORMATS = new Set(['json', 'text']);
export const DEFAULT_MAX_CONNECTIONS = 100;
export const DEFAULT_MAX_RECV_BUFFER_BYTES = 64 * 1024 * 1024;
export const DEFAULT_HANDSHAKE_TIMEOUT_MS = 30_000;
export const DEFAULT_AUTH_MAX_FAILURES = 10;
export const DEFAULT_AUTH_WINDOW_MS = 60_000;
export const DEFAULT_WAL_GROUP_COMMIT_DELAY_MS = 0;
export const DEFAULT_WAL_GROUP_COMMIT_MAX_BATCH = 64;
export const DEFAULT_BLOCK_CACHE_BYTES = 64 * 1024 * 1024; // 64 MB
export const DEFAULT_MAX_OPEN_FILES = 256;
export const DEFAULT_TOMBSTONE_RETENTION_MS = 0;
export const DEFAULT_PLAN_CACHE_MAX_SIZE = 1000;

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
 * Parses and validates the SSTable block cache byte budget (`BLOCK_CACHE_BYTES`).
 * A value of `0` disables the LRU block cache.
 * @param {string|number|undefined|null} rawValue - Raw byte budget
 * @param {number} [defaultBytes=DEFAULT_BLOCK_CACHE_BYTES] - Fallback size when unset
 * @returns {number} Non-negative safe integer byte budget (`0` disables block caching)
 */
export function parseBlockCacheSize(rawValue, defaultBytes = DEFAULT_BLOCK_CACHE_BYTES) {
    return parseNonNegativeIntSetting(rawValue, defaultBytes, 'BLOCK_CACHE_BYTES');
}

/**
 * Parses and validates the cluster-wide LRU SSTable/BlobFile open file-descriptor budget (`MAX_OPEN_FILES`).
 * A value of `0` disables the bounded FD cache.
 * @param {string|number|undefined|null} rawValue - Raw descriptor limit
 * @param {number} [defaultMax=DEFAULT_MAX_OPEN_FILES] - Fallback limit when unset
 * @returns {number} Non-negative safe integer descriptor limit (`0` disables FD caching)
 */
export function parseMaxOpenFiles(rawValue, defaultMax = DEFAULT_MAX_OPEN_FILES) {
    return parseNonNegativeIntSetting(rawValue, defaultMax, 'MAX_OPEN_FILES');
}

/**
 * Parses and validates the compaction tombstone retention window (`TOMBSTONE_RETENTION_MS`)
 * in milliseconds. A value of `0` drops eligible bottommost tombstones immediately.
 * @param {string|number|undefined|null} rawValue - Raw retention period in milliseconds
 * @param {number} [defaultMs=DEFAULT_TOMBSTONE_RETENTION_MS] - Fallback retention window when unset
 * @returns {number} Non-negative safe integer retention period in milliseconds
 */
export function parseTombstoneRetentionMs(rawValue, defaultMs = DEFAULT_TOMBSTONE_RETENTION_MS) {
    return parseNonNegativeIntSetting(rawValue, defaultMs, 'TOMBSTONE_RETENTION_MS');
}

/**
 * Parses and validates the maximum compiled query plan cache capacity (`PLAN_CACHE_MAX_SIZE`).
 * A value of `0` disables physical plan caching.
 * @param {string|number|undefined|null} rawValue - Raw maximum entry count
 * @param {number} [defaultSize=DEFAULT_PLAN_CACHE_MAX_SIZE] - Fallback cache capacity when unset
 * @returns {number} Non-negative safe integer capacity (`0` disables plan caching)
 */
export function parsePlanCacheMaxSize(rawValue, defaultSize = DEFAULT_PLAN_CACHE_MAX_SIZE) {
    return parseNonNegativeIntSetting(rawValue, defaultSize, 'PLAN_CACHE_MAX_SIZE');
}

/**
 * Parses and validates LSM write stall controller and optional I/O rate limiter settings
 * (`LSM_MAX_MEMTABLE_COUNT`, `LSM_L0_SLOWDOWN_TRIGGER`, `LSM_L0_STOP_TRIGGER`,
 * `LSM_SOFT_PENDING_COMPACTION_BYTES`, `LSM_HARD_PENDING_COMPACTION_BYTES`, `LSM_RATE_LIMIT_BYTES_PER_SEC`).
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ writeController: { maxMemtableCount: number, l0SlowdownTrigger: number, l0StopTrigger: number, softPendingCompactionLimit: number, hardPendingCompactionLimit: number }, rateLimiter: { bytesPerSecond: number }|null }}
 */
export function parseWriteControllerConfig(env = process.env) {
    const maxMemtableCount = parseNonNegativeIntSetting(
        env.LSM_MAX_MEMTABLE_COUNT,
        DEFAULT_MAX_MEMTABLE_COUNT,
        'LSM_MAX_MEMTABLE_COUNT'
    );
    if (maxMemtableCount < 1) {
        throw new Error('Invalid LSM_MAX_MEMTABLE_COUNT value "0": must be >= 1');
    }

    const l0SlowdownTrigger = parseNonNegativeIntSetting(
        env.LSM_L0_SLOWDOWN_TRIGGER,
        DEFAULT_L0_SLOWDOWN_TRIGGER,
        'LSM_L0_SLOWDOWN_TRIGGER'
    );
    if (l0SlowdownTrigger < 1) {
        throw new Error('Invalid LSM_L0_SLOWDOWN_TRIGGER value "0": must be >= 1');
    }

    const l0StopTrigger = parseNonNegativeIntSetting(
        env.LSM_L0_STOP_TRIGGER,
        Math.max(DEFAULT_L0_STOP_TRIGGER, l0SlowdownTrigger),
        'LSM_L0_STOP_TRIGGER'
    );
    if (l0StopTrigger < l0SlowdownTrigger) {
        throw new Error(
            `Invalid LSM_L0_STOP_TRIGGER value "${l0StopTrigger}": must be >= LSM_L0_SLOWDOWN_TRIGGER (${l0SlowdownTrigger})`
        );
    }

    const softPendingCompactionLimit = parseNonNegativeIntSetting(
        env.LSM_SOFT_PENDING_COMPACTION_BYTES,
        DEFAULT_SOFT_PENDING_COMPACTION_LIMIT,
        'LSM_SOFT_PENDING_COMPACTION_BYTES'
    );
    if (softPendingCompactionLimit < 1) {
        throw new Error('Invalid LSM_SOFT_PENDING_COMPACTION_BYTES value "0": must be >= 1');
    }

    const hardPendingCompactionLimit = parseNonNegativeIntSetting(
        env.LSM_HARD_PENDING_COMPACTION_BYTES,
        Math.max(DEFAULT_HARD_PENDING_COMPACTION_LIMIT, softPendingCompactionLimit),
        'LSM_HARD_PENDING_COMPACTION_BYTES'
    );
    if (hardPendingCompactionLimit < softPendingCompactionLimit) {
        throw new Error(
            `Invalid LSM_HARD_PENDING_COMPACTION_BYTES value "${hardPendingCompactionLimit}": must be >= LSM_SOFT_PENDING_COMPACTION_BYTES (${softPendingCompactionLimit})`
        );
    }

    const bytesPerSecond = parseNonNegativeIntSetting(
        env.LSM_RATE_LIMIT_BYTES_PER_SEC,
        0,
        'LSM_RATE_LIMIT_BYTES_PER_SEC'
    );

    return {
        writeController: {
            maxMemtableCount,
            l0SlowdownTrigger,
            l0StopTrigger,
            softPendingCompactionLimit,
            hardPendingCompactionLimit
        },
        rateLimiter: bytesPerSecond > 0 ? { bytesPerSecond } : null
    };
}

/**
 * Parses and validates SSTable block compression settings from environment variables
 * (`SSTABLE_COMPRESSION`, `SSTABLE_COMPRESSION_LEVEL`, `SSTABLE_MIN_COMPRESSION_RATIO`).
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ compression: 'none'|'deflate'|'zstd', compressionLevel: number, minCompressionRatio: number }}
 */
export function parseSstableCompressionConfig(env = process.env) {
    return normalizeCompressionConfig({
        compression: env.SSTABLE_COMPRESSION,
        compressionLevel: env.SSTABLE_COMPRESSION_LEVEL,
        minCompressionRatio: env.SSTABLE_MIN_COMPRESSION_RATIO
    });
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

/**
 * Parses and validates PgWire TLS/SSL settings from environment variables
 * (`PG_SSL_MODE`, `PG_SSL_CERT`, `PG_SSL_KEY`, `PG_SSL_CA`).
 * Returns `null` when TLS is disabled or unconfigured under permissive modes.
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ mode: string, cert: Buffer, key: Buffer, ca?: Buffer, requireTls: boolean, requestCert: boolean, rejectUnauthorized: boolean, minVersion: string }|null}
 */
export function parseTlsConfig(env = process.env) {
    const rawMode = env.PG_SSL_MODE ? String(env.PG_SSL_MODE).trim().toLowerCase() : '';
    if (rawMode && !VALID_SSL_MODES.has(rawMode)) {
        throw new Error(
            `Invalid PG_SSL_MODE value "${env.PG_SSL_MODE}": expected one of ${[...VALID_SSL_MODES].join(', ')}`
        );
    }

    if (rawMode === 'disable') {
        return null;
    }

    const certPath = env.PG_SSL_CERT ? String(env.PG_SSL_CERT).trim() : '';
    const keyPath = env.PG_SSL_KEY ? String(env.PG_SSL_KEY).trim() : '';
    const caPath = env.PG_SSL_CA ? String(env.PG_SSL_CA).trim() : '';

    if (Boolean(certPath) !== Boolean(keyPath)) {
        throw new Error('Both PG_SSL_CERT and PG_SSL_KEY must be specified to enable TLS');
    }

    const requireTls = rawMode === 'require' || rawMode === 'verify-ca' || rawMode === 'verify-full';
    const verifyClient = rawMode === 'verify-ca' || rawMode === 'verify-full';

    if (!certPath && !keyPath) {
        if (requireTls) {
            throw new Error(`PG_SSL_MODE=${rawMode} requires PG_SSL_CERT and PG_SSL_KEY`);
        }
        return null;
    }

    const mode = rawMode || 'prefer';
    if (verifyClient && !caPath) {
        throw new Error(`PG_SSL_MODE=${mode} requires PG_SSL_CA`);
    }

    const cert = fs.readFileSync(certPath);
    const key = fs.readFileSync(keyPath);
    const ca = caPath ? fs.readFileSync(caPath) : undefined;

    return {
        mode,
        cert,
        key,
        ...(ca !== undefined ? { ca } : {}),
        requireTls,
        requestCert: verifyClient,
        rejectUnauthorized: verifyClient,
        minVersion: 'TLSv1.2'
    };
}

/**
 * Resolves and validates the PgWire authentication method (`PG_AUTH_METHOD`).
 * Defaults to `'md5'` when static `PG_USER`/`PG_PASSWORD` are supplied, `'scram-sha-256'`
 * when `NODE_ENV === 'production'`, and `'auto'` otherwise (enforcing SCRAM/MD5 for roles
 * with persisted password verifiers while permitting passwordless local dev roles).
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {'trust'|'md5'|'scram-sha-256'|'auto'}
 */
export function parseAuthMethod(env = process.env) {
    const raw = env.PG_AUTH_METHOD ? String(env.PG_AUTH_METHOD).trim().toLowerCase() : '';
    if (raw) {
        if (!VALID_PG_AUTH_METHODS.has(raw)) {
            throw new Error(
                `Invalid PG_AUTH_METHOD value "${env.PG_AUTH_METHOD}": expected one of ${[...VALID_PG_AUTH_METHODS].join(', ')}`
            );
        }
        return raw;
    }
    if (env.PG_USER && env.PG_PASSWORD) {
        return 'md5';
    }
    if (env.NODE_ENV === 'production') {
        return 'scram-sha-256';
    }
    return 'auto';
}

/**
 * Parses `PG_MAX_CONNECTIONS` (0 disables the global connection cap).
 * @param {string|number|undefined|null} rawValue - Raw connection limit
 * @param {number} [defaultMax=DEFAULT_MAX_CONNECTIONS] - Fallback cap when unset
 * @returns {number}
 */
export function parseMaxConnections(rawValue, defaultMax = DEFAULT_MAX_CONNECTIONS) {
    return parseNonNegativeIntSetting(rawValue, defaultMax, 'PG_MAX_CONNECTIONS');
}

/**
 * Parses `PG_MAX_RECV_BUFFER_BYTES` (0 disables; positive values must be >= 1024 bytes).
 * @param {string|number|undefined|null} rawValue - Raw buffer cap in bytes
 * @param {number} [defaultBytes=DEFAULT_MAX_RECV_BUFFER_BYTES] - Fallback byte cap when unset
 * @returns {number}
 */
export function parseMaxRecvBufferBytes(rawValue, defaultBytes = DEFAULT_MAX_RECV_BUFFER_BYTES) {
    const parsed = parseNonNegativeIntSetting(rawValue, defaultBytes, 'PG_MAX_RECV_BUFFER_BYTES');
    if (parsed > 0 && parsed < 1024) {
        throw new Error(
            `Invalid PG_MAX_RECV_BUFFER_BYTES value "${rawValue}": must be 0 (disabled) or at least 1024 bytes`
        );
    }
    return parsed;
}

/**
 * Parses `PG_HANDSHAKE_TIMEOUT_MS` (0 disables; max 2^31 - 1 ms).
 * @param {string|number|undefined|null} rawValue - Raw handshake timeout in milliseconds
 * @param {number} [defaultMs=DEFAULT_HANDSHAKE_TIMEOUT_MS] - Fallback timeout when unset
 * @returns {number}
 */
export function parseHandshakeTimeoutMs(rawValue, defaultMs = DEFAULT_HANDSHAKE_TIMEOUT_MS) {
    return parseNonNegativeIntSetting(rawValue, defaultMs, 'PG_HANDSHAKE_TIMEOUT_MS', MAX_SOCKET_TIMEOUT_MS);
}

/**
 * Parses `PG_AUTH_MAX_FAILURES` and `PG_AUTH_WINDOW_MS` for authentication brute-force rate limiting.
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ maxFailures: number, windowMs: number }}
 */
export function parseAuthRateLimitConfig(env = process.env) {
    const maxFailures = parseNonNegativeIntSetting(
        env.PG_AUTH_MAX_FAILURES,
        DEFAULT_AUTH_MAX_FAILURES,
        'PG_AUTH_MAX_FAILURES'
    );
    const windowMs = parseNonNegativeIntSetting(
        env.PG_AUTH_WINDOW_MS,
        DEFAULT_AUTH_WINDOW_MS,
        'PG_AUTH_WINDOW_MS',
        MAX_SOCKET_TIMEOUT_MS
    );
    if (maxFailures > 0 && windowMs === 0) {
        throw new Error('Invalid PG_AUTH_WINDOW_MS value "0": must be > 0 when PG_AUTH_MAX_FAILURES > 0');
    }
    return { maxFailures, windowMs };
}

export const DEFAULT_SHUTDOWN_GRACE_MS = 10_000;

/**
 * Parses shutdown grace period in milliseconds from an environment variable value.
 * Returns `defaultMs` when unset or empty; `0` forces immediate connection termination.
 * @param {string|undefined} rawValue - Raw env string (e.g., process.env.SHUTDOWN_GRACE_MS)
 * @param {number} [defaultMs=DEFAULT_SHUTDOWN_GRACE_MS] - Default grace period in ms
 * @returns {number} Grace period in milliseconds (`>= 0`)
 */
export function parseShutdownGraceMs(rawValue, defaultMs = DEFAULT_SHUTDOWN_GRACE_MS) {
    return parseNonNegativeIntSetting(rawValue, defaultMs, 'SHUTDOWN_GRACE_MS', MAX_SOCKET_TIMEOUT_MS);
}

/**
 * Parses WAL leader/follower group commit settings (`WAL_GROUP_COMMIT_DELAY_MS`,
 * `WAL_GROUP_COMMIT_MAX_BATCH`).
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ delayMs: number, maxBatchSize: number }}
 */
export function parseWalGroupCommitConfig(env = process.env) {
    const delayMs = parseNonNegativeIntSetting(
        env.WAL_GROUP_COMMIT_DELAY_MS,
        DEFAULT_WAL_GROUP_COMMIT_DELAY_MS,
        'WAL_GROUP_COMMIT_DELAY_MS',
        1000
    );
    const maxBatchSize = parseNonNegativeIntSetting(
        env.WAL_GROUP_COMMIT_MAX_BATCH,
        DEFAULT_WAL_GROUP_COMMIT_MAX_BATCH,
        'WAL_GROUP_COMMIT_MAX_BATCH',
        4096
    );
    if (maxBatchSize === 0) {
        throw new Error('Invalid WAL_GROUP_COMMIT_MAX_BATCH value "0": must be >= 1');
    }
    return { delayMs, maxBatchSize };
}

/**
 * Parses and validates structured logging configuration (`LOG_LEVEL`, `LOG_FORMAT`,
 * and `LOG_MIN_DURATION_STATEMENT`).
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ level: string, format: string, minDurationStatementMs: number }}
 */
export function parseLogConfig(env = process.env) {
    const rawLevel = env.LOG_LEVEL ? String(env.LOG_LEVEL).trim().toLowerCase() : 'info';
    if (!VALID_LOG_LEVELS.has(rawLevel)) {
        throw new Error(
            `Invalid LOG_LEVEL value "${env.LOG_LEVEL}": expected one of ${[...VALID_LOG_LEVELS].join(', ')}`
        );
    }

    const defaultFormat = env.NODE_ENV === 'production' ? 'json' : 'text';
    const rawFormat = env.LOG_FORMAT ? String(env.LOG_FORMAT).trim().toLowerCase() : defaultFormat;
    if (!VALID_LOG_FORMATS.has(rawFormat)) {
        throw new Error(
            `Invalid LOG_FORMAT value "${env.LOG_FORMAT}": expected one of ${[...VALID_LOG_FORMATS].join(', ')}`
        );
    }

    let minDurationStatementMs = -1;
    if (env.LOG_MIN_DURATION_STATEMENT !== undefined && String(env.LOG_MIN_DURATION_STATEMENT).trim() !== '') {
        const trimmed = String(env.LOG_MIN_DURATION_STATEMENT).trim();
        if (trimmed === '-1') {
            minDurationStatementMs = -1;
        } else {
            minDurationStatementMs = parseNonNegativeIntSetting(
                trimmed,
                -1,
                'LOG_MIN_DURATION_STATEMENT',
                MAX_SOCKET_TIMEOUT_MS
            );
        }
    }

    return {
        level: rawLevel,
        format: rawFormat,
        minDurationStatementMs
    };
}

/**
 * Parses configuration for the optional HTTP observability server (`METRICS_PORT` / `HEALTH_PORT`,
 * `METRICS_HOST` / `HEALTH_HOST`). Disabled unless a port env var is explicitly set, and binds
 * loopback `'127.0.0.1'` by default so public `HOST` overrides do not expose `/metrics` unintentionally.
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ enabled: boolean, port: number, host: string }}
 */
export function parseAdminServerConfig(env = process.env) {
    const rawPort = env.METRICS_PORT ?? env.HEALTH_PORT;
    const host = env.METRICS_HOST || env.HEALTH_HOST || '127.0.0.1';
    if (rawPort === undefined || rawPort === null || String(rawPort).trim() === '') {
        return { enabled: false, port: 0, host };
    }
    const envName = env.METRICS_PORT !== undefined ? 'METRICS_PORT' : 'HEALTH_PORT';
    const port = parseNonNegativeIntSetting(rawPort, 0, envName, 65535);
    return { enabled: true, port, host };
}

/**
 * Parses WAL archiving configuration (`WAL_ARCHIVE_DIR`, `WAL_ARCHIVE_COMMAND`).
 * When `WAL_ARCHIVE_COMMAND` is provided, `WAL_ARCHIVE_DIR` must also be configured.
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ archiveDir: string|null, archiveCommand: string|null }}
 */
export function parseWalArchiveConfig(env = process.env) {
    const rawDir = env.WAL_ARCHIVE_DIR !== undefined && env.WAL_ARCHIVE_DIR !== null
        ? String(env.WAL_ARCHIVE_DIR).trim()
        : '';
    const rawCommand = env.WAL_ARCHIVE_COMMAND !== undefined && env.WAL_ARCHIVE_COMMAND !== null
        ? String(env.WAL_ARCHIVE_COMMAND).trim()
        : '';

    const archiveDir = rawDir || null;
    const archiveCommand = rawCommand || null;

    if (archiveCommand && !archiveDir) {
        throw new Error('WAL_ARCHIVE_COMMAND requires WAL_ARCHIVE_DIR to be configured');
    }

    return { archiveDir, archiveCommand };
}

export const DEFAULT_WAL_ARCHIVE_TIMEOUT_MS = 60_000;

/**
 * Parses and validates the periodic WAL archival RPO timeout (`WAL_ARCHIVE_TIMEOUT_MS`)
 * in milliseconds. A value of `0` disables timer-driven WAL segment archiving.
 * @param {string|number|undefined|null} rawValue - Raw timeout in milliseconds
 * @param {number} [defaultMs=DEFAULT_WAL_ARCHIVE_TIMEOUT_MS] - Fallback timeout when unset
 * @returns {number} Non-negative integer milliseconds (`0` disables timer)
 */
export function parseWalArchiveTimeoutMs(rawValue, defaultMs = DEFAULT_WAL_ARCHIVE_TIMEOUT_MS) {
    return parseNonNegativeIntSetting(rawValue, defaultMs, 'WAL_ARCHIVE_TIMEOUT_MS', MAX_SOCKET_TIMEOUT_MS);
}

export const VALID_REPLICATION_ROLES = new Set(['primary', 'standby']);
export const VALID_SYNCHRONOUS_COMMIT_MODES = new Set(['off', 'local', 'remote_write', 'on', 'remote_apply']);
export const DEFAULT_REPL_SEGMENT_BYTES = 16 * 1024 * 1024;
export const DEFAULT_WAL_KEEP_SIZE_BYTES = 64 * 1024 * 1024;

/**
 * Parses and validates optional TLS client settings for a standby's replication connection.
 * @param {NodeJS.ProcessEnv} env - Environment variables to inspect
 * @returns {Object|null}
 */
function parseReplicationTlsConfig(env) {
    const rawSslMode = (env.PRIMARY_SSL_MODE ?? env.REPL_SSL_MODE ?? '').trim().toLowerCase();
    if (rawSslMode && !VALID_SSL_MODES.has(rawSslMode)) {
        throw new Error(
            `Invalid PRIMARY_SSL_MODE value "${env.PRIMARY_SSL_MODE ?? env.REPL_SSL_MODE}": expected one of ${[...VALID_SSL_MODES].join(', ')}`
        );
    }
    if (rawSslMode === 'disable') {
        return null;
    }

    const caPath = (env.PRIMARY_SSL_CA ?? env.REPL_SSL_CA ?? '').trim();
    const certPath = (env.PRIMARY_SSL_CERT ?? env.REPL_SSL_CERT ?? '').trim();
    const keyPath = (env.PRIMARY_SSL_KEY ?? env.REPL_SSL_KEY ?? '').trim();
    const servername = (env.PRIMARY_SSL_SERVERNAME ?? env.REPL_SSL_SERVERNAME ?? '').trim();

    if (Boolean(certPath) !== Boolean(keyPath)) {
        throw new Error('Both PRIMARY_SSL_CERT and PRIMARY_SSL_KEY must be specified to enable client TLS certificates');
    }

    if (!rawSslMode && !caPath && !certPath) {
        return null;
    }

    const mode = rawSslMode || 'require';
    const requireTls = mode === 'require' || mode === 'verify-ca' || mode === 'verify-full';
    const verifyServer = mode === 'verify-ca' || mode === 'verify-full';
    if (verifyServer && !caPath) {
        throw new Error(`PRIMARY_SSL_MODE=${mode} requires PRIMARY_SSL_CA`);
    }

    const ca = caPath ? fs.readFileSync(caPath) : undefined;
    const cert = certPath ? fs.readFileSync(certPath) : undefined;
    const key = keyPath ? fs.readFileSync(keyPath) : undefined;

    return {
        mode,
        requireTls,
        rejectUnauthorized: verifyServer,
        minVersion: 'TLSv1.2',
        ...(ca !== undefined ? { ca } : {}),
        ...(cert !== undefined ? { cert, key } : {}),
        ...(servername ? { servername } : {})
    };
}

/**
 * Parses streaming replication configuration from environment variables
 * (`REPL_ROLE`, `PRIMARY_HOST`, `PRIMARY_PORT`, `PRIMARY_USER`, `PRIMARY_PASSWORD`,
 * `REPL_APP_NAME`, `REPL_SLOT_NAME`, `REPL_CREATE_SLOT`, `PRIMARY_SSL_*`,
 * `SYNCHRONOUS_COMMIT`, `SYNCHRONOUS_STANDBY_NAMES`, `REPL_SYNC_TIMEOUT_MS`,
 * `REPL_SEGMENT_BYTES`, `WAL_KEEP_SIZE`, `MAX_REPL_LOG_BYTES`).
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to inspect
 * @returns {{ role: 'primary'|'standby'|null, primaryConnInfo: Object|null, synchronousCommit: string, synchronousStandbyNames: string[], syncTimeoutMs: number, segmentMaxBytes: number, walKeepSizeBytes: number, maxReplLogBytes: number }}
 */
export function parseReplicationConfig(env = process.env) {
    const rawRole = env.REPL_ROLE !== undefined && env.REPL_ROLE !== null
        ? String(env.REPL_ROLE).trim().toLowerCase()
        : '';
    if (rawRole && !VALID_REPLICATION_ROLES.has(rawRole)) {
        throw new Error(`Invalid REPL_ROLE value "${env.REPL_ROLE}": expected 'primary' or 'standby'`);
    }
    const role = rawRole || null;

    const primaryHost = env.PRIMARY_HOST ? String(env.PRIMARY_HOST).trim() : '';
    const rawPrimaryPort = env.PRIMARY_PORT;
    let primaryConnInfo = null;
    if (primaryHost) {
        const primaryPort = parseNonNegativeIntSetting(rawPrimaryPort, 5432, 'PRIMARY_PORT', 65535);
        if (primaryPort < 1) {
            throw new Error(`Invalid PRIMARY_PORT value "${rawPrimaryPort}": expected 1..65535`);
        }
        const slotName = env.REPL_SLOT_NAME ? String(env.REPL_SLOT_NAME).trim() : null;
        const tlsConfig = parseReplicationTlsConfig(env);
        primaryConnInfo = {
            host: primaryHost,
            port: primaryPort,
            user: env.PRIMARY_USER ? String(env.PRIMARY_USER).trim() : 'postgres',
            password: env.PRIMARY_PASSWORD !== undefined ? String(env.PRIMARY_PASSWORD) : '',
            applicationName: env.REPL_APP_NAME ? String(env.REPL_APP_NAME).trim() : 'standby',
            ...(slotName ? { slotName } : {}),
            ...(env.REPL_CREATE_SLOT === 'true' ? { createSlot: true } : {}),
            ...(tlsConfig ? { tls: tlsConfig } : {})
        };
    }

    const rawSyncCommit = env.SYNCHRONOUS_COMMIT !== undefined && env.SYNCHRONOUS_COMMIT !== null
        ? String(env.SYNCHRONOUS_COMMIT).trim().toLowerCase()
        : 'on';
    const synchronousCommit = rawSyncCommit || 'on';
    if (!VALID_SYNCHRONOUS_COMMIT_MODES.has(synchronousCommit)) {
        throw new Error(
            `Invalid SYNCHRONOUS_COMMIT value "${env.SYNCHRONOUS_COMMIT}": expected one of ${[...VALID_SYNCHRONOUS_COMMIT_MODES].join(', ')}`
        );
    }

    const rawStandbyNames = env.SYNCHRONOUS_STANDBY_NAMES !== undefined && env.SYNCHRONOUS_STANDBY_NAMES !== null
        ? String(env.SYNCHRONOUS_STANDBY_NAMES)
        : '';
    const synchronousStandbyNames = rawStandbyNames
        .split(',')
        .map(s => s.trim())
        .filter(Boolean);

    const syncTimeoutMs = parseNonNegativeIntSetting(
        env.REPL_SYNC_TIMEOUT_MS,
        30_000,
        'REPL_SYNC_TIMEOUT_MS',
        MAX_SOCKET_TIMEOUT_MS
    );

    const segmentMaxBytes = parseNonNegativeIntSetting(
        env.REPL_SEGMENT_BYTES,
        DEFAULT_REPL_SEGMENT_BYTES,
        'REPL_SEGMENT_BYTES'
    );
    if (segmentMaxBytes > 0 && segmentMaxBytes < 256) {
        throw new Error(`Invalid REPL_SEGMENT_BYTES value "${env.REPL_SEGMENT_BYTES}": must be 0 or >= 256`);
    }

    const walKeepSizeBytes = parseNonNegativeIntSetting(
        env.WAL_KEEP_SIZE,
        DEFAULT_WAL_KEEP_SIZE_BYTES,
        'WAL_KEEP_SIZE'
    );

    const maxReplLogBytes = parseNonNegativeIntSetting(
        env.MAX_REPL_LOG_BYTES,
        0,
        'MAX_REPL_LOG_BYTES'
    );

    return {
        role,
        primaryConnInfo,
        synchronousCommit,
        synchronousStandbyNames,
        syncTimeoutMs,
        segmentMaxBytes,
        walKeepSizeBytes,
        maxReplLogBytes
    };
}

let activeConfigReloader = null;

/**
 * Registers the server-wide configuration reloader invoked by `SIGHUP` and `pg_reload_conf()`.
 * Pass `null` to clear a previously registered reloader (e.g., on server shutdown).
 * @param {((env?: NodeJS.ProcessEnv) => boolean)|null} reloaderFn - Server reload callback
 */
export function registerConfigReloader(reloaderFn) {
    activeConfigReloader = typeof reloaderFn === 'function' ? reloaderFn : null;
}

/**
 * Reloads dynamic server configuration (`LOG_LEVEL`, `LOG_FORMAT`, `LOG_MIN_DURATION_STATEMENT`,
 * and, when a server reloader is registered, `PG_MAX_CONNECTIONS` and PgWire TLS certificates).
 * Validates all parsed values before mutating active runtime state.
 * @param {NodeJS.ProcessEnv} [env=process.env] - Environment variables to read
 * @returns {boolean} True when configuration reload succeeded
 */
export function reloadConfig(env = process.env) {
    if (activeConfigReloader) {
        return Boolean(activeConfigReloader(env));
    }
    const logCfg = parseLogConfig(env);
    configureLogger({
        level: logCfg.level,
        format: logCfg.format,
        minDurationStatementMs: logCfg.minDurationStatementMs
    });
    return true;
}
