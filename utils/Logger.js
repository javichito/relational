export const LOG_LEVEL_VALUES = Object.freeze({
    debug: 10,
    info: 20,
    warn: 30,
    error: 40,
    silent: 50
});

/**
 * Formats a single field value cleanly for text log lines without breaking line boundaries.
 * @param {*} value - Structured log field value
 * @returns {string}
 */
function formatTextField(value) {
    if (value === null || value === undefined) {
        return String(value);
    }
    if (typeof value === 'number' || typeof value === 'boolean') {
        return String(value);
    }
    const str = String(value).replace(/\r?\n/g, ' ');
    return /[\s="]/.test(str) ? JSON.stringify(str) : str;
}

/**
 * Structured logger supporting both JSON-line emission (production) and compact text output (dev),
 * child component/session bindings, level filtering, and slow-query reporting.
 */
export class Logger {
    /**
     * @param {Object} [options={}]
     * @param {'debug'|'info'|'warn'|'error'|'silent'} [options.level='info'] - Minimum log severity
     * @param {'json'|'text'} [options.format='text'] - Output line format
     * @param {string} [options.component='server'] - Logical component name
     * @param {Object} [options.bindings={}] - Static metadata merged into every log entry
     * @param {((line: string, entry: Object) => void)|null} [options.sink=null] - Custom log sink callback
     */
    constructor({
        level = 'info',
        format = 'text',
        component = 'server',
        bindings = {},
        sink = null
    } = {}) {
        this._shared = {
            level: Object.hasOwn(LOG_LEVEL_VALUES, level) ? level : 'info',
            format: format === 'json' ? 'json' : 'text',
            sink: typeof sink === 'function' ? sink : null
        };
        this.component = component;
        this.bindings = { ...bindings };
    }

    /**
     * Current configured log level.
     * @returns {'debug'|'info'|'warn'|'error'|'silent'}
     */
    get level() {
        return this._shared.level;
    }

    /**
     * Current configured output format (`'json'` or `'text'`).
     * @returns {'json'|'text'}
     */
    get format() {
        return this._shared.format;
    }

    /**
     * Updates the log threshold dynamically for this logger (and its shared children).
     * @param {'debug'|'info'|'warn'|'error'|'silent'} level - New minimum severity
     */
    setLevel(level) {
        if (!Object.hasOwn(LOG_LEVEL_VALUES, level)) {
            throw new Error(`Invalid log level "${level}"`);
        }
        this._shared.level = level;
    }

    /**
     * Updates the output serialization format (`'json'` or `'text'`).
     * @param {'json'|'text'} format - Output format
     */
    setFormat(format) {
        if (format !== 'json' && format !== 'text') {
            throw new Error(`Invalid log format "${format}"`);
        }
        this._shared.format = format;
    }

    /**
     * Creates a child logger sharing level/format/sink configuration with merged metadata bindings.
     * @param {Object} [extraBindings={}] - Additional context (`component`, `pid`, etc.)
     * @returns {Logger}
     */
    child(extraBindings = {}) {
        const nextComp = extraBindings.component || this.component;
        const merged = { ...this.bindings, ...extraBindings };
        delete merged.component;
        const childLogger = new Logger({
            level: this._shared.level,
            format: this._shared.format,
            component: nextComp,
            bindings: merged,
            sink: this._shared.sink
        });
        childLogger._shared = this._shared;
        return childLogger;
    }

    /**
     * Emits a log entry if `level` meets or exceeds the configured severity threshold.
     * @param {'debug'|'info'|'warn'|'error'} level - Entry severity
     * @param {string} msg - Log message
     * @param {Object} [fields={}] - Optional structured key-value attributes
     */
    log(level, msg, fields = {}) {
        const threshold = LOG_LEVEL_VALUES[this._shared.level] ?? LOG_LEVEL_VALUES.info;
        const severity = LOG_LEVEL_VALUES[level] ?? LOG_LEVEL_VALUES.info;
        if (severity < threshold) {
            return;
        }

        const entry = {
            ts: new Date().toISOString(),
            level,
            component: this.component,
            msg,
            ...this.bindings,
            ...fields
        };

        let line;
        if (this._shared.format === 'json') {
            line = JSON.stringify(entry);
        } else {
            const extra = [];
            for (const [k, v] of Object.entries({ ...this.bindings, ...fields })) {
                if (v !== undefined) {
                    extra.push(`${k}=${formatTextField(v)}`);
                }
            }
            const suffix = extra.length > 0 ? ` ${extra.join(' ')}` : '';
            line = `[${entry.ts}] ${level.toUpperCase()} [${entry.component}] ${msg}${suffix}`;
        }

        if (this._shared.sink) {
            this._shared.sink(line, entry);
            return;
        }

        if (severity >= LOG_LEVEL_VALUES.warn) {
            console.error(line);
        } else {
            console.log(line);
        }
    }

    /**
     * Logs a debug message.
     * @param {string} msg - Message
     * @param {Object} [fields] - Structured attributes
     */
    debug(msg, fields) {
        this.log('debug', msg, fields);
    }

    /**
     * Logs an informational message.
     * @param {string} msg - Message
     * @param {Object} [fields] - Structured attributes
     */
    info(msg, fields) {
        this.log('info', msg, fields);
    }

    /**
     * Logs a warning message.
     * @param {string} msg - Message
     * @param {Object} [fields] - Structured attributes
     */
    warn(msg, fields) {
        this.log('warn', msg, fields);
    }

    /**
     * Logs an error message.
     * @param {string} msg - Message
     * @param {Object} [fields] - Structured attributes
     */
    error(msg, fields) {
        this.log('error', msg, fields);
    }
}

const defaultLogger = new Logger({
    level: 'info',
    format: process.env.NODE_ENV === 'production' ? 'json' : 'text',
    component: 'server'
});
let defaultMinDurationStatementMs = -1;

/**
 * Returns the shared root structured logger instance.
 * @returns {Logger}
 */
export function getLogger() {
    return defaultLogger;
}

/**
 * Returns the globally configured `LOG_MIN_DURATION_STATEMENT` threshold in ms (`-1` when disabled).
 * @returns {number}
 */
export function getDefaultMinDurationStatementMs() {
    return defaultMinDurationStatementMs;
}

/**
 * Configures the shared root logger instance and optional slow-query duration threshold.
 * @param {Object} [options={}]
 * @param {'debug'|'info'|'warn'|'error'|'silent'} [options.level] - Log threshold
 * @param {'json'|'text'} [options.format] - Line serialization format
 * @param {number} [options.minDurationStatementMs] - Global slow query threshold in ms
 * @param {((line: string, entry: Object) => void)|null} [options.sink] - Optional sink override
 * @returns {Logger}
 */
export function configureLogger(options = {}) {
    if (options.level !== undefined) {
        defaultLogger.setLevel(options.level);
    }
    if (options.format !== undefined) {
        defaultLogger.setFormat(options.format);
    }
    if (options.sink !== undefined) {
        defaultLogger._shared.sink = typeof options.sink === 'function' ? options.sink : null;
    }
    if (options.minDurationStatementMs !== undefined) {
        defaultMinDurationStatementMs = options.minDurationStatementMs;
    }
    return defaultLogger;
}

/**
 * Redacts `PASSWORD '...'` SQL string literals before emitting query text to logs.
 * @param {string} sql - Raw SQL text
 * @returns {string}
 */
export function redactSqlSecrets(sql) {
    return String(sql || '').replace(/\b(PASSWORD\s*(?:=\s*)?)'(?:''|[^'])*'/gi, "$1'***'");
}

/**
 * Emits a slow-query structured log entry when `durationMs >= thresholdMs` and logging is enabled (`thresholdMs >= 0`).
 * @param {Logger} logger - Target logger instance
 * @param {Object} details - Execution metadata
 * @param {number} details.durationMs - Elapsed statement duration in milliseconds
 * @param {number} details.thresholdMs - Active `log_min_duration_statement` threshold (`-1` disables)
 * @param {string} details.sql - Statement SQL text or AST fallback
 * @param {string} [details.user] - Active role name
 * @param {string} [details.database] - Active database name
 * @param {number|null} [details.pid] - Connection backend PID
 * @param {number|null} [details.rowCount] - Affected or returned row count
 * @param {Error|null} [details.error] - Execution error if statement failed
 */
export function logSlowQuery(logger, {
    durationMs,
    thresholdMs,
    sql,
    user = 'postgres',
    database = 'relational',
    pid = null,
    rowCount = null,
    error = null
}) {
    if (!logger || thresholdMs < 0 || durationMs < thresholdMs) {
        return;
    }
    const rawSql = redactSqlSecrets(sql);
    const truncatedSql = rawSql.length > 2048 ? `${rawSql.slice(0, 2048)}...` : rawSql;
    const fields = {
        event: 'slow_query',
        duration_ms: Number(durationMs.toFixed(3)),
        threshold_ms: thresholdMs,
        user,
        database,
        ...(pid !== null && pid !== undefined ? { pid } : {}),
        ...(rowCount !== null && rowCount !== undefined ? { row_count: rowCount } : {}),
        sql: truncatedSql
    };
    if (error) {
        fields.error = error.message;
        if (error.sqlState) {
            fields.sqlstate = error.sqlState;
        }
        logger.warn('slow query completed with error', fields);
    } else {
        logger.info('slow query', fields);
    }
}
