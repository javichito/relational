export const DEFAULT_PLAN_CACHE_MAX_SIZE = 1000;

/**
 * Normalizes a SQL query string by stripping SQL comments and collapsing unquoted whitespace
 * outside quoted string literals and double-quoted identifiers. When `parameterizeLiterals`
 * is enabled, string and numeric literals outside identifiers are replaced with sequential
 * `$1`, `$2`, ... placeholders.
 *
 * @param {string} sql - Raw SQL text
 * @param {Object} [options={}]
 * @param {boolean} [options.parameterizeLiterals=false] - Extract literals into positional parameters
 * @returns {string|{ normalizedSql: string, params: Array<*> }}
 */
export function normalizeQuery(sql, options = {}) {
    if (typeof sql !== 'string') {
        throw new TypeError('normalizeQuery expects a SQL string');
    }

    const parameterize = Boolean(options?.parameterizeLiterals);
    const params = [];
    const tokens = [];
    const len = sql.length;
    let i = 0;

    const isIdentChar = (ch) => /[A-Za-z0-9_$]/.test(ch);
    const isDigit = (ch) => ch >= '0' && ch <= '9';

    while (i < len) {
        const ch = sql[i];

        // Skip whitespace runs
        if (/\s/.test(ch)) {
            while (i < len && /\s/.test(sql[i])) i++;
            continue;
        }

        // Skip line comments
        if (ch === '-' && i + 1 < len && sql[i + 1] === '-') {
            i += 2;
            while (i < len && sql[i] !== '\n') i++;
            continue;
        }

        // Skip block comments
        if (ch === '/' && i + 1 < len && sql[i + 1] === '*') {
            i += 2;
            while (i + 1 < len && !(sql[i] === '*' && sql[i + 1] === '/')) i++;
            i += 2;
            continue;
        }

        // Single-quoted string literal
        if (ch === '\'') {
            let j = i + 1;
            let unescaped = '';
            while (j < len) {
                if (sql[j] === '\'') {
                    if (j + 1 < len && sql[j + 1] === '\'') {
                        unescaped += '\'';
                        j += 2;
                        continue;
                    }
                    j++;
                    break;
                }
                unescaped += sql[j];
                j++;
            }
            if (parameterize) {
                params.push(unescaped);
                tokens.push({ type: 'param', text: `$${params.length}` });
            } else {
                tokens.push({ type: 'lit', text: sql.slice(i, j) });
            }
            i = j;
            continue;
        }

        // Double-quoted identifier
        if (ch === '"') {
            let j = i + 1;
            while (j < len) {
                if (sql[j] === '"') {
                    if (j + 1 < len && sql[j + 1] === '"') {
                        j += 2;
                        continue;
                    }
                    j++;
                    break;
                }
                j++;
            }
            tokens.push({ type: 'word', text: sql.slice(i, j) });
            i = j;
            continue;
        }

        // Existing positional parameter $1, $2, ...
        if (ch === '$' && i + 1 < len && isDigit(sql[i + 1])) {
            let j = i + 1;
            while (j < len && isDigit(sql[j])) j++;
            tokens.push({ type: 'param', text: sql.slice(i, j) });
            i = j;
            continue;
        }

        // Identifier or keyword (letters/underscore start)
        if (/[A-Za-z_]/.test(ch)) {
            let j = i + 1;
            while (j < len && isIdentChar(sql[j])) j++;
            tokens.push({ type: 'word', text: sql.slice(i, j) });
            i = j;
            continue;
        }

        // Standalone numeric literal (integer or decimal/scientific notation)
        if (isDigit(ch) || (ch === '.' && i + 1 < len && isDigit(sql[i + 1]))) {
            let j = i;
            let hasDot = false;
            while (j < len) {
                if (isDigit(sql[j])) {
                    j++;
                } else if (sql[j] === '.' && !hasDot) {
                    hasDot = true;
                    j++;
                } else {
                    break;
                }
            }
            if (j < len && (sql[j] === 'e' || sql[j] === 'E')) {
                let expIdx = j + 1;
                if (expIdx < len && (sql[expIdx] === '+' || sql[expIdx] === '-')) expIdx++;
                if (expIdx < len && isDigit(sql[expIdx])) {
                    j = expIdx;
                    while (j < len && isDigit(sql[j])) j++;
                }
            }
            const rawNum = sql.slice(i, j);
            if (parameterize) {
                params.push(Number(rawNum));
                tokens.push({ type: 'param', text: `$${params.length}` });
            } else {
                tokens.push({ type: 'lit', text: rawNum });
            }
            i = j;
            continue;
        }

        // Two-character operators
        const twoChar = sql.slice(i, i + 2);
        if (['<=', '>=', '<>', '!=', '||', '::'].includes(twoChar)) {
            tokens.push({ type: 'op', text: twoChar });
            i += 2;
            continue;
        }

        // Punctuation / single-char operator
        tokens.push({
            type: '()'.includes(ch) || ch === ',' || ch === '.' || ch === ';' ? 'punct' : 'op',
            text: ch
        });
        i++;
    }

    let normalizedSql = '';
    for (let k = 0; k < tokens.length; k++) {
        const cur = tokens[k];
        if (k > 0) {
            const prev = tokens[k - 1];
            const noSpaceBefore = cur.text === ',' || cur.text === ')' || cur.text === ';' ||
                cur.text === '.' || prev.text === '(' || prev.text === '.' ||
                cur.text === '::' || prev.text === '::';
            const fnOpenParen = cur.text === '(' && prev.type === 'word' &&
                !/^(SELECT|FROM|WHERE|AND|OR|IN|ON|VALUES|AS|SET|HAVING|WHEN|NOT|EXISTS|ANY|ALL)$/i.test(prev.text);
            if (!noSpaceBefore && !fnOpenParen) {
                normalizedSql += ' ';
            }
        }
        normalizedSql += cur.text;
    }

    if (parameterize) {
        return { normalizedSql, params };
    }
    return normalizedSql;
}

/**
 * Serializes a single bound AST value deterministically without choking on BigInt, Date,
 * Decimal, Buffer, or circular TableDescriptor references, while recording referenced table keys
 * and positional parameters.
 *
 * @param {*} value
 * @param {Set<string>} tables
 * @param {{ hasParams: boolean }} state
 * @param {WeakSet<object>} visited
 * @returns {string}
 */
function serializeAstValue(value, tables, state, visited) {
    if (value === null) return 'null';
    if (value === undefined) return 'undef';

    const t = typeof value;
    if (t === 'boolean' || t === 'number') return String(value);
    if (t === 'bigint') return `${value.toString()}n`;
    if (t === 'string') return JSON.stringify(value);
    if (t !== 'object') return String(value);

    if (value instanceof Date) {
        return `date:${value.toISOString()}`;
    }
    if (Buffer.isBuffer(value)) {
        return `buf:${value.toString('hex')}`;
    }
    if (typeof value.toFixed === 'function' && value.d !== undefined && value.s !== undefined) {
        return `dec:${value.toString()}`;
    }

    if (visited.has(value)) {
        return '[ref]';
    }
    visited.add(value);

    if (Array.isArray(value)) {
        const parts = value.map(item => serializeAstValue(item, tables, state, visited));
        visited.delete(value);
        return `[${parts.join(',')}]`;
    }

    if (value.type === 'BoundParameter' || value.type === 'PARAMETER' || value.__isBoundParameter) {
        state.hasParams = true;
    }

    if (value.type === 'BoundDerivedTable' && value.cteId) {
        if (state.seenCtes.has(value.cteId)) {
            visited.delete(value);
            const aliasKey = JSON.stringify(value.alias ?? '');
            const colsKey = value.columnAliases ? JSON.stringify(value.columnAliases) : 'null';
            return `{type:"BoundDerivedTable",alias:${aliasKey},cteRef:${JSON.stringify(value.cteId)},columnAliases:${colsKey},materialized:${String(value.materialized ?? null)}}`;
        }
        state.seenCtes.add(value.cteId);
    }

    // Record base relation dependencies so DDL / ANALYZE / TRUNCATE on any referenced table
    // invalidates every dependent plan cleanly.
    if (
        (value.type === 'BoundTable' || value.type === 'BoundUpdate' || value.type === 'BoundDelete') &&
        value.table
    ) {
        const td = value.tableDescriptor;
        const schemaName = (value.schema ?? td?.schema ?? 'public').toLowerCase();
        const tableName = (td?.name ?? value.table).toLowerCase();
        if (!td?.isVirtual && !td?.isDerived && !td?.isTableFunction && schemaName !== '__func__' && schemaName !== '__derived__') {
            tables.add(`${schemaName}.${tableName}`);
        }
    }

    const keys = Object.keys(value).sort();
    const fields = [];
    for (const k of keys) {
        const propVal = value[k];
        if (typeof propVal === 'function' || propVal === undefined) {
            continue;
        }
        if (k === 'tableDescriptor') {
            const schemaName = (propVal?.schema ?? 'public').toLowerCase();
            const tableName = (propVal?.name ?? '').toLowerCase();
            const oid = propVal?.oid ?? '';
            fields.push(`tableDescriptor:@${schemaName}.${tableName}#${oid}`);
            if (
                propVal &&
                !propVal.isVirtual &&
                !propVal.isDerived &&
                !propVal.isTableFunction &&
                schemaName !== '__func__' &&
                schemaName !== '__derived__' &&
                tableName
            ) {
                tables.add(`${schemaName}.${tableName}`);
            }
            continue;
        }
        fields.push(`${k}:${serializeAstValue(propVal, tables, state, visited)}`);
    }

    visited.delete(value);
    return `{${fields.join(',')}}`;
}

/**
 * Generates a deterministic cache key, referenced schema-qualified table dependency set,
 * and parameter presence flag from a bound query or DML AST node.
 *
 * @param {Object} boundNode - Bound AST root (`BoundSelect`, `BoundSetOperation`, `BoundUpdate`, `BoundDelete`)
 * @returns {{ key: string, tables: Set<string>, hasParams: boolean }}
 */
export function analyzeAndKeyBoundNode(boundNode) {
    const tables = new Set();
    const state = { hasParams: false, seenCtes: new Set() };
    const key = serializeAstValue(boundNode, tables, state, new WeakSet());
    return {
        key,
        tables,
        hasParams: state.hasParams
    };
}

function normalizeTableKey(tableKey) {
    if (!tableKey) return '';
    return String(tableKey).trim().toLowerCase();
}

/**
 * LRU physical plan cache with O(k) table-level DDL/ANALYZE/TRUNCATE invalidation
 * and row-count drift detection so stale cardinality estimates trigger automatic re-planning.
 */
export class PlanCache {
    /**
     * @param {Object} [options={}]
     * @param {number} [options.maxSize=DEFAULT_PLAN_CACHE_MAX_SIZE] - Maximum cached entries (`0` disables caching)
     */
    constructor(options = {}) {
        const maxSize = options.maxSize ?? DEFAULT_PLAN_CACHE_MAX_SIZE;
        if (typeof maxSize !== 'number' || !Number.isSafeInteger(maxSize) || maxSize < 0) {
            throw new RangeError(`Invalid PlanCache maxSize "${maxSize}": expected non-negative safe integer`);
        }

        this.maxSize = maxSize;
        /** @type {Map<string, { plan: Object, tables: string[], rowCounts: Map<string, number> }>} */
        this._entries = new Map();
        /** @type {Map<string, Set<string>>} */
        this._tableToKeys = new Map();

        this.hits = 0;
        this.misses = 0;
        this.evictions = 0;
        this.invalidations = 0;
    }

    /**
     * Whether plan caching is active (`maxSize > 0`).
     * @returns {boolean}
     */
    get enabled() {
        return this.maxSize > 0;
    }

    /**
     * Look up a cached physical plan by `key`, verifying row-count drift against `catalog`
     * when provided and promoting hits to MRU order.
     *
     * @param {string} key - Normalized query or bound AST key
     * @param {Object|null} [catalog=null] - Active Catalog instance for freshness checks
     * @returns {Object|null}
     */
    get(key, catalog = null) {
        if (!this.enabled || !this._entries.has(key)) {
            this.misses++;
            return null;
        }

        const entry = this._entries.get(key);
        if (catalog && typeof catalog.getRowCount === 'function' && entry.rowCounts.size > 0) {
            for (const [tableKey, cachedCount] of entry.rowCounts.entries()) {
                const currentCount = catalog.getRowCount(tableKey) ?? 0;
                const emptyTransition = (cachedCount === 0) !== (currentCount === 0);
                const driftLimit = Math.max(10, cachedCount * 0.2);
                if (emptyTransition || Math.abs(currentCount - cachedCount) > driftLimit) {
                    this._deleteEntry(key, false);
                    this.invalidations++;
                    this.misses++;
                    return null;
                }
            }
        }

        // Refresh MRU position
        this._entries.delete(key);
        this._entries.set(key, entry);
        this.hits++;
        return entry.plan;
    }

    /**
     * Store a compiled physical plan in the cache along with its referenced table dependencies.
     *
     * @param {string} key - Normalized cache key
     * @param {Object} plan - Compiled physical plan root
     * @param {Iterable<string>} [tables=[]] - Schema-qualified table names (`schema.table`)
     * @param {Object|null} [catalog=null] - Active Catalog instance used to snapshot row counts
     */
    set(key, plan, tables = [], catalog = null) {
        if (!this.enabled || !plan) {
            return;
        }

        if (this._entries.has(key)) {
            this._deleteEntry(key, false);
        } else if (this._entries.size >= this.maxSize) {
            const lruKey = this._entries.keys().next().value;
            this._deleteEntry(lruKey, false);
            this.evictions++;
        }

        const normalizedTables = Array.from(new Set(
            Array.from(tables || [], normalizeTableKey).filter(Boolean)
        ));
        const rowCounts = new Map();
        if (catalog && typeof catalog.getRowCount === 'function') {
            for (const tableKey of normalizedTables) {
                rowCounts.set(tableKey, catalog.getRowCount(tableKey) ?? 0);
            }
        }

        const entry = { plan, tables: normalizedTables, rowCounts };
        this._entries.set(key, entry);
        for (const tableKey of normalizedTables) {
            let keySet = this._tableToKeys.get(tableKey);
            if (!keySet) {
                keySet = new Set();
                this._tableToKeys.set(tableKey, keySet);
            }
            keySet.add(key);
        }
    }

    /**
     * Invalidate every cached plan referencing `tableKey` (either `schema.table` or bare `table`).
     *
     * @param {string} tableKey - Target table name or schema-qualified identifier
     * @returns {number} Number of invalidated cache entries
     */
    invalidateTable(tableKey) {
        const normalized = normalizeTableKey(tableKey);
        if (!normalized) return 0;

        const targetBuckets = [normalized];
        if (!normalized.includes('.')) {
            targetBuckets.push(`public.${normalized}`);
        } else if (normalized.startsWith('public.')) {
            targetBuckets.push(normalized.slice('public.'.length));
        }

        const keysToRemove = new Set();
        for (const bucketKey of targetBuckets) {
            const bucket = this._tableToKeys.get(bucketKey);
            if (bucket) {
                for (const k of bucket) {
                    keysToRemove.add(k);
                }
            }
        }

        let removed = 0;
        for (const k of keysToRemove) {
            if (this._deleteEntry(k, false)) {
                removed++;
            }
        }
        this.invalidations += removed;
        return removed;
    }

    /**
     * Invalidate and remove every cached entry (e.g. schema-wide DDL changes).
     *
     * @returns {number} Number of cleared cache entries
     */
    invalidateAll() {
        const count = this._entries.size;
        this._entries.clear();
        this._tableToKeys.clear();
        this.invalidations += count;
        return count;
    }

    /**
     * Clear all cached plans (e.g. `DISCARD PLANS`), recording cleared entries as invalidations.
     *
     * @returns {number} Number of cleared cache entries
     */
    clear() {
        return this.invalidateAll();
    }

    /**
     * Return snapshot hit/miss/eviction/invalidation telemetry for this cache instance.
     *
     * @returns {{ size: number, maxSize: number, hits: number, misses: number, evictions: number, invalidations: number, hitRate: number }}
     */
    getStats() {
        const lookups = this.hits + this.misses;
        return {
            size: this._entries.size,
            maxSize: this.maxSize,
            hits: this.hits,
            misses: this.misses,
            evictions: this.evictions,
            invalidations: this.invalidations,
            hitRate: lookups > 0 ? this.hits / lookups : 0
        };
    }

    /**
     * Reset telemetry counters while preserving currently cached plan entries.
     */
    resetStats() {
        this.hits = 0;
        this.misses = 0;
        this.evictions = 0;
        this.invalidations = 0;
    }

    _deleteEntry(key, countInvalidation) {
        const entry = this._entries.get(key);
        if (!entry) return false;
        this._entries.delete(key);
        for (const tableKey of entry.tables) {
            const keySet = this._tableToKeys.get(tableKey);
            if (keySet) {
                keySet.delete(key);
                if (keySet.size === 0) {
                    this._tableToKeys.delete(tableKey);
                }
            }
        }
        if (countInvalidation) {
            this.invalidations++;
        }
        return true;
    }
}
