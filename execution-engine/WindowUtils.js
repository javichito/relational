import { canonicalizeExprNode, exprContainsAsync } from './AggregateUtils.js';

/**
 * Builds the deterministic lookup key for a bound window function call (`BoundWindowFunction`)
 * so `PhysicalWindowAgg` and `evaluateExpression` match precomputed results in O(1).
 *
 * @param {Object} expr - `BoundWindowFunction` or `WINDOW_FUNCTION_EXPRESSION` AST node
 * @returns {string} Canonical window expression key
 */
export function buildWindowExprKey(expr) {
    return canonicalizeExprNode(expr);
}

/**
 * Walks one or more expression roots (SELECT items, DISTINCT ON expressions, ORDER BY items)
 * and extracts every deduplicated window function descriptor in the current query scope.
 * Stops before descending into nested subquery ASTs, which own independent window scopes.
 *
 * @param {Array<Object|null|undefined>} roots - Expression or wrapper nodes to scan
 * @returns {Array<Object>} Deduplicated window function descriptors
 */
export function collectWindowExpressions(roots) {
    const seen = new Map();

    const walk = (node) => {
        if (!node || typeof node !== 'object') {
            return;
        }
        if (Array.isArray(node)) {
            for (const item of node) {
                walk(item);
            }
            return;
        }
        if (node.boundExpression) {
            walk(node.boundExpression);
            return;
        }
        if (
            node.type === 'BoundSubqueryExists' ||
            node.type === 'BoundScalarSubquery' ||
            node.type === 'BoundSubqueryIn' ||
            node.type === 'BoundSubqueryAny' ||
            node.type === 'BoundSubqueryAll' ||
            node.type === 'SUBQUERY' ||
            node.type === 'EXISTS_EXPRESSION' ||
            node.type === 'SELECT_STATEMENT' ||
            node.type === 'BoundSelect'
        ) {
            return;
        }

        if (node.type === 'BoundWindowFunction' || node.type === 'WINDOW_FUNCTION_EXPRESSION') {
            const functionName = (node.name || node.functionName || '').toUpperCase();
            const args = node.args || node.arguments || [];
            const arg0 = args[0] ?? null;
            const isStar = Boolean(arg0 && (arg0.type === 'ASTERISK' || arg0.type === 'BoundStar'));
            const partitionBy = node.partitionBy || node.over?.partitionBy || [];
            const orderBy = node.orderBy || node.over?.orderBy || [];
            const frame = node.frame || node.over?.frame || {
                mode: 'RANGE',
                start: { type: 'UNBOUNDED_PRECEDING' },
                end: orderBy.length > 0 ? { type: 'CURRENT_ROW' } : { type: 'UNBOUNDED_FOLLOWING' },
                isDefault: true
            };
            const filter = node.filter || null;
            const key = buildWindowExprKey(node);
            if (!seen.has(key)) {
                const hasAsync = args.some(exprContainsAsync) ||
                    exprContainsAsync(filter) ||
                    partitionBy.some(exprContainsAsync) ||
                    orderBy.some(o => exprContainsAsync(o.expression)) ||
                    exprContainsAsync(frame?.start?.offset) ||
                    exprContainsAsync(frame?.end?.offset);

                seen.set(key, {
                    key,
                    expr: node,
                    functionName,
                    args,
                    isStar,
                    filter,
                    partitionBy,
                    orderBy,
                    frame,
                    hasAsync
                });
            }
            return;
        }

        for (const v of Object.values(node)) {
            if (v && typeof v === 'object') {
                walk(v);
            }
        }
    };

    walk(roots);
    return Array.from(seen.values());
}

/**
 * Normalizes an `orderBy` item into a canonical signature string for prefix compatibility checks.
 * @param {Object} item
 * @returns {string}
 */
function canonicalOrderItem(item) {
    const dir = (item.direction || item.order || 'ASC').toUpperCase();
    const nulls = (item.nullsOrder || (dir === 'DESC' ? 'FIRST' : 'LAST')).toUpperCase();
    return `${canonicalizeExprNode(item.expression)}:${dir}:${nulls}`;
}

/**
 * Checks whether `shorter` is an exact prefix of `longer` (each element matching on expression,
 * direction, and nullsOrder).
 * @param {Array<Object>} shorter
 * @param {Array<Object>} longer
 * @returns {boolean}
 */
function isOrderPrefix(shorter, longer) {
    if (shorter.length > longer.length) return false;
    for (let i = 0; i < shorter.length; i++) {
        if (canonicalOrderItem(shorter[i]) !== canonicalOrderItem(longer[i])) {
            return false;
        }
    }
    return true;
}

/**
 * Groups deduplicated window specifications into ordered execution stages that share
 * compatible `(partitionBy, orderBy)` prefixes to eliminate redundant re-sorts.
 * When `outerOrderBy` is supplied, any stage whose sort order matches or prefixes
 * the outer `ORDER BY` is scheduled last so the optimizer can eliminate the final sort.
 *
 * @param {Array<Object>} windowSpecs - Window specs from `collectWindowExpressions`
 * @param {Array<Object>|null} [outerOrderBy=null] - Query-level ORDER BY expressions
 * @returns {Array<{ partitionBy: Array<Object>, maxOrderBy: Array<Object>, sortExpressions: Array<Object>, windowSpecs: Array<Object> }>}
 */
export function groupWindowStages(windowSpecs, outerOrderBy = null) {
    if (!Array.isArray(windowSpecs) || windowSpecs.length === 0) {
        return [];
    }

    const stages = [];

    for (const spec of windowSpecs) {
        const partCanonical = spec.partitionBy.map(canonicalizeExprNode);
        const partKey = `[${[...partCanonical].sort().join(',')}]`;

        let matchedStage = null;
        for (const stage of stages) {
            if (stage.partKey !== partKey) continue;
            if (isOrderPrefix(spec.orderBy, stage.maxOrderBy)) {
                matchedStage = stage;
                break;
            }
            if (isOrderPrefix(stage.maxOrderBy, spec.orderBy)) {
                stage.maxOrderBy = spec.orderBy;
                matchedStage = stage;
                break;
            }
        }

        if (matchedStage) {
            matchedStage.windowSpecs.push(spec);
        } else {
            stages.push({
                partKey,
                partitionBy: spec.partitionBy,
                maxOrderBy: spec.orderBy,
                windowSpecs: [spec]
            });
        }
    }

    const builtStages = stages.map(st => {
        const partSort = st.partitionBy.map(expr => ({
            expression: expr,
            direction: 'ASC',
            nullsOrder: 'LAST',
            isResolvedExpression: true
        }));
        const orderSort = st.maxOrderBy.map(o => ({
            expression: o.expression,
            direction: (o.direction || o.order || 'ASC').toUpperCase(),
            nullsOrder: (o.nullsOrder || ((o.direction || o.order || 'ASC').toUpperCase() === 'DESC' ? 'FIRST' : 'LAST')).toUpperCase(),
            isResolvedExpression: true
        }));
        return {
            partitionBy: st.partitionBy,
            maxOrderBy: st.maxOrderBy,
            sortExpressions: [...partSort, ...orderSort],
            windowSpecs: st.windowSpecs
        };
    });

    // Order unsorted stages first (no sort cost), then longer sorts before shorter sorts so
    // prefix-compatible subsequent stages can reuse the stream order, and place any stage
    // whose sort covers the outer ORDER BY last so the outer sort can be eliminated.
    const outerList = Array.isArray(outerOrderBy) ? outerOrderBy : [];
    const coversOuter = (st) => {
        if (outerList.length === 0 || st.sortExpressions.length === 0) return false;
        return isOrderPrefix(outerList, st.sortExpressions);
    };

    builtStages.sort((a, b) => {
        const aOuter = coversOuter(a) ? 1 : 0;
        const bOuter = coversOuter(b) ? 1 : 0;
        if (aOuter !== bOuter) return aOuter - bOuter;
        if (a.sortExpressions.length === 0 && b.sortExpressions.length > 0) return -1;
        if (b.sortExpressions.length === 0 && a.sortExpressions.length > 0) return 1;
        return b.sortExpressions.length - a.sortExpressions.length;
    });

    return builtStages;
}
