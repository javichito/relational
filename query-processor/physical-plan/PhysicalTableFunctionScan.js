import { PhysicalNode } from './PhysicalNode.js';
import { evaluateExpressionAsync } from '../../execution-engine/evaluateExpression.js';
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { checkCancellation } from '../../execution-engine/QueryCancellation.js';
import {
    Decimal,
    isDecimal,
    isArrayValue,
    isDate,
    isTimestamp,
    isTimestampTZ,
    isInterval,
    parseTimestamp,
    parseTimestampTZ,
    parseInterval,
    addIntervalToTemporal,
    compareValues,
    getSessionTimeZone,
    timestampToTimestampTz
} from '../../execution-engine/ValueUtils.js';

/**
 * PhysicalTableFunctionScan - Executes a set-returning table function in FROM
 * (such as `UNNEST(array_expr)` or `GENERATE_SERIES(start, stop [, step])`)
 * and yields single-column row arrays.
 */
export class PhysicalTableFunctionScan extends PhysicalNode {
    /**
     * @param {string} functionName - Uppercase table function name (`UNNEST`, `GENERATE_SERIES`)
     * @param {Array<Object>} args - Bound argument expressions
     * @param {string} alias - Table alias in the enclosing FROM clause
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} tableDescriptor - Synthetic table descriptor
     */
    constructor(functionName, args, alias, tableDescriptor) {
        super('PhysicalTableFunctionScan', []);
        this.functionName = functionName;
        this.args = args;
        this.alias = alias;
        this.tableName = alias;
        this.tableDescriptor = tableDescriptor;
    }

    /** @returns {string} */
    toString() {
        return `FunctionScan (${this.functionName}) [AS ${this.alias}]`;
    }

    /**
     * Execute the table function and yield each generated row.
     * @param {Object} ctx - Physical execution context
     * @returns {AsyncGenerator<Array<*>>}
     */
    async *execute(ctx) {
        const evalArg = (arg) => evaluateExpressionAsync(
            ctx.tables,
            arg,
            [],
            [],
            [],
            null,
            ctx.subqueryExecutor || null,
            false,
            ctx.session,
            ctx.params
        );

        if (this.functionName === 'UNNEST') {
            const val = await evalArg(this.args[0]);
            if (val === null || val === undefined) {
                return;
            }
            if (!isArrayValue(val)) {
                throw new ValidationError('UNNEST argument must evaluate to an array', '42883');
            }
            for (const elem of val.elements) {
                checkCancellation(ctx.session);
                yield [elem];
            }
            return;
        }

        if (this.functionName === 'GENERATE_SERIES') {
            const vals = [];
            for (const arg of this.args) {
                // eslint-disable-next-line no-await-in-loop
                vals.push(await evalArg(arg));
            }
            if (vals.some(v => v === null || v === undefined)) {
                return;
            }

            const outType = (this.tableDescriptor?.columns?.[0]?.dataType || 'INTEGER').toUpperCase();
            if (
                outType === 'TIMESTAMP' ||
                outType === 'TIMESTAMPTZ' ||
                isTimestamp(vals[0]) ||
                isTimestampTZ(vals[0]) ||
                isDate(vals[0])
            ) {
                if (vals.length < 3) {
                    throw new ValidationError('generate_series(timestamp, timestamp, interval) requires a step argument', '42883');
                }
                const tz = getSessionTimeZone(ctx.session);
                const useTz = outType === 'TIMESTAMPTZ' || isTimestampTZ(vals[0]) || isTimestampTZ(vals[1]);
                const coerceTs = (v) => {
                    if (useTz) {
                        if (isTimestampTZ(v)) return v;
                        if (isTimestamp(v)) return timestampToTimestampTz(v, tz);
                        if (isDate(v)) return timestampToTimestampTz(parseTimestamp(`${v.value}T00:00:00`), tz);
                        return parseTimestampTZ(String(v), tz);
                    }
                    if (isTimestamp(v)) return v;
                    if (isDate(v)) return parseTimestamp(`${v.value}T00:00:00`);
                    return parseTimestamp(String(v));
                };
                const startTs = coerceTs(vals[0]);
                const stopTs = coerceTs(vals[1]);
                const stepIv = isInterval(vals[2]) ? vals[2] : parseInterval(String(vals[2]));

                const probeNext = addIntervalToTemporal(startTs, stepIv, 1);
                const dir = compareValues(probeNext, startTs);
                if (dir === 0) {
                    throw new ValidationError('step size cannot equal zero', '22023');
                }

                let cur = startTs;
                while (dir > 0 ? compareValues(cur, stopTs) <= 0 : compareValues(cur, stopTs) >= 0) {
                    checkCancellation(ctx.session);
                    yield [cur];
                    cur = addIntervalToTemporal(cur, stepIv, 1);
                }
                return;
            }

            if (outType === 'NUMERIC' || isDecimal(vals[0]) || isDecimal(vals[1]) || (vals.length === 3 && isDecimal(vals[2]))) {
                const toDec = (v) => (isDecimal(v) ? v : new Decimal(typeof v === 'bigint' ? v.toString() : v));
                const start = toDec(vals[0]);
                const stop = toDec(vals[1]);
                const step = vals.length === 3 ? toDec(vals[2]) : new Decimal(1);
                if (step.isZero()) {
                    throw new ValidationError('step size cannot equal zero', '22023');
                }
                const positive = step.gt(0);
                let cur = start;
                while (positive ? cur.lte(stop) : cur.gte(stop)) {
                    checkCancellation(ctx.session);
                    yield [cur];
                    cur = cur.plus(step);
                }
                return;
            }

            const useBigInt = outType === 'BIGINT' ||
                typeof vals[0] === 'bigint' ||
                typeof vals[1] === 'bigint' ||
                (vals.length === 3 && typeof vals[2] === 'bigint');

            if (useBigInt) {
                const toBig = (v) => (typeof v === 'bigint' ? v : BigInt(Math.trunc(Number(v))));
                const start = toBig(vals[0]);
                const stop = toBig(vals[1]);
                const step = vals.length === 3 ? toBig(vals[2]) : 1n;
                if (step === 0n) {
                    throw new ValidationError('step size cannot equal zero', '22023');
                }
                if (step > 0n) {
                    for (let cur = start; cur <= stop; cur += step) {
                        checkCancellation(ctx.session);
                        yield [cur];
                    }
                } else {
                    for (let cur = start; cur >= stop; cur += step) {
                        checkCancellation(ctx.session);
                        yield [cur];
                    }
                }
                return;
            }

            const start = Math.trunc(Number(vals[0]));
            const stop = Math.trunc(Number(vals[1]));
            const step = vals.length === 3 ? Math.trunc(Number(vals[2])) : 1;
            if (!Number.isFinite(start) || !Number.isFinite(stop) || !Number.isFinite(step)) {
                throw new ValidationError('Invalid numeric argument for generate_series', '22023');
            }
            if (step === 0) {
                throw new ValidationError('step size cannot equal zero', '22023');
            }
            if (step > 0) {
                for (let cur = start; cur <= stop; cur += step) {
                    checkCancellation(ctx.session);
                    yield [cur];
                }
            } else {
                for (let cur = start; cur >= stop; cur += step) {
                    checkCancellation(ctx.session);
                    yield [cur];
                }
            }
        }
    }
}
