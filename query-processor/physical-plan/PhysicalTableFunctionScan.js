import { PhysicalNode } from './PhysicalNode.js';
import evaluateExpression from '../../execution-engine/evaluateExpression.js';
import { isArrayValue } from '../../execution-engine/ValueUtils.js';

/**
 * PhysicalTableFunctionScan - Executes a set-returning table function in FROM
 * (such as `UNNEST(array_expr)`) and yields single-column row arrays.
 */
export class PhysicalTableFunctionScan extends PhysicalNode {
    /**
     * @param {string} functionName - Uppercase table function name (`UNNEST`)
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
        if (this.functionName === 'UNNEST') {
            const val = evaluateExpression(
                ctx.tables,
                this.args[0],
                [],
                [],
                [],
                null,
                false,
                ctx.session,
                ctx.params
            );
            if (val === null || val === undefined) {
                return;
            }
            if (!isArrayValue(val)) {
                throw new Error('UNNEST argument must evaluate to an array');
            }
            for (const elem of val.elements) {
                yield [elem];
            }
        }
    }
}
