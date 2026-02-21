import evaluateExpression from './evaluateExpression.js';
import getExpressionDataType from './getExpressionDataType.js';
import { toOutputValue } from './ValueUtils.js';
import processFromClause from './processFromClause.js';
import { LogicalPlanner } from '../query-processor/planner/LogicalPlanner.js';
import { Optimizer } from '../query-processor/optimizer/Optimizer.js';

/**
 * Executes a physical plan tree produced by the planner pipeline and formats
 * the result into the wire-protocol JSON string.
 *
 * SELECT pipeline: BoundSelect → LogicalPlanner → Optimizer → execute() → format
 */
export class PlanExecutor {
    constructor(catalog, tables, lsm) {
        this.catalog = catalog;
        this.tables = tables;
        this.lsm = lsm;
        this.logicalPlanner = new LogicalPlanner();
        this.optimizer = new Optimizer(catalog);
    }

    async executeSelect(boundNode) {
        const fromClause = boundNode.from;

        // No FROM clause (e.g. SELECT 1, SELECT 1+2)
        if (!fromClause) {
            return this.executeSelectNoFrom(boundNode);
        }

        // Build column metadata via processFromClause (reuses existing column resolution)
        const { columns } = await processFromClause(fromClause, this.tables, this.lsm);
        const selectExpressions = boundNode.selectList;

        // Plan and optimize
        const logicalPlan = this.logicalPlanner.plan(boundNode);
        const physicalPlan = this.optimizer.optimize(logicalPlan);

        // Build execution context shared by all nodes
        const ctx = {
            lsm: this.lsm,
            tables: this.tables,
            columns,
            selectExpressions,
            fromClause: boundNode
        };

        // For JOINs, set up left/right column counts for NULL padding
        if (fromClause.type === 'BoundJoin') {
            this.setupJoinContext(ctx, fromClause);
        }

        // Consume the iterator
        const resultRows = [];
        for await (const row of physicalPlan.execute(ctx)) {
            resultRows.push(row);
        }

        return this.formatResult(resultRows, selectExpressions, columns, fromClause);
    }

    setupJoinContext(ctx, fromClause) {
        // Count columns per side for NULL padding in outer joins
        const countColumns = (node) => {
            if (node.type === 'BoundTable') {
                return node.tableDescriptor?.columns?.length || 0;
            }
            if (node.type === 'BoundJoin') {
                return countColumns(node.left) + countColumns(node.right);
            }
            return 0;
        };
        ctx.leftColumnCount = countColumns(fromClause.left);
        ctx.rightColumnCount = countColumns(fromClause.right);

        // For USING/NATURAL join conditions that need left/right columns
        const getColumns = (node) => {
            if (node.type === 'BoundTable') {
                return node.tableDescriptor?.columns || [];
            }
            return [];
        };
        ctx.leftColumns = getColumns(fromClause.left);
        ctx.rightColumns = getColumns(fromClause.right);
    }

    formatResult(resultRows, selectExpressions, columns, fromClause) {
        const formattedRows = resultRows.map(row => {
            // Projected rows already have their values in _projected
            if (row._projected) {
                return '[' + row._projected.map(value =>
                    (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
                ).join(', ') + ']';
            }
            // Fallback: project here (shouldn't normally happen with proper plan)
            const projectedRow = selectExpressions.map(exp =>
                evaluateExpression(this.tables, exp.boundExpression || exp.expression, row, columns, selectExpressions, { from: fromClause })
            );
            return '[' + projectedRow.map(value =>
                (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
            ).join(', ') + ']';
        }).join(', ');

        const columnNames = selectExpressions.map(exp => {
            if (exp.alias) {
                return typeof exp.alias === 'object' ? exp.alias.value : exp.alias;
            }
            const inner = exp.boundExpression || exp.expression;
            return inner.attribute || inner.name || inner.column || inner.value || 'column';
        });
        const colNamesStr = columnNames.map(name => `"${name}"`).join(', ');

        const columnTypes = selectExpressions.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, columns, fromClause, selectExpressions, this.tables);
            } catch {
                return 'unknown';
            }
        });
        const colTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

        return `{"status":"ok","rows":[${formattedRows}],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;
    }

    executeSelectNoFrom(boundNode) {
        const selectExpressions = boundNode.selectList;
        const values = selectExpressions.map(se =>
            evaluateExpression(this.tables, se.boundExpression || se.expression)
        );

        const columnNames = selectExpressions.map(exp => {
            const alias = exp.alias;
            if (!alias) return 'column';
            return typeof alias === 'object' ? alias.value : alias;
        });
        const colNamesStr = columnNames.map(name => `"${name}"`).join(', ');

        const result = values.map(value =>
            (value === null || value === undefined) ? 'null' : JSON.stringify(toOutputValue(value))
        ).join(', ');

        const columnTypes = selectExpressions.map(se => {
            try {
                return getExpressionDataType(se.boundExpression || se.expression, [], null, selectExpressions, this.tables);
            } catch {
                return 'unknown';
            }
        });
        const colTypesStr = columnTypes.map(t => `"${t}"`).join(', ');

        return `{"status":"ok","rows":[[${result}]],"column_names":[${colNamesStr}],"column_types":[${colTypesStr}]}\0`;
    }
}
