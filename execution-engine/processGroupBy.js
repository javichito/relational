import evaluateExpression from './evaluateExpression.js';

const processGroupBy = (rows, groupByClause, tables, tableColumns, selectExpressions, fromClause) => {
    if (!groupByClause) {
        return [{ isGroup: true, rows: rows }];
    }

    if (rows.length === 0) return [];

    const groups = new Map();

    rows.forEach(row => {
        const keyParts = groupByClause.groupByExpressions.map(expr => {
            return evaluateExpression(tables, expr, row, tableColumns, selectExpressions, fromClause);
        });

        // Create a unique key for the group. 
        // We join values with a separator. JSON.stringify handles null/types.
        const key = keyParts.map(v => {
            if (v === null) return 'NULL'; // Distinguish from string "NULL" if needed? 
            // Better: JSON.stringify(v)
            return JSON.stringify(v);
        }).join('|||');

        if (!groups.has(key)) {
            groups.set(key, []);
        }
        groups.get(key).push(row);
    });

    return Array.from(groups.values()).map(groupRows => ({
        isGroup: true,
        rows: groupRows
    }));
};

export default processGroupBy;
