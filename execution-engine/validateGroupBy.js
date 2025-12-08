const resolveIdentifier = (expression, columns) => {
    if (expression.type === 'IDENTIFIER') {
        const matchingColumns = columns.filter(col => col.name.toLowerCase() === expression.value.toLowerCase());
        if (matchingColumns.length === 1) {
            return {
                type: 'SCOPED_IDENTIFIER',
                table: matchingColumns[0].tableAlias || matchingColumns[0].tableName,
                attribute: matchingColumns[0].name
            };
        }
        // If ambiguous (length > 1) or not found (0), we leave it as IDENTIFIER 
        // because validation should probably fail or it's handled elsewhere. 
        // But for exact matching purposes, if we can't resolve, we can't normalize.
        // Ambiguity error is raised during evaluation anyway.
    }
    return expression;
};

const areExpressionsEqual = (exp1, exp2, columns) => {
    if (exp1 === exp2) return true;
    if (!exp1 || !exp2) return false;

    // Resolve both before comparing if they are identifiers
    const rExp1 = resolveIdentifier(exp1, columns);
    const rExp2 = resolveIdentifier(exp2, columns);

    if (typeof rExp1 !== 'object' || typeof rExp2 !== 'object') return rExp1 === rExp2;

    if (rExp1.type !== rExp2.type) return false;

    if (rExp1.type === 'LITERAL') {
        return rExp1.value === rExp2.value && rExp1.dataType === rExp2.dataType;
    }
    if (rExp1.type === 'IDENTIFIER') {
        return rExp1.value.toLowerCase() === rExp2.value.toLowerCase();
    }
    if (rExp1.type === 'SCOPED_IDENTIFIER') {
        // handle table alias resolution? "tableName" in definition vs "alias" in query.
        // columns info has tableName and tableAlias.
        // resolveIdentifier returns the canonical name/alias from the column definition.
        // If the user uses the Table Name but an Alias exists?
        // e.g. FROM t1 AS t. SELECT t1.a? -> Error in SQL usually.
        // If Alias exists, you MUST use alias.
        // So resolveIdentifier logic using matchingColumns[0].tableAlias || tableName is correct for canonicalization.
        return rExp1.table.toLowerCase() === rExp2.table.toLowerCase() && rExp1.attribute.toLowerCase() === rExp2.attribute.toLowerCase();
    }
    if (rExp1.type === 'BINARY_EXPRESSION') {
        return rExp1.operator === rExp2.operator && areExpressionsEqual(rExp1.left, rExp2.left, columns) && areExpressionsEqual(rExp1.right, rExp2.right, columns);
    }
    if (rExp1.type === 'UNARY_EXPRESSION') {
        return rExp1.operator === rExp2.operator && areExpressionsEqual(rExp1.right, rExp2.right, columns);
    }
    if (rExp1.type === 'FUNCTION_CALL') {
        if (rExp1.functionName !== rExp2.functionName) return false;
        if (rExp1.arguments.length !== rExp2.arguments.length) return false;
        return rExp1.arguments.every((arg, index) => areExpressionsEqual(arg, rExp2.arguments[index], columns));
    }
    return false;
};

const isAggregate = (node) => {
    if (!node) return false;
    return node.type === 'FUNCTION_CALL' && ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(node.functionName);
};

// Returns true if the expression is valid under the given group by expressions
const isValidGroupByReference = (expression, groupByExpressions, columns) => {
    // 1. Check if it matches any group by expression exactly (resolved)
    if (groupByExpressions.some(gbExp => areExpressionsEqual(expression, gbExp, columns))) {
        return true;
    }

    // 2. If it's an aggregate, it's valid (and we don't check children)
    if (isAggregate(expression)) {
        return true;
    }

    // 3. If it's a literal, it's valid
    if (expression.type === 'LITERAL') {
        return true;
    }

    // 4. Recursive checks for compound expressions
    if (expression.type === 'BINARY_EXPRESSION') {
        return isValidGroupByReference(expression.left, groupByExpressions, columns) && isValidGroupByReference(expression.right, groupByExpressions, columns);
    }
    if (expression.type === 'UNARY_EXPRESSION') {
        return isValidGroupByReference(expression.right, groupByExpressions, columns);
    }
    if (expression.type === 'FUNCTION_CALL') {
        // If it's not an aggregate (checked above), all arguments must be valid
        return expression.arguments.every(arg => isValidGroupByReference(arg, groupByExpressions, columns));
    }

    // 5. If it's an Identifier (scoped or not) and didn't match step 1, it's invalid
    if (expression.type === 'IDENTIFIER' || expression.type === 'SCOPED_IDENTIFIER') {
        return false;
    }

    return true;
};

export default isValidGroupByReference;
