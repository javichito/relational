
const isAggregate = (node) => {
    if (!node) return false;
    return node.type === 'FUNCTION_CALL' && ['COUNT', 'SUM', 'AVG', 'MIN', 'MAX'].includes(node.functionName);
};

// Start checking from the root. 
// If root is Aggregate, we search children for Aggregates.
// If root is not Aggregate, we search children for Nested structures.
const containsAggregate = (expression) => {
    if (!expression) return false;
    if (isAggregate(expression)) return true;

    if (expression.type === 'BINARY_EXPRESSION') {
        return containsAggregate(expression.left) || containsAggregate(expression.right);
    }
    if (expression.type === 'UNARY_EXPRESSION') {
        return containsAggregate(expression.right);
    }
    if (expression.type === 'FUNCTION_CALL') {
        return expression.arguments.some(arg => containsAggregate(arg));
    }
    return false;
};

// Correct Logic:
// We traverse. If we hit an Aggregate, we verify that NO descendant is an Aggregate.
const validateNoNestedAggregates = (expression) => {
    if (!expression) return;

    if (isAggregate(expression)) {
        // This is an aggregate. Ensure no children contain aggregates.
        if (expression.arguments.some(arg => containsAggregate(arg))) {
            throw new Error(`Aggregate functions cannot be nested`);
        }
        // Arguments are safe, but presumably we don't restart check inside arguments 
        // because containsAggregate already walked them. 
        // Actually, we do need to check if arguments have valid structure (e.g. valid sub-expressions).
        // But for nesting, containsAggregate(arg) is sufficient.
    }

    // Default traversal
    if (expression.type === 'BINARY_EXPRESSION') {
        validateNoNestedAggregates(expression.left);
        validateNoNestedAggregates(expression.right);
    } else if (expression.type === 'UNARY_EXPRESSION') {
        validateNoNestedAggregates(expression.right);
    } else if (expression.type === 'FUNCTION_CALL') {
        expression.arguments.forEach(validateNoNestedAggregates);
    }
};

export default validateNoNestedAggregates;
