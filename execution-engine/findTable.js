const findTable = (node, tableName) => {
    if (!node) return null;

    if (node.type === 'TABLE_REFERENCE' || node.type === 'BoundTable') {
        const name = node.tableName || node.table;
        const alias = node.alias;
        if ((alias && alias.toLowerCase() === tableName.toLowerCase()) ||
            (!alias && name && name.toLowerCase() === tableName.toLowerCase())) {
            return node;
        }
        return null;
    }
    if (node.type === 'JOIN_CLAUSE' || node.type === 'BoundJoin') {
        const left = findTable(node.left, tableName);
        if (left) return left;
        const right = findTable(node.right, tableName);
        if (right) return right;
    }
    return null;
}

export default findTable;
