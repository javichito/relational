const findTable = (node, tableName) => {
    if (node.type === 'TABLE_REFERENCE') {
        if ((node.alias && node.alias.toLowerCase() === tableName.toLowerCase()) ||
            (!node.alias && node.tableName.toLowerCase() === tableName.toLowerCase())) {
            return node;
        }
        return null;
    }
    if (node.type === 'JOIN_CLAUSE') {
        const left = findTable(node.left, tableName);
        if (left) return left;
        const right = findTable(node.right, tableName);
        if (right) return right;
    }
    return null;
}

export default findTable;
