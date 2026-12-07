
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import parseSql from '../../parser/index.js';
import { TableDescriptor, ColumnDescriptor } from '../../catalog/index.js';
import { BindingContext } from './BindingContext.js';
import { ExpressionBinder, areBoundExpressionsEquivalentForTable, doesConditionImplyIndexPredicate } from './ExpressionBinder.js';
import * as TypeSystem from './TypeSystem.js';
import {
    hasSchemaPrivilege,
    assertRelationPrivilege
} from '../../execution-engine/AccessControl.js';

/**
 * The Binder performs semantic analysis on the AST.
 * It resolves table and column names, validates types, and produces a bound logical plan.
 */
export class Binder {
    /**
     * Create a new Binder.
     * @param {import('../../catalog/Catalog.js').Catalog} catalog - The database catalog.
     * @param {string[]} [searchPath=['public']] - Schema search path for unqualified table resolution.
     * @param {(string|null|undefined)[]} [paramTypes=[]] - Optional 0-indexed client-specified SQL type names for $1..$N.
     * @param {Map<string, Object>|null} [viewOverlay=null] - Optional uncommitted view DDL overlay for the active transaction.
     * @param {{ databaseManager: Object, activeRole: string }|null} [authContext=null] - Optional authorization context for RBAC enforcement.
     */
    constructor(catalog, searchPath = ['public'], paramTypes = [], viewOverlay = null, authContext = null) {
        this.catalog = catalog;
        this.searchPath = Array.isArray(searchPath) ? searchPath : ['public'];
        this.viewOverlay = viewOverlay instanceof Map ? viewOverlay : null;
        this.authContext = authContext || null;
        this.inferredParamTypes = new Map();
        this.paramNodes = new Map();
        this.maxParamIndex = Array.isArray(paramTypes) ? paramTypes.length : 0;
        if (Array.isArray(paramTypes)) {
            for (let i = 0; i < paramTypes.length; i++) {
                const t = paramTypes[i];
                if (t && t !== 'UNKNOWN' && t !== 'NULL' && t !== 'ANY') {
                    this.inferredParamTypes.set(i + 1, t.toUpperCase());
                }
            }
        }
        this.expressionBinder = new ExpressionBinder(this);
        this._viewExpansionStack = new Set();
        this._cteScopes = [];
        this._cteIdCounter = 0;
    }

    /**
     * Looks up an unqualified CTE name across active lexical WITH scopes (innermost first).
     * @param {string} name - Unqualified relation name
     * @returns {Object|null} Bound CTE entry or null when not shadowed by a CTE
     */
    _resolveCte(name) {
        const normalized = name.toLowerCase();
        for (let i = this._cteScopes.length - 1; i >= 0; i--) {
            const entry = this._cteScopes[i].get(normalized);
            if (entry) {
                return entry;
            }
        }
        return null;
    }

    /**
     * Binds any WITH CTE scopes attached to `node` sequentially so earlier CTEs are visible
     * to later CTEs while preventing self-reference and forward references in non-recursive CTEs.
     * Executes `fn` with those scopes active and restores the lexical scope stack on exit.
     * @param {Object} node - Statement AST node that may carry `ctes` or `cteScopes`
     * @param {BindingContext|null} parentContext - Enclosing subquery scope, or null for top-level queries
     * @param {Function} fn - Callback that binds the main statement body
     * @returns {*} Result of `fn()`
     */
    _withCteScopes(node, parentContext, fn) {
        const rawScopes = node?.cteScopes
            ? node.cteScopes
            : (node?.ctes ? [node.ctes] : null);
        if (!rawScopes || rawScopes.length === 0) {
            return fn();
        }

        let pushedCount = 0;
        try {
            for (const cteList of rawScopes) {
                const scopeMap = new Map();
                this._cteScopes.push(scopeMap);
                pushedCount++;

                for (const cte of cteList) {
                    const normalizedName = String(cte.name).toLowerCase();
                    if (scopeMap.has(normalizedName)) {
                        throw new ValidationError(`WITH query name "${cte.name}" specified more than once`, '42P07');
                    }
                    if (Array.isArray(cte.columnAliases)) {
                        const seenCols = new Set();
                        for (const col of cte.columnAliases) {
                            const normalizedCol = String(col).toLowerCase();
                            if (seenCols.has(normalizedCol)) {
                                throw new ValidationError(`column name "${col}" specified more than once`, '42701');
                            }
                            seenCols.add(normalizedCol);
                        }
                    }

                    // Bind the CTE body before registering it in scopeMap so non-recursive self-references
                    // and forward references cannot resolve to unpublished CTEs in the same WITH clause.
                    const boundQuery = parentContext
                        ? this.bindSubquerySelect(cte.query, parentContext)
                        : this.bind(cte.query);
                    const colDescriptors = this.deriveQueryOutputColumns(boundQuery, cte.columnAliases || null);
                    const cteId = `cte_${++this._cteIdCounter}`;

                    scopeMap.set(normalizedName, {
                        cteId,
                        name: normalizedName,
                        columnAliases: cte.columnAliases || null,
                        materialized: cte.materialized ?? null,
                        boundQuery,
                        colDescriptors
                    });
                }
            }

            return fn();
        } finally {
            while (pushedCount > 0) {
                this._cteScopes.pop();
                pushedCount--;
            }
        }
    }

    /**
     * Resolves a view in `schemaName`, consulting transaction-local `viewOverlay`
     * (staged uncommitted CREATE/DROP VIEW operations) before the committed catalog.
     * @param {string} schemaName - Schema name
     * @param {string} relationName - View name
     * @returns {import('../../catalog/ViewDescriptor.js').ViewDescriptor|null}
     */
    _resolveViewInSchema(schemaName, relationName) {
        if (this.viewOverlay) {
            const key = `${schemaName}.${relationName}`;
            if (this.viewOverlay.has(key)) {
                const entry = this.viewOverlay.get(key);
                return entry.op === 'create' ? entry.view : null;
            }
        }
        return typeof this.catalog.resolveView === 'function'
            ? this.catalog.resolveView(schemaName, relationName)
            : null;
    }

    /**
     * Registers a BoundParameter AST node for `$index` and returns its currently known SQL type.
     * Tracking every node lets later clauses (e.g. WHERE) back-patch earlier references (e.g. SELECT $1).
     * @param {number} index - 1-based parameter index
     * @param {Object} node - BoundParameter node
     * @returns {string} Resolved SQL type name or 'UNKNOWN'
     */
    registerParameter(index, node) {
        if (index > this.maxParamIndex) {
            this.maxParamIndex = index;
        }
        if (!this.paramNodes.has(index)) {
            this.paramNodes.set(index, []);
        }
        this.paramNodes.get(index).push(node);
        const existing = this.inferredParamTypes.get(index);
        if (existing) {
            node.dataType = existing;
            return existing;
        }
        return 'UNKNOWN';
    }

    /**
     * Propagates an inferred SQL type to parameter `$index` and all BoundParameter nodes
     * referencing it, without overriding an already-resolved concrete type (such as a client OID).
     * @param {number} index - 1-based parameter index
     * @param {string|null|undefined} dataType - Inferred SQL type name
     */
    inferParameterType(index, dataType) {
        if (!dataType || dataType === 'UNKNOWN' || dataType === 'NULL' || dataType === 'ANY') {
            return;
        }
        if (index > this.maxParamIndex) {
            this.maxParamIndex = index;
        }
        if (this.inferredParamTypes.has(index)) {
            return;
        }
        const enumRec = !TypeSystem.isBuiltinType(dataType)
            ? this.catalog?.resolveEnumType?.(dataType, this.searchPath)
            : null;
        const normalized = enumRec
            ? (TypeSystem.isArrayType(dataType) ? `${enumRec.typeName}[]` : enumRec.typeName)
            : dataType.toUpperCase();
        this.inferredParamTypes.set(index, normalized);
        const nodes = this.paramNodes.get(index);
        if (nodes) {
            for (const n of nodes) {
                n.dataType = normalized;
                if (enumRec) {
                    n.enumLabels = [...enumRec.labels];
                    n.enumOid = enumRec.oid ?? null;
                }
            }
        }
    }

    /**
     * Returns the 0-indexed array of inferred SQL type names for `$1..$maxParamIndex`,
     * using `null` for parameters whose type could not be inferred from query context.
     * @returns {(string|null)[]}
     */
    getInferredParamTypes() {
        const result = new Array(this.maxParamIndex).fill(null);
        for (let i = 1; i <= this.maxParamIndex; i++) {
            result[i - 1] = this.inferredParamTypes.get(i) ?? null;
        }
        return result;
    }

    /**
     * Verifies `USAGE` privilege on `schemaName` when `authContext` is enabled.
     * Throws SQLSTATE `42501` if the schema exists and the active role lacks `USAGE`.
     * @param {string} schemaName - Explicit schema name
     * @private
     */
    _assertExplicitSchemaUsage(schemaName) {
        if (!this.authContext) {
            return;
        }
        const schema = this.catalog.getSchema(schemaName);
        if (schema && !hasSchemaPrivilege(this.authContext.databaseManager, schema, this.authContext.activeRole, 'USAGE')) {
            throw new ValidationError(`permission denied for schema ${schemaName}`, '42501');
        }
    }

    /**
     * Returns true if a bound expression references any column or star expression
     * (used to distinguish blind DML writes from reads requiring `SELECT` privilege).
     * @param {Object|null|undefined} node - Bound expression node
     * @returns {boolean}
     * @private
     */
    _boundExprReferencesColumn(node) {
        if (!node || typeof node !== 'object') {
            return false;
        }
        if (
            node.type === 'BoundColumn' ||
            node.type === 'BoundColumnRef' ||
            node.type === 'BoundStar'
        ) {
            return true;
        }
        for (const key of Object.keys(node)) {
            if (key === 'type' || key === 'dataType' || key === 'subquery') continue;
            const child = node[key];
            if (Array.isArray(child)) {
                if (child.some(item => this._boundExprReferencesColumn(item))) {
                    return true;
                }
            } else if (child && typeof child === 'object' && this._boundExprReferencesColumn(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolve a table by explicit schema name or by iterating the search path.
     * @param {string|null} schemaName - Explicit schema name, or null for search path resolution.
     * @param {string} tableName - Table name to resolve.
     * @returns {{ schema: string, table: import('../../catalog/TableDescriptor.js').TableDescriptor }}
     */
    resolveTable(schemaName, tableName) {
        if (schemaName) {
            this._assertExplicitSchemaUsage(schemaName);
            const table = this.catalog.resolveTable(schemaName, tableName);
            if (!table) {
                if (this._resolveViewInSchema(schemaName, tableName)) {
                    throw new ValidationError(`cannot modify view "${schemaName}.${tableName}"`, '55000');
                }
                throw new ValidationError(`Table ${schemaName}.${tableName} doesn't exist`, '42P01');
            }
            return { schema: schemaName, table };
        }

        const effectiveSearchPath = this.searchPath.includes('pg_catalog')
            ? this.searchPath
            : [...this.searchPath, 'pg_catalog'];

        if (this.authContext) {
            let firstDeniedSchema = null;
            for (const s of effectiveSearchPath) {
                const schemaObj = this.catalog.getSchema(s);
                if (!schemaObj) continue;
                const tbl = this.catalog.resolveTable(s, tableName);
                const vw = !tbl ? this._resolveViewInSchema(s, tableName) : null;
                if (!tbl && !vw) continue;
                if (!hasSchemaPrivilege(this.authContext.databaseManager, schemaObj, this.authContext.activeRole, 'USAGE')) {
                    if (!firstDeniedSchema) {
                        firstDeniedSchema = s;
                    }
                    continue;
                }
                if (vw) {
                    throw new ValidationError(`cannot modify view "${tableName}"`, '55000');
                }
                return { schema: s, table: tbl };
            }
            if (firstDeniedSchema) {
                throw new ValidationError(`permission denied for schema ${firstDeniedSchema}`, '42501');
            }
            throw new ValidationError(`Table ${tableName} doesn't exist`, '42P01');
        }

        const resolved = this.catalog.resolveTableBySearchPath(tableName, effectiveSearchPath);
        if (!resolved) {
            if (effectiveSearchPath.some(s => this._resolveViewInSchema(s, tableName))) {
                throw new ValidationError(`cannot modify view "${tableName}"`, '55000');
            }
            throw new ValidationError(`Table ${tableName} doesn't exist`, '42P01');
        }
        return resolved;
    }

    /**
     * Resolve a table or view by explicit schema name or by iterating the search path.
     * @param {string|null} schemaName - Explicit schema name, or null for search path resolution.
     * @param {string} relationName - Table or view name to resolve.
     * @returns {{ kind: 'table'|'view', schema: string, table?: import('../../catalog/TableDescriptor.js').TableDescriptor, view?: import('../../catalog/ViewDescriptor.js').ViewDescriptor }}
     */
    resolveRelation(schemaName, relationName) {
        if (schemaName) {
            this._assertExplicitSchemaUsage(schemaName);
            const table = this.catalog.resolveTable(schemaName, relationName);
            if (table) return { kind: 'table', schema: schemaName, table };
            const view = this._resolveViewInSchema(schemaName, relationName);
            if (view) return { kind: 'view', schema: schemaName, view };
            throw new ValidationError(`Table ${schemaName}.${relationName} doesn't exist`, '42P01');
        }

        const effectiveSearchPath = this.searchPath.includes('pg_catalog')
            ? this.searchPath
            : [...this.searchPath, 'pg_catalog'];
        let firstDeniedSchema = null;
        for (const s of effectiveSearchPath) {
            const table = this.catalog.resolveTable(s, relationName);
            const view = !table ? this._resolveViewInSchema(s, relationName) : null;
            if (!table && !view) continue;
            if (this.authContext) {
                const schemaObj = this.catalog.getSchema(s);
                if (schemaObj && !hasSchemaPrivilege(this.authContext.databaseManager, schemaObj, this.authContext.activeRole, 'USAGE')) {
                    if (!firstDeniedSchema) {
                        firstDeniedSchema = s;
                    }
                    continue;
                }
            }
            if (table) return { kind: 'table', schema: s, table };
            if (view) return { kind: 'view', schema: s, view };
        }
        if (firstDeniedSchema) {
            throw new ValidationError(`permission denied for schema ${firstDeniedSchema}`, '42501');
        }
        throw new ValidationError(`Table ${relationName} doesn't exist`, '42P01');
    }

    /**
     * Binds a GROUP BY expression, resolving bare FROM column references first
     * and falling back to SELECT output aliases only when the column does not exist (`42703`).
     * @param {Object} expr - GROUP BY item AST node
     * @param {BindingContext} context - FROM binding scope
     * @param {Map<string, Object>} selectAliases - Output alias to bound expression map
     * @returns {Object} Bound expression
     */
    _bindGroupByExpression(expr, context, selectAliases) {
        if (expr && expr.type === 'IDENTIFIER') {
            try {
                const bound = this.expressionBinder.bindExpression(expr, context);
                if (this.expressionBinder.hasWindowFunctions(bound)) {
                    throw new ValidationError('Window functions are not allowed in GROUP BY', '42803');
                }
                return bound;
            } catch (err) {
                if (err.sqlState === '42703' && selectAliases && selectAliases.has(expr.value.toLowerCase())) {
                    const aliased = selectAliases.get(expr.value.toLowerCase());
                    if (this.expressionBinder.hasAggregates(aliased)) {
                        throw new ValidationError('Aggregate functions are not allowed in GROUP BY', '42803');
                    }
                    if (this.expressionBinder.hasWindowFunctions(aliased)) {
                        throw new ValidationError('Window functions are not allowed in GROUP BY', '42803');
                    }
                    return aliased;
                }
                throw err;
            }
        }
        const bound = this.expressionBinder.bindExpression(expr, context);
        if (this.expressionBinder.hasWindowFunctions(bound)) {
            throw new ValidationError('Window functions are not allowed in GROUP BY', '42803');
        }
        return bound;
    }

    /**
     * Binds SELECT-level `WINDOW w AS (...)` definitions sequentially so later windows
     * can reference earlier ones, rejecting duplicate window names.
     * @param {Array<Object>|null|undefined} windowsAst - Parsed WINDOW_DEFINITION nodes
     * @param {BindingContext} context - FROM binding scope
     * @returns {Map<string, Object>|null}
     */
    _bindWindowDefinitions(windowsAst, context) {
        if (!windowsAst || windowsAst.length === 0) {
            return null;
        }
        const windowDefs = new Map();
        for (const win of windowsAst) {
            const nameKey = String(win.name).toLowerCase();
            if (windowDefs.has(nameKey)) {
                throw new ValidationError(`window "${win.name}" is already defined`, '42P20');
            }
            const boundSpec = this.expressionBinder.bindWindowSpec(win, context, windowDefs);
            windowDefs.set(nameKey, boundSpec);
        }
        return windowDefs;
    }

    /**
     * Derives output column descriptors for a bound SELECT or SET_OPERATION,
     * applying optional positional column aliases.
     * @param {Object} boundQuery - BoundSelect or BoundSetOperation node
     * @param {string[]|null} [columnAliases=null] - Optional column alias list
     * @returns {ColumnDescriptor[]}
     */
    deriveQueryOutputColumns(boundQuery, columnAliases = null) {
        let items = [];
        if (boundQuery.type === 'BoundSelect') {
            items = boundQuery.selectList || [];
        } else if (boundQuery.type === 'BoundSetOperation') {
            items = this._getSetOperationColumns(boundQuery);
        }

        if (columnAliases && columnAliases.length > items.length) {
            throw new ValidationError(
                `Too many column names specified (${columnAliases.length}) for query with ${items.length} columns`,
                '42601'
            );
        }

        return items.map((item, idx) => {
            let name;
            if (columnAliases && idx < columnAliases.length) {
                name = columnAliases[idx];
            } else if (item.alias) {
                name = typeof item.alias === 'object' ? item.alias.value : item.alias;
            } else {
                const expr = item.boundExpression || item.expression;
                if (expr?.type === 'BoundColumn') {
                    name = expr.column;
                } else if (expr?.type === 'BoundFunction' || expr?.type === 'BoundWindowFunction') {
                    name = (expr.name || `col_${idx}`).toLowerCase();
                } else {
                    name = `?column?`;
                }
            }
            const rawType = item.boundExpression?.dataType || item.dataType || 'TEXT';
            const dataType = (rawType === 'UNKNOWN' || rawType === 'NULL' || rawType === 'ANY') ? 'TEXT' : rawType;
            const maxLength = item.boundExpression?.maxLength ?? item.maxLength ?? null;
            const precision = item.boundExpression?.precision ?? item.precision ?? null;
            const scale = item.boundExpression?.scale ?? item.scale ?? null;
            return new ColumnDescriptor({
                name,
                dataType,
                ...(maxLength != null ? { maxLength } : {}),
                ...(precision != null ? { precision } : {}),
                ...(scale != null ? { scale } : {})
            });
        });
    }

    /**
     * Binds a derived table (`FROM (SELECT ...) [AS] alias [(cols)]`) or expanded view
     * into a BoundDerivedTable node and registers its synthetic TableDescriptor in `context`.
     * @param {Object} subqueryAst - Raw SELECT_STATEMENT or SET_OPERATION AST
     * @param {string} alias - Table alias for the derived relation
     * @param {string[]|null} columnAliases - Optional positional column aliases
     * @param {BindingContext} context - Enclosing query binding context
     * @returns {Object} BoundDerivedTable node
     */
    bindDerivedTable(subqueryAst, alias, columnAliases, context) {
        const boundSubquery = this.bind(subqueryAst);
        const colDescriptors = this.deriveQueryOutputColumns(boundSubquery, columnAliases);
        const derivedTableDesc = new TableDescriptor(alias, colDescriptors, null, '__derived__', null, true);
        derivedTableDesc.isDerived = true;
        context.registerTable(alias, derivedTableDesc, '__derived__');
        return {
            type: 'BoundDerivedTable',
            subquery: boundSubquery,
            alias,
            columnAliases: columnAliases || null,
            tableDescriptor: derivedTableDesc
        };
    }

    bind(ast) {
        if (!ast) return null;

        return this._withCteScopes(ast, null, () => this._bindStatement(ast));
    }

    /**
     * Dispatches binding for a single statement AST node after any attached WITH CTE scopes are active.
     * @param {Object} ast - Statement AST node
     * @returns {Object|null} Bound statement node
     */
    _bindStatement(ast) {
        switch (ast.type) {
            case 'SELECT':
            case 'SELECT_STATEMENT':
                return this.bindSelect(ast);
            case 'INSERT':
            case 'INSERT_STATEMENT':
            case 'INSERT_INTO_EXPRESSION':
                return this.bindInsert(ast);
            case 'UPDATE':
            case 'UPDATE_STATEMENT':
                return this.bindUpdate(ast);
            case 'DELETE':
            case 'DELETE_STATEMENT':
                return this.bindDelete(ast);
            case 'EXPLAIN_STATEMENT':
                return {
                    type: 'EXPLAIN_STATEMENT',
                    analyze: ast.analyze,
                    statement: this.bind(ast.statement)
                };
            case 'SET_OPERATION':
                return this.bindSetOperation(ast);
            case 'CREATE_SCHEMA_STATEMENT':
            case 'DROP_SCHEMA_STATEMENT':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot modify system schema ${ast.schemaName}`, '42501');
                }
                return ast;
            case 'CREATE_TABLE_EXPRESSION':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot create table in system schema ${ast.schemaName}`, '42501');
                }
                return ast;
            case 'CREATE_VIEW_STATEMENT':
            case 'DROP_VIEW_STATEMENT':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot modify system schema ${ast.schemaName}`, '42501');
                }
                return ast;
            case 'DROP_INDEX_STATEMENT':
                if (ast.schemaName === 'pg_catalog' || ast.schemaName === 'information_schema') {
                    throw new ValidationError(`Cannot drop index in system schema ${ast.schemaName}`, '42501');
                }
                return ast;
            case 'DROP_TABLE_EXPRESSION':
            case 'ALTER_TABLE_STATEMENT':
            case 'CREATE_INDEX_STATEMENT':
            case 'ANALYZE_STATEMENT': {
                if (ast.type === 'ANALYZE_STATEMENT' && !ast.tableName) {
                    return ast;
                }
                if (ast.type === 'CREATE_INDEX_STATEMENT' && ast.accessMethod && ast.accessMethod.toLowerCase() !== 'btree') {
                    throw new ValidationError(`access method "${ast.accessMethod}" is not supported`, '0A000');
                }
                const targetSchema = ast.schemaName || null;
                if (targetSchema === 'pg_catalog' || targetSchema === 'information_schema') {
                    throw new ValidationError(`Cannot modify virtual system table ${targetSchema}.${ast.tableName}`, '42501');
                }
                const effectivePath = this.searchPath.includes('pg_catalog')
                    ? this.searchPath
                    : [...this.searchPath, 'pg_catalog'];
                const resolved = targetSchema
                    ? { schema: targetSchema, table: this.catalog.resolveTable(targetSchema, ast.tableName) }
                    : this.catalog.resolveTableBySearchPath(ast.tableName, effectivePath);
                if (resolved?.table?.isVirtual) {
                    throw new ValidationError(`Cannot modify virtual system table ${resolved.schema}.${resolved.table.name}`, '42501');
                }
                return ast;
            }
            default:
                // For DDL or unsupported types, pass AST as-is
                return ast;
        }
    }

    /**
     * Bind a subquery SELECT or SET_OPERATION within a parent scope.
     * Creates a child BindingContext so the subquery can see outer tables.
     * @param {Object} ast - Raw SELECT_STATEMENT or SET_OPERATION AST.
     * @param {BindingContext} parentContext - The parent scope for column resolution.
     * @returns {Object} BoundSelect or BoundSetOperation node.
     */
    bindSubquerySelect(ast, parentContext) {
        return this._withCteScopes(ast, parentContext, () => {
            if (ast.type === 'SET_OPERATION') {
                return this.bindSetOperation(ast, parentContext);
            }
            return this._bindSubquerySelectBody(ast, parentContext);
        });
    }

    /**
     * Binds the body of a subquery SELECT_STATEMENT once any attached WITH CTE scopes are active.
     * @param {Object} ast - Raw SELECT_STATEMENT AST.
     * @param {BindingContext} parentContext - The parent scope for column resolution.
     * @returns {Object} BoundSelect node.
     */
    _bindSubquerySelectBody(ast, parentContext) {
        const context = new BindingContext(parentContext);

        const boundFrom = this.bindFrom(ast.from, context);
        const windowDefs = this._bindWindowDefinitions(ast.windows, context);

        const selectAliases = new Map();
        const boundSelectList = [];
        this.expressionBinder.withWindowDefs(windowDefs, () => {
            for (const col of ast.columns) {
                const expr = col.expression;
                if (expr.type === 'ASTERISK') {
                    const expanded = context.getAllColumns();
                    expanded.forEach(c => {
                        boundSelectList.push({
                            type: 'BoundSelectExpression',
                            expression: expr,
                            boundExpression: {
                                type: 'BoundColumn',
                                column: c.column,
                                table: c.table,
                                schema: c.schema,
                                dataType: c.dataType,
                                ...(c.maxLength != null ? { maxLength: c.maxLength } : {}),
                                ...(c.precision != null ? { precision: c.precision } : {}),
                                ...(c.scale != null ? { scale: c.scale } : {})
                            },
                            alias: null
                        });
                    });
                } else if (expr.type === 'QUALIFIED_ASTERISK') {
                    const expanded = context.getAllColumns(expr.table, expr.schema || null);
                    expanded.forEach(c => {
                        boundSelectList.push({
                            type: 'BoundSelectExpression',
                            expression: expr,
                            boundExpression: {
                                type: 'BoundColumn',
                                column: c.column,
                                table: c.table,
                                schema: c.schema,
                                dataType: c.dataType,
                                ...(c.maxLength != null ? { maxLength: c.maxLength } : {}),
                                ...(c.precision != null ? { precision: c.precision } : {}),
                                ...(c.scale != null ? { scale: c.scale } : {})
                            },
                            alias: null
                        });
                    });
                } else {
                    const boundExpr = this.expressionBinder.bindExpression(expr, context);
                    const result = {
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: boundExpr,
                        alias: col.alias ? col.alias.value : null
                    };
                    if (result.alias) {
                        selectAliases.set(result.alias.toLowerCase(), boundExpr);
                    }
                    boundSelectList.push(result);
                }
            }
        });

        let boundWhere = null;
        if (ast.where) {
            const whereExpr = ast.where.type === 'WHERE_CLAUSE' ? ast.where.expression : ast.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context, null, 'BOOLEAN');
            if (!TypeSystem.isBoolean(boundWhere.dataType) && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN') {
                throw new ValidationError(`WHERE clause must be a boolean expression, but got ${boundWhere.dataType}`, '42804');
            }
            if (this.expressionBinder.hasAggregates(boundWhere)) {
                throw new ValidationError('Aggregate functions are not allowed in WHERE', '42803');
            }
            if (this.expressionBinder.hasWindowFunctions(boundWhere)) {
                throw new ValidationError('Window functions are not allowed in WHERE', '42803');
            }
        }

        let boundGroupBy = null;
        if (ast.groupBy) {
            boundGroupBy = ast.groupBy.groupByExpressions.map(expr =>
                this._bindGroupByExpression(expr, context, selectAliases)
            );
        }

        let boundHaving = null;
        if (ast.having) {
            const havingExpr = ast.having.type === 'HAVING_CLAUSE' ? ast.having.expression : ast.having;
            boundHaving = this.expressionBinder.bindExpression(havingExpr, context, null, 'BOOLEAN');
            if (!TypeSystem.isBoolean(boundHaving.dataType) && boundHaving.dataType !== 'NULL' && boundHaving.dataType !== 'UNKNOWN') {
                throw new ValidationError(`HAVING clause must be a boolean expression, but got ${boundHaving.dataType}`, '42804');
            }
            if (this.expressionBinder.hasWindowFunctions(boundHaving)) {
                throw new ValidationError('Window functions are not allowed in HAVING', '42803');
            }
        }

        const isDistinct = Boolean(ast.distinct);
        const { rawBoundDistinctOn, boundOrderBy: rawBoundOrderBy } = this.expressionBinder.withWindowDefs(windowDefs, () => {
            const distinctOnExprs = this._bindDistinctOnExpressions(ast.distinctOn, context, selectAliases, boundSelectList);
            const hasDon = Boolean(distinctOnExprs && distinctOnExprs.length > 0);
            this.validateGroupBy(boundSelectList, boundGroupBy, boundHaving, distinctOnExprs);
            const orderExprs = this._bindSelectOrderBy(ast.orderBy, context, selectAliases, boundSelectList, isDistinct, hasDon);
            return { rawBoundDistinctOn: distinctOnExprs, boundOrderBy: orderExprs };
        });
        const hasDistinctOn = Boolean(rawBoundDistinctOn && rawBoundDistinctOn.length > 0);

        let boundOrderBy = rawBoundOrderBy;
        let boundDistinctOn = null;
        if (hasDistinctOn) {
            ({ distinctOn: boundDistinctOn, orderBy: boundOrderBy } =
                this._reconcileDistinctOnOrderBy(rawBoundDistinctOn, boundOrderBy));
        }

        const { boundLimit, boundOffset } = this._bindLimitOffset(ast.limit, ast.offset, context);
        const boundOuterModifiers = this._bindOuterModifiers(ast.outerModifiers, boundSelectList);
        const hasAggregates = boundSelectList.some(s => this.expressionBinder.hasAggregates(s.boundExpression)) ||
            Boolean(boundHaving && this.expressionBinder.hasAggregates(boundHaving)) ||
            Boolean(boundDistinctOn && boundDistinctOn.some(d => this.expressionBinder.hasAggregates(d)));
        const hasWindowFunctions = boundSelectList.some(s => this.expressionBinder.hasWindowFunctions(s.boundExpression)) ||
            Boolean(boundOrderBy && boundOrderBy.some(o => this.expressionBinder.hasWindowFunctions(o.expression))) ||
            Boolean(boundDistinctOn && boundDistinctOn.some(d => this.expressionBinder.hasWindowFunctions(d)));

        this._validateForLock(ast.forLock, boundGroupBy, boundHaving, hasAggregates, isDistinct || hasDistinctOn, hasWindowFunctions);

        return {
            type: 'BoundSelect',
            distinct: isDistinct,
            ...(boundDistinctOn ? { distinctOn: boundDistinctOn } : {}),
            from: boundFrom,
            selectList: boundSelectList,
            where: boundWhere,
            groupBy: boundGroupBy,
            having: boundHaving,
            orderBy: boundOrderBy,
            limit: boundLimit,
            offset: boundOffset,
            forLock: ast.forLock || null,
            ...(boundOuterModifiers ? { outerModifiers: boundOuterModifiers } : {}),
            hasAggregates,
            hasWindowFunctions
        };
    }

    /**
     * Bind a SELECT statement.
     */
    bindSelect(node) {
        const context = new BindingContext(this.catalog);

        // 1. Bind FROM (populates context)
        const boundFrom = this.bindFrom(node.from, context);
        const windowDefs = this._bindWindowDefinitions(node.windows, context);

        // 2. Map of aliases to bound expressions for ORDER BY/HAVING resolution
        const selectAliases = new Map();

        // 3. Bind SELECT list
        const boundSelectList = [];
        this.expressionBinder.withWindowDefs(windowDefs, () => {
            for (const col of node.columns) {
                const expr = col.expression;
                if (expr.type === 'ASTERISK') {
                    const expanded = context.getAllColumns();
                    expanded.forEach(c => {
                        boundSelectList.push({
                            type: 'BoundSelectExpression',
                            expression: expr,
                            boundExpression: {
                                type: 'BoundColumn',
                                column: c.column,
                                table: c.table,
                                schema: c.schema,
                                dataType: c.dataType,
                                ...(c.maxLength != null ? { maxLength: c.maxLength } : {}),
                                ...(c.precision != null ? { precision: c.precision } : {}),
                                ...(c.scale != null ? { scale: c.scale } : {})
                            },
                            alias: null
                        });
                    });
                } else if (expr.type === 'QUALIFIED_ASTERISK') {
                    const expanded = context.getAllColumns(expr.table, expr.schema || null);
                    expanded.forEach(c => {
                        boundSelectList.push({
                            type: 'BoundSelectExpression',
                            expression: expr,
                            boundExpression: {
                                type: 'BoundColumn',
                                column: c.column,
                                table: c.table,
                                schema: c.schema,
                                dataType: c.dataType,
                                ...(c.maxLength != null ? { maxLength: c.maxLength } : {}),
                                ...(c.precision != null ? { precision: c.precision } : {}),
                                ...(c.scale != null ? { scale: c.scale } : {})
                            },
                            alias: null
                        });
                    });
                } else {
                    const boundExpr = this.expressionBinder.bindExpression(expr, context);
                    const result = {
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: boundExpr,
                        alias: col.alias ? col.alias.value : null
                    };
                    if (result.alias) {
                        selectAliases.set(result.alias.toLowerCase(), boundExpr);
                    }
                    boundSelectList.push(result);
                }
            }
        });

        // 4. Bind WHERE
        let boundWhere = null;
        if (node.where) {
            const whereExpr = node.where.type === 'WHERE_CLAUSE' ? node.where.expression : node.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context, null, 'BOOLEAN');
            if (!TypeSystem.isBoolean(boundWhere.dataType) && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN') {
                throw new ValidationError(`WHERE clause must be a boolean expression, but got ${boundWhere.dataType}`, '42804');
            }
            if (this.expressionBinder.hasAggregates(boundWhere)) {
                throw new ValidationError('Aggregate functions are not allowed in WHERE', '42803');
            }
            if (this.expressionBinder.hasWindowFunctions(boundWhere)) {
                throw new ValidationError('Window functions are not allowed in WHERE', '42803');
            }
        }

        // 5. Bind GROUP BY (supports FROM columns and fallback to SELECT output aliases)
        let boundGroupBy = null;
        if (node.groupBy) {
            boundGroupBy = node.groupBy.groupByExpressions.map(expr =>
                this._bindGroupByExpression(expr, context, selectAliases)
            );
        }

        // 6. Bind HAVING
        let boundHaving = null;
        if (node.having) {
            const havingExpr = node.having.type === 'HAVING_CLAUSE' ? node.having.expression : node.having;
            boundHaving = this.expressionBinder.bindExpression(havingExpr, context, null, 'BOOLEAN');
            if (!TypeSystem.isBoolean(boundHaving.dataType) && boundHaving.dataType !== 'NULL' && boundHaving.dataType !== 'UNKNOWN') {
                throw new ValidationError(`HAVING clause must be a boolean expression, but got ${boundHaving.dataType}`, '42804');
            }
            if (this.expressionBinder.hasWindowFunctions(boundHaving)) {
                throw new ValidationError('Window functions are not allowed in HAVING', '42803');
            }
        }

        // 7. Bind DISTINCT ON expressions and validate Group By vs Select list / Having / DISTINCT ON
        const isDistinct = Boolean(node.distinct);
        const { rawBoundDistinctOn, boundOrderBy: rawBoundOrderBy } = this.expressionBinder.withWindowDefs(windowDefs, () => {
            const distinctOnExprs = this._bindDistinctOnExpressions(node.distinctOn, context, selectAliases, boundSelectList);
            const hasDon = Boolean(distinctOnExprs && distinctOnExprs.length > 0);
            this.validateGroupBy(boundSelectList, boundGroupBy, boundHaving, distinctOnExprs);
            // 8. Bind ORDER BY (can reference aliases; enforce DISTINCT / DISTINCT ON rules)
            const orderExprs = this._bindSelectOrderBy(node.orderBy, context, selectAliases, boundSelectList, isDistinct, hasDon);
            return { rawBoundDistinctOn: distinctOnExprs, boundOrderBy: orderExprs };
        });
        const hasDistinctOn = Boolean(rawBoundDistinctOn && rawBoundDistinctOn.length > 0);

        let boundOrderBy = rawBoundOrderBy;
        let boundDistinctOn = null;
        if (hasDistinctOn) {
            ({ distinctOn: boundDistinctOn, orderBy: boundOrderBy } =
                this._reconcileDistinctOnOrderBy(rawBoundDistinctOn, boundOrderBy));
        }

        // 9. Bind Limit / Offset
        const { boundLimit, boundOffset } = this._bindLimitOffset(node.limit, node.offset, context);
        const boundOuterModifiers = this._bindOuterModifiers(node.outerModifiers, boundSelectList);
        const hasAggregates = boundSelectList.some(s => this.expressionBinder.hasAggregates(s.boundExpression)) ||
            Boolean(boundHaving && this.expressionBinder.hasAggregates(boundHaving)) ||
            Boolean(boundDistinctOn && boundDistinctOn.some(d => this.expressionBinder.hasAggregates(d)));
        const hasWindowFunctions = boundSelectList.some(s => this.expressionBinder.hasWindowFunctions(s.boundExpression)) ||
            Boolean(boundOrderBy && boundOrderBy.some(o => this.expressionBinder.hasWindowFunctions(o.expression))) ||
            Boolean(boundDistinctOn && boundDistinctOn.some(d => this.expressionBinder.hasWindowFunctions(d)));

        // 10. Validate row-level locking clause against disallowed query features
        this._validateForLock(node.forLock, boundGroupBy, boundHaving, hasAggregates, isDistinct || hasDistinctOn, hasWindowFunctions);

        return {
            type: 'BoundSelect',
            distinct: isDistinct,
            ...(boundDistinctOn ? { distinctOn: boundDistinctOn } : {}),
            from: boundFrom,
            selectList: boundSelectList,
            where: boundWhere,
            groupBy: boundGroupBy,
            having: boundHaving,
            orderBy: boundOrderBy,
            limit: boundLimit,
            offset: boundOffset,
            forLock: node.forLock || null,
            ...(boundOuterModifiers ? { outerModifiers: boundOuterModifiers } : {}),
            hasAggregates,
            hasWindowFunctions
        };
    }

    /**
     * Binds `SELECT DISTINCT ON (expr, ...)` expressions in SELECT scope, resolving
     * 1-based integer ordinals against `boundSelectList` and supporting SELECT aliases,
     * column references, and arbitrary expressions.
     * @param {Array<Object>|null|undefined} rawDistinctOn - Raw DISTINCT ON AST expressions
     * @param {BindingContext} context - FROM binding scope
     * @param {Map<string, Object>} selectAliases - Select output alias map
     * @param {Array<Object>} boundSelectList - Bound SELECT projection items
     * @returns {Array<Object>|null} Bound DISTINCT ON expressions or null
     */
    _bindDistinctOnExpressions(rawDistinctOn, context, selectAliases, boundSelectList) {
        if (!rawDistinctOn || rawDistinctOn.length === 0) {
            return null;
        }
        return rawDistinctOn.map(rawExpr => {
            if (
                rawExpr?.type === 'LITERAL' &&
                rawExpr.dataType === 'NUMBER' &&
                typeof rawExpr.value === 'number' &&
                Number.isInteger(rawExpr.value)
            ) {
                const pos = rawExpr.value;
                if (pos < 1 || pos > boundSelectList.length) {
                    throw new ValidationError(`DISTINCT ON position ${pos} is not in select list`, '42P10');
                }
                return boundSelectList[pos - 1].boundExpression;
            }
            if (
                rawExpr?.type === 'UNARY_EXPRESSION' &&
                (rawExpr.operator === 'MINUS' || rawExpr.operator === '-') &&
                rawExpr.right?.type === 'LITERAL' &&
                rawExpr.right?.dataType === 'NUMBER' &&
                typeof rawExpr.right.value === 'number' &&
                Number.isInteger(rawExpr.right.value)
            ) {
                throw new ValidationError(`DISTINCT ON position -${rawExpr.right.value} is not in select list`, '42P10');
            }
            return this.expressionBinder.bindExpression(rawExpr, context, selectAliases);
        });
    }

    /**
     * Enforces PostgreSQL's rule (`42P10`) that `SELECT DISTINCT ON` expressions must match
     * the initial `ORDER BY` expressions, and synthesizes trailing `ASC NULLS LAST` sort keys
     * for any `DISTINCT ON` expressions omitted from `ORDER BY` so equal keys are adjacent.
     * @param {Array<Object>} boundDistinctOn - Bound DISTINCT ON expressions
     * @param {Array<Object>|null} boundOrderBy - Bound ORDER BY items or null
     * @returns {{ distinctOn: Array<Object>, orderBy: Array<Object> }}
     */
    _reconcileDistinctOnOrderBy(boundDistinctOn, boundOrderBy) {
        const uniqueDistinctOn = [];
        for (const expr of boundDistinctOn) {
            if (!uniqueDistinctOn.some(u => this.expressionBinder.areBoundExpressionsEqual(u, expr))) {
                uniqueDistinctOn.push(expr);
            }
        }

        const unmatched = [...uniqueDistinctOn];
        const matched = [];
        const effectiveOrderBy = boundOrderBy ? [...boundOrderBy] : [];

        for (const orderItem of effectiveOrderBy) {
            const unmatchedIdx = unmatched.findIndex(d =>
                this.expressionBinder.areBoundExpressionsEqual(d, orderItem.expression)
            );
            if (unmatchedIdx !== -1) {
                matched.push(unmatched[unmatchedIdx]);
                unmatched.splice(unmatchedIdx, 1);
                continue;
            }
            const alreadyMatched = matched.some(d =>
                this.expressionBinder.areBoundExpressionsEqual(d, orderItem.expression)
            );
            if (alreadyMatched) {
                continue;
            }
            if (unmatched.length > 0) {
                throw new ValidationError(
                    'SELECT DISTINCT ON expressions must match initial ORDER BY expressions',
                    '42P10'
                );
            }
            // All DISTINCT ON keys were covered by the initial ORDER BY prefix;
            // remaining ORDER BY items serve as tie-breakers within each group.
            break;
        }

        for (const expr of unmatched) {
            effectiveOrderBy.push({
                expression: expr,
                direction: 'ASC',
                nullsOrder: 'LAST',
                isResolvedExpression: true
            });
        }

        return {
            distinctOn: uniqueDistinctOn,
            orderBy: effectiveOrderBy
        };
    }

    /**
     * Binds SELECT ORDER BY items, canonicalizing `NULLS FIRST`/`NULLS LAST` defaults
     * (`ASC` -> `LAST`, `DESC` -> `FIRST`), resolving ordinals for `DISTINCT ON`, and
     * enforcing PostgreSQL's rule that `SELECT DISTINCT` ORDER BY expressions must appear in the select list.
     * @param {Object|Array|null} orderByNode - Raw ORDER_BY_CLAUSE AST or items array
     * @param {BindingContext} context - FROM binding scope
     * @param {Map<string, Object>} selectAliases - Select output alias map
     * @param {Array<Object>} boundSelectList - Bound SELECT projection items
     * @param {boolean} isDistinct - Whether plain SELECT DISTINCT is active
     * @param {boolean} [hasDistinctOn=false] - Whether SELECT DISTINCT ON is active
     * @returns {Array<{ expression: Object, direction: string, nullsOrder: 'FIRST'|'LAST', columnIndex?: number, isResolvedExpression?: boolean }>|null}
     */
    _bindSelectOrderBy(orderByNode, context, selectAliases, boundSelectList, isDistinct, hasDistinctOn = false) {
        if (!orderByNode) {
            return null;
        }
        const orderItems = orderByNode.type === 'ORDER_BY_CLAUSE' ? orderByNode.orderByExpressions : orderByNode;
        return orderItems.map(item => {
            const direction = (item.direction || item.order || 'ASC').toUpperCase();
            const nullsOrder = item.nullsOrder
                ? item.nullsOrder.toUpperCase()
                : (direction === 'DESC' ? 'FIRST' : 'LAST');

            if (isDistinct || hasDistinctOn) {
                const rawExpr = item.expression;
                if (
                    rawExpr?.type === 'LITERAL' &&
                    rawExpr.dataType === 'NUMBER' &&
                    typeof rawExpr.value === 'number' &&
                    Number.isInteger(rawExpr.value)
                ) {
                    const pos = rawExpr.value;
                    if (pos < 1 || pos > boundSelectList.length) {
                        throw new ValidationError(`ORDER BY position ${pos} is not in select list`, '42P10');
                    }
                    if (isDistinct) {
                        return {
                            columnIndex: pos - 1,
                            expression: { type: 'BoundLiteral', dataType: 'INTEGER', value: pos },
                            direction,
                            nullsOrder
                        };
                    }
                    // Resolve ordinal directly to the bound SELECT expression so DISTINCT ON matching,
                    // pre-projection sorting, and index sort elimination see the underlying expression.
                    return {
                        expression: boundSelectList[pos - 1].boundExpression,
                        direction,
                        nullsOrder,
                        isResolvedExpression: true
                    };
                }
                if (
                    rawExpr?.type === 'UNARY_EXPRESSION' &&
                    (rawExpr.operator === 'MINUS' || rawExpr.operator === '-') &&
                    rawExpr.right?.type === 'LITERAL' &&
                    rawExpr.right?.dataType === 'NUMBER' &&
                    typeof rawExpr.right.value === 'number' &&
                    Number.isInteger(rawExpr.right.value)
                ) {
                    throw new ValidationError(`ORDER BY position -${rawExpr.right.value} is not in select list`, '42P10');
                }
            }

            const boundExpr = this.expressionBinder.bindExpression(item.expression, context, selectAliases);

            if (isDistinct) {
                const matchIdx = boundSelectList.findIndex(se =>
                    this.expressionBinder.areBoundExpressionsEqual(boundExpr, se.boundExpression)
                );
                if (matchIdx === -1) {
                    throw new ValidationError('for SELECT DISTINCT, ORDER BY expressions must appear in select list', '42P10');
                }
                return {
                    columnIndex: matchIdx,
                    expression: boundExpr,
                    direction,
                    nullsOrder
                };
            }

            return {
                expression: boundExpr,
                direction,
                nullsOrder,
                ...(hasDistinctOn ? { isResolvedExpression: true } : {})
            };
        });
    }

    /**
     * Validates that row-level locking clauses (`FOR UPDATE`, `FOR SHARE`, etc.) are not combined
     * with query constructs whose output rows do not map 1-to-1 to base table tuples.
     * @param {{ lockMode: string, option: string|null }|null|undefined} forLock
     * @param {Array|null} groupBy
     * @param {Object|null} having
     * @param {boolean} hasAggregates
     * @param {boolean} isDistinct
     */
    _validateForLock(forLock, groupBy, having, hasAggregates, isDistinct, hasWindowFunctions = false) {
        if (!forLock) {
            return;
        }
        const clause = `FOR ${forLock.lockMode}`;
        if (isDistinct) {
            throw new ValidationError(`${clause} is not allowed with DISTINCT clause`, '0A000');
        }
        if (groupBy && groupBy.length > 0) {
            throw new ValidationError(`${clause} is not allowed with GROUP BY clause`, '0A000');
        }
        if (having) {
            throw new ValidationError(`${clause} is not allowed with HAVING clause`, '0A000');
        }
        if (hasAggregates) {
            throw new ValidationError(`${clause} is not allowed with aggregate functions`, '0A000');
        }
        if (hasWindowFunctions) {
            throw new ValidationError(`${clause} is not allowed with window functions`, '0A000');
        }
    }

    bindInsert(node) {
        const { schema, table } = this.resolveTable(node.schemaName || null, node.tableName);
        if (table.isVirtual) {
            throw new ValidationError(`Cannot insert into virtual system table ${schema}.${table.name}`, '42501');
        }
        if (this.authContext) {
            assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'INSERT');
        }

        const hasExplicitColumns = !!node.columns;
        const columns = node.columns || table.columns.map(c => c.name);

        const seen = new Set();
        const columnMap = columns.map(colName => {
            const normalizedName = colName.toLowerCase();
            if (seen.has(normalizedName)) {
                throw new ValidationError(`Column '${colName}' specified more than once`, '42701');
            }
            seen.add(normalizedName);
            const index = table.columns.findIndex(c => c.name.toLowerCase() === normalizedName);
            if (index === -1) throw new ValidationError(`Column ${colName} doesn't exist in table ${node.tableName}`, '42703');
            return { index, def: table.columns[index] };
        });

        let values = null;
        let boundQuery = null;
        let targetColumnIndices = null;

        if (node.query) {
            boundQuery = this.bind(node.query);
            const querySelectList = boundQuery.selectList || [];
            if (hasExplicitColumns && querySelectList.length !== columns.length) {
                throw new ValidationError(
                    `Number of inserted values (${querySelectList.length}) does not match number of columns (${columns.length}) in table ${node.tableName}`,
                    '42601'
                );
            }
            if (querySelectList.length > table.columns.length) {
                throw new ValidationError(
                    `Too many values (${querySelectList.length}) for table ${node.tableName} with ${table.columns.length} columns`,
                    '42601'
                );
            }

            for (let i = 0; i < querySelectList.length; i++) {
                const targetColDef = columnMap[i].def;
                const boundExpr = querySelectList[i].boundExpression;
                if (boundExpr?.type === 'BoundParameter' && boundExpr.dataType === 'UNKNOWN') {
                    this.inferParameterType(boundExpr.index, targetColDef.dataType);
                }
                const srcType = boundExpr?.dataType || querySelectList[i].dataType || 'UNKNOWN';
                if (!TypeSystem.isAssignable(targetColDef.dataType, srcType)) {
                    throw new ValidationError(
                        `Column ${targetColDef.name} expects ${targetColDef.dataType}, but got ${srcType}`,
                        '42804'
                    );
                }
            }
            targetColumnIndices = columnMap.slice(0, querySelectList.length).map(c => c.index);
        } else {
            const rawRows = node.values || (node.expressions || []).filter(e => e.type === 'ROW_DEFINITION').map(e => e.expressions);
            values = rawRows.map(row => {
                if (hasExplicitColumns && row.length !== columns.length) {
                    throw new ValidationError(`Number of inserted values (${row.length}) does not match number of columns (${columns.length}) in table ${node.tableName}`, '42601');
                }
                if (row.length > table.columns.length) {
                    throw new ValidationError(`Too many values (${row.length}) for table ${node.tableName} with ${table.columns.length} columns`, '42601');
                }

                // Omitted columns evaluate their column DEFAULT dynamically at execution time (or NULL if no default)
                const fullRow = table.columns.map((colDef, colIdx) => ({
                    type: 'BoundDefault',
                    columnIndex: colIdx,
                    dataType: colDef.dataType
                }));

                row.forEach((val, i) => {
                    const targetColIndex = columnMap[i].index;
                    const targetColDef = columnMap[i].def;
                    if (val && val.type === 'DEFAULT') {
                        fullRow[targetColIndex] = {
                            type: 'BoundDefault',
                            columnIndex: targetColIndex,
                            dataType: targetColDef.dataType
                        };
                        return;
                    }
                    const boundVal = this.expressionBinder.bindExpression(
                        val, new BindingContext(this.catalog), null, targetColDef.dataType
                    );
                    if (this.expressionBinder.hasWindowFunctions(boundVal)) {
                        throw new ValidationError('Window functions are not allowed in VALUES', '42803');
                    }

                    if (!TypeSystem.isAssignable(targetColDef.dataType, boundVal.dataType)) {
                        throw new ValidationError(`Column ${targetColDef.name} expects ${targetColDef.dataType}, but got ${boundVal.dataType}`, '42804');
                    }
                    fullRow[targetColIndex] = boundVal;
                });

                return fullRow;
            });
        }

        const targetAlias = node.alias || node.tableName;
        let boundOnConflict = null;
        if (node.onConflict) {
            boundOnConflict = this._bindOnConflict(node.onConflict, table, schema, targetAlias);
        }

        let boundReturning = null;
        if (node.returning) {
            const retContext = new BindingContext(this.catalog);
            retContext.registerTable(targetAlias, table, schema);
            boundReturning = [];
            for (const r of node.returning) {
                const expr = r.type === 'SELECT_EXPRESSION' ? r.expression : r;
                if (expr.type === 'ASTERISK') {
                    const expanded = retContext.getAllColumns();
                    for (const c of expanded) {
                        boundReturning.push({
                            type: 'BoundSelectExpression',
                            expression: expr,
                            boundExpression: {
                                type: 'BoundColumn',
                                column: c.column,
                                table: c.table,
                                schema: c.schema,
                                dataType: c.dataType,
                                ...(c.maxLength != null ? { maxLength: c.maxLength } : {}),
                                ...(c.precision != null ? { precision: c.precision } : {}),
                                ...(c.scale != null ? { scale: c.scale } : {})
                            },
                            alias: null
                        });
                    }
                } else if (expr.type === 'QUALIFIED_ASTERISK') {
                    const expanded = retContext.getAllColumns(expr.table, expr.schema || null);
                    for (const c of expanded) {
                        boundReturning.push({
                            type: 'BoundSelectExpression',
                            expression: expr,
                            boundExpression: {
                                type: 'BoundColumn',
                                column: c.column,
                                table: c.table,
                                schema: c.schema,
                                dataType: c.dataType,
                                ...(c.maxLength != null ? { maxLength: c.maxLength } : {}),
                                ...(c.precision != null ? { precision: c.precision } : {}),
                                ...(c.scale != null ? { scale: c.scale } : {})
                            },
                            alias: null
                        });
                    }
                } else {
                    const aliasValue = r.alias ? (typeof r.alias === 'string' ? r.alias : r.alias.value) : null;
                    const boundRet = this.expressionBinder.bindExpression(expr, retContext);
                    if (this.expressionBinder.hasWindowFunctions(boundRet)) {
                        throw new ValidationError('Window functions are not allowed in RETURNING', '42803');
                    }
                    boundReturning.push({
                        type: 'BoundSelectExpression',
                        expression: expr,
                        boundExpression: boundRet,
                        alias: aliasValue
                    });
                }
            }
            if (this.authContext && boundReturning.some(r => this._boundExprReferencesColumn(r.boundExpression))) {
                assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'SELECT');
            }
        }

        return {
            type: 'BoundInsert',
            schema,
            table: node.tableName,
            ...(node.alias ? { alias: node.alias } : {}),
            tableDescriptor: table,
            ...(boundQuery ? { query: boundQuery, targetColumnIndices } : {}),
            values,
            ...(boundOnConflict ? { onConflict: boundOnConflict } : {}),
            returning: boundReturning
        };
    }

    /**
     * Checks whether a bound expression references any column of the target table
     * (excluding virtual `excluded` columns in `ON CONFLICT DO UPDATE`).
     * @param {Object} node - Bound expression node
     * @returns {boolean}
     */
    _boundExprReferencesTargetColumn(node) {
        if (!node || typeof node !== 'object') {
            return false;
        }
        if (
            (node.type === 'BoundColumn' || node.type === 'BoundColumnRef' || node.type === 'BoundStar') &&
            String(node.schema || '').toLowerCase() !== '__excluded__'
        ) {
            return true;
        }
        for (const key of Object.keys(node)) {
            if (key === 'type' || key === 'dataType' || key === 'subquery') continue;
            const child = node[key];
            if (Array.isArray(child)) {
                if (child.some(item => this._boundExprReferencesTargetColumn(item))) {
                    return true;
                }
            } else if (child && typeof child === 'object' && this._boundExprReferencesTargetColumn(child)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Resolves an `ON CONFLICT` target (columns or constraint name) to matching PK / unique
     * index arbiters and binds `DO UPDATE` assignments and predicates with `EXCLUDED` in scope.
     * @param {Object} onConflict - Parsed `ON_CONFLICT` AST node
     * @param {import('../../catalog/TableDescriptor.js').TableDescriptor} table - Target table
     * @param {string} schema - Target schema name
     * @param {string} targetAlias - Effective target table alias in statement scope
     * @returns {Object} Bound ON CONFLICT descriptor
     */
    _bindOnConflict(onConflict, table, schema, targetAlias) {
        const tableIndexes = typeof this.catalog.getIndexesForTable === 'function'
            ? this.catalog.getIndexesForTable(table.name, schema)
            : [];
        const uniqueIndexes = tableIndexes.filter(idx => idx.unique);
        const pkColumns = typeof table.getPrimaryKeyColumns === 'function'
            ? table.getPrimaryKeyColumns()
            : (table.primaryKey ? [table.primaryKey] : []);

        let arbiter;
        if (!onConflict.target) {
            if (onConflict.action === 'DO_UPDATE') {
                throw new ValidationError('ON CONFLICT DO UPDATE requires inference specification or constraint name', '42601');
            }
            arbiter = { type: 'ANY', matchPrimaryKey: true, matchedIndexNames: [] };
        } else if (onConflict.target.type === 'COLUMNS') {
            const targetCols = onConflict.target.columns || [];
            const targetItems = onConflict.target.items || null;

            const inferCtx = new BindingContext(this.catalog);
            inferCtx.registerTable(targetAlias, table, schema);

            let boundTargetWhere = null;
            if (onConflict.target.where) {
                boundTargetWhere = this.expressionBinder.bindExpression(onConflict.target.where, inferCtx, null, 'BOOLEAN');
                if (this.expressionBinder.hasAggregates(boundTargetWhere)) {
                    throw new ValidationError('aggregate functions are not allowed in ON CONFLICT WHERE clause', '42803');
                }
            }

            const boundTargetKeys = [];
            for (let i = 0; i < targetCols.length; i++) {
                const colName = targetCols[i];
                if (colName !== null && colName !== undefined) {
                    const normalized = colName.toLowerCase();
                    const colExists = table.columns.some(c => c.name.toLowerCase() === normalized);
                    if (!colExists) {
                        throw new ValidationError(`Column ${colName} does not exist in table ${table.name}`, '42703');
                    }
                    boundTargetKeys.push({ kind: 'col', col: normalized });
                } else {
                    const exprAst = targetItems?.[i]?.expression;
                    const boundKeyExpr = this.expressionBinder.bindExpression(exprAst, inferCtx, null);
                    if (this.expressionBinder.hasAggregates(boundKeyExpr)) {
                        throw new ValidationError('aggregate functions are not allowed in ON CONFLICT expression', '42803');
                    }
                    boundTargetKeys.push({ kind: 'expr', bound: boundKeyExpr });
                }
            }

            const hasExprTargets = boundTargetKeys.some(k => k.kind === 'expr');

            const sameColumnSet = (cols) => {
                if (!cols || cols.length === 0 || hasExprTargets) return false;
                const targetColSet = new Set(boundTargetKeys.map(k => k.col));
                const set = new Set(cols.map(c => c.toLowerCase()));
                if (set.size !== targetColSet.size) return false;
                for (const c of set) {
                    if (!targetColSet.has(c)) return false;
                }
                return true;
            };

            const matchesIndexKeys = (idx) => {
                if (!idx.columns || idx.columns.length !== boundTargetKeys.length) return false;
                if (!hasExprTargets && !idx.expressions) {
                    return sameColumnSet(idx.columns);
                }
                const unmatched = [...boundTargetKeys];
                for (let i = 0; i < idx.columns.length; i++) {
                    const idxCol = idx.columns[i];
                    const idxExprBound = idx.expressions?.[i]?.bound ?? null;
                    const pos = unmatched.findIndex(k => {
                        if (idxCol !== null && idxCol !== undefined) {
                            return k.kind === 'col' && k.col === idxCol.toLowerCase();
                        }
                        return k.kind === 'expr' && idxExprBound && areBoundExpressionsEquivalentForTable(k.bound, idxExprBound);
                    });
                    if (pos === -1) return false;
                    unmatched.splice(pos, 1);
                }
                return unmatched.length === 0;
            };

            const matchPrimaryKey = !hasExprTargets && sameColumnSet(pkColumns);
            const matchedIndexNames = uniqueIndexes
                .filter(idx => {
                    if (!matchesIndexKeys(idx)) return false;
                    if (idx.whereClause?.bound) {
                        return Boolean(
                            boundTargetWhere &&
                            doesConditionImplyIndexPredicate(boundTargetWhere, idx.whereClause.bound)
                        );
                    }
                    return true;
                })
                .map(idx => idx.name);

            if (!matchPrimaryKey && matchedIndexNames.length === 0) {
                throw new ValidationError(
                    'there is no unique or exclusion constraint matching the ON CONFLICT specification',
                    '42P10'
                );
            }

            arbiter = { type: 'COLUMNS', matchPrimaryKey, matchedIndexNames };
        } else {
            const rawName = onConflict.target.constraintName;
            const cName = rawName.toLowerCase();
            const pkConstraintName = (table.primaryKeyConstraintName || `${table.name}_pkey`).toLowerCase();

            let matchPrimaryKey = false;
            const matchedIndexNames = [];

            if (pkColumns.length > 0 && pkConstraintName === cName) {
                matchPrimaryKey = true;
            } else {
                const matchedIdx = uniqueIndexes.find(idx => idx.name.toLowerCase() === cName);
                if (matchedIdx) {
                    matchedIndexNames.push(matchedIdx.name);
                } else {
                    const isOtherConstraint =
                        (table.foreignKeys || []).some(fk => (fk.name || '').toLowerCase() === cName) ||
                        (table.checkConstraints || []).some(cc => (cc.name || '').toLowerCase() === cName) ||
                        tableIndexes.some(idx => !idx.unique && idx.name.toLowerCase() === cName);
                    if (isOtherConstraint) {
                        throw new ValidationError(
                            `constraint "${rawName}" is not a unique or primary key constraint`,
                            '42P10'
                        );
                    }
                    throw new ValidationError(
                        `constraint "${rawName}" for table "${table.name}" does not exist`,
                        '42704'
                    );
                }
            }

            arbiter = { type: 'CONSTRAINT', matchPrimaryKey, matchedIndexNames };
        }

        if (onConflict.action === 'DO_NOTHING') {
            return {
                action: 'DO_NOTHING',
                arbiter
            };
        }

        if (this.authContext) {
            assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'UPDATE');
        }

        const conflictContext = new BindingContext(this.catalog);
        conflictContext.registerTable(targetAlias, table, schema);
        conflictContext.registerTable('excluded', table, '__excluded__');

        const assignedCols = new Set();
        const boundUpdates = onConflict.updates.map(u => {
            const colName = typeof u.column === 'string' ? u.column : u.column.name;
            const normalizedCol = colName.toLowerCase();
            const colIndex = table.columns.findIndex(c => c.name.toLowerCase() === normalizedCol);
            if (colIndex === -1) {
                throw new ValidationError(`Column ${colName} does not exist in table ${table.name}`, '42703');
            }
            if (assignedCols.has(normalizedCol)) {
                throw new ValidationError(`multiple assignments to same column "${table.columns[colIndex].name}"`, '42601');
            }
            assignedCols.add(normalizedCol);

            const colDef = table.columns[colIndex];
            if (u.value && u.value.type === 'DEFAULT') {
                return {
                    column: colDef.name,
                    columnIndex: colIndex,
                    value: { type: 'BoundDefault', columnIndex: colIndex, dataType: colDef.dataType }
                };
            }

            const boundVal = this.expressionBinder.bindExpression(u.value, conflictContext, null, colDef.dataType);
            if (this.expressionBinder.hasAggregates(boundVal)) {
                throw new ValidationError('Aggregate functions are not allowed in UPDATE', '42803');
            }
            if (this.expressionBinder.hasWindowFunctions(boundVal)) {
                throw new ValidationError('Window functions are not allowed in UPDATE', '42803');
            }
            if (!TypeSystem.isAssignable(colDef.dataType, boundVal.dataType)) {
                throw new ValidationError(`Column ${colDef.name} expects ${colDef.dataType}, but got ${boundVal.dataType}`, '42804');
            }

            return { column: colDef.name, columnIndex: colIndex, value: boundVal };
        });

        let boundWhere = null;
        if (onConflict.where) {
            boundWhere = this.expressionBinder.bindExpression(onConflict.where, conflictContext, null, 'BOOLEAN');
            if (!TypeSystem.isBoolean(boundWhere.dataType) && boundWhere.dataType !== 'NULL' && boundWhere.dataType !== 'UNKNOWN') {
                throw new ValidationError(`WHERE clause must be a boolean expression, but got ${boundWhere.dataType}`, '42804');
            }
            if (this.expressionBinder.hasAggregates(boundWhere)) {
                throw new ValidationError('Aggregate functions are not allowed in WHERE', '42803');
            }
            if (this.expressionBinder.hasWindowFunctions(boundWhere)) {
                throw new ValidationError('Window functions are not allowed in WHERE', '42803');
            }
        }

        if (this.authContext) {
            const needsSelect =
                Boolean(boundWhere && this._boundExprReferencesTargetColumn(boundWhere)) ||
                boundUpdates.some(u => u.value?.type !== 'BoundDefault' && this._boundExprReferencesTargetColumn(u.value));
            if (needsSelect) {
                assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'SELECT');
            }
        }

        return {
            action: 'DO_UPDATE',
            arbiter,
            updates: boundUpdates,
            where: boundWhere
        };
    }

    bindUpdate(node) {
        const context = new BindingContext(this.catalog);
        const tableRef = typeof node.table === 'string' ? { tableName: node.table } : (node.table || {});
        const schemaName = node.schemaName || tableRef.schemaName || null;
        const name = node.tableName || tableRef.tableName;
        const alias = tableRef.alias || null;
        const { schema, table } = this.resolveTable(schemaName, name);
        if (table.isVirtual) {
            throw new ValidationError(`Cannot update virtual system table ${schema}.${table.name}`, '42501');
        }
        if (this.authContext) {
            assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'UPDATE');
        }

        context.registerTable(alias || name, table, schema);

        // Bind FROM/JOIN if exists (for UPDATE ... FROM)
        let boundFrom = null;
        if (node.from) {
            boundFrom = this.bindFrom(node.from, context);
        }

        const updates = node.updates.map(u => {
            const targetColName = typeof u.column === 'string' ? u.column : u.column.name;
            // LHS of SET always targets the updated table, avoiding false ambiguity with FROM/CTE columns
            const { column } = context.resolveColumn(targetColName, alias || name, schema);
            if (u.value && u.value.type === 'DEFAULT') {
                return { column: column.name, value: { type: 'DEFAULT', dataType: column.dataType } };
            }
            const value = this.expressionBinder.bindExpression(u.value, context, null, column.dataType);
            if (this.expressionBinder.hasWindowFunctions(value)) {
                throw new ValidationError('Window functions are not allowed in UPDATE', '42803');
            }

            if (!TypeSystem.isAssignable(column.dataType, value.dataType)) {
                throw new ValidationError(`Column ${column.name} expects ${column.dataType}, but got ${value.dataType}`, '42804');
            }

            return { column: column.name, value };
        });

        let boundWhere = null;
        if (node.where) {
            const whereExpr = node.where.type === 'WHERE_CLAUSE' ? node.where.expression : node.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context, null, 'BOOLEAN');
            if (this.expressionBinder.hasWindowFunctions(boundWhere)) {
                throw new ValidationError('Window functions are not allowed in WHERE', '42803');
            }
        }

        let boundReturning = null;
        if (node.returning) {
            boundReturning = node.returning.map(r => {
                const expr = r.type === 'SELECT_EXPRESSION' ? r.expression : r;
                const aliasValue = r.alias ? (typeof r.alias === 'string' ? r.alias : r.alias.value) : null;
                const boundRet = this.expressionBinder.bindExpression(expr, context);
                if (this.expressionBinder.hasWindowFunctions(boundRet)) {
                    throw new ValidationError('Window functions are not allowed in RETURNING', '42803');
                }
                return {
                    boundExpression: boundRet,
                    alias: aliasValue
                };
            });
        }

        if (this.authContext) {
            const needsSelect =
                boundWhere !== null ||
                updates.some(u => u.value?.type !== 'DEFAULT' && this._boundExprReferencesColumn(u.value)) ||
                Boolean(boundReturning && boundReturning.some(r => this._boundExprReferencesColumn(r.boundExpression)));
            if (needsSelect) {
                assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'SELECT');
            }
        }

        return {
            type: 'BoundUpdate',
            schema,
            table: name,
            alias,
            tableDescriptor: table,
            updates,
            where: boundWhere,
            from: boundFrom,
            returning: boundReturning
        };
    }

    bindDelete(node) {
        const context = new BindingContext(this.catalog);
        const tableRef = typeof node.table === 'string' ? { tableName: node.table } : (node.table || {});
        const schemaName = node.schemaName || tableRef.schemaName || null;
        const name = node.tableName || tableRef.tableName;
        const alias = tableRef.alias || null;
        const { schema, table } = this.resolveTable(schemaName, name);
        if (table.isVirtual) {
            throw new ValidationError(`Cannot delete from virtual system table ${schema}.${table.name}`, '42501');
        }
        if (this.authContext) {
            assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'DELETE');
        }

        context.registerTable(alias || name, table, schema);

        let boundUsing = null;
        if (node.using) {
            boundUsing = this.bindFrom(node.using, context);
        }

        let boundWhere = null;
        if (node.where) {
            const whereExpr = node.where.type === 'WHERE_CLAUSE' ? node.where.expression : node.where;
            boundWhere = this.expressionBinder.bindExpression(whereExpr, context, null, 'BOOLEAN');
            if (this.expressionBinder.hasWindowFunctions(boundWhere)) {
                throw new ValidationError('Window functions are not allowed in WHERE', '42803');
            }
        }

        let boundReturning = null;
        if (node.returning) {
            boundReturning = node.returning.map(r => {
                const expr = r.type === 'SELECT_EXPRESSION' ? r.expression : r;
                const aliasValue = r.alias ? (typeof r.alias === 'string' ? r.alias : r.alias.value) : null;
                const boundRet = this.expressionBinder.bindExpression(expr, context);
                if (this.expressionBinder.hasWindowFunctions(boundRet)) {
                    throw new ValidationError('Window functions are not allowed in RETURNING', '42803');
                }
                return {
                    boundExpression: boundRet,
                    alias: aliasValue
                };
            });
        }

        if (this.authContext) {
            const needsSelect =
                boundWhere !== null ||
                Boolean(boundReturning && boundReturning.some(r => this._boundExprReferencesColumn(r.boundExpression)));
            if (needsSelect) {
                assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'SELECT');
            }
        }

        return {
            type: 'BoundDelete',
            schema,
            table: name,
            alias,
            tableDescriptor: table,
            where: boundWhere,
            using: boundUsing,
            returning: boundReturning
        };
    }

    bindFrom(node, context) {
        if (!node) return null;

        if (node.type === 'FROM_CLAUSE') {
            return this.bindFrom(node.from, context);
        }

        if (node.type === 'DERIVED_TABLE') {
            return this.bindDerivedTable(node.subquery, node.alias, node.columnAliases || null, context);
        }

        if (node.type === 'TABLE_REFERENCE') {
            // Per PostgreSQL scoping rules, unqualified relation names match active CTEs before
            // catalog tables/views, whereas schema-qualified names (e.g. public.t) bypass CTEs.
            if (!node.schemaName) {
                const cteEntry = this._resolveCte(node.tableName) || context?.resolveCte?.(node.tableName) || null;
                if (cteEntry) {
                    const alias = node.alias || node.tableName;
                    const clonedCols = cteEntry.colDescriptors.map(c => new ColumnDescriptor(
                        typeof c.toJSON === 'function' ? c.toJSON() : { ...c }
                    ));
                    const cteTableDesc = new TableDescriptor(alias, clonedCols, null, '__derived__', null, true);
                    cteTableDesc.isDerived = true;
                    context.registerTable(alias, cteTableDesc, '__derived__');
                    return {
                        type: 'BoundDerivedTable',
                        subquery: cteEntry.boundQuery,
                        alias,
                        columnAliases: cteEntry.columnAliases || null,
                        tableDescriptor: cteTableDesc,
                        cteId: cteEntry.cteId,
                        cteName: cteEntry.name,
                        materialized: cteEntry.materialized
                    };
                }
            }

            const rel = this.resolveRelation(node.schemaName || null, node.tableName);
            if (rel.kind === 'view') {
                if (this.authContext) {
                    assertRelationPrivilege(
                        this.authContext.databaseManager,
                        rel.view,
                        this.authContext.activeRole,
                        'SELECT'
                    );
                }
                const viewKey = `${rel.schema}.${rel.view.name}`;
                if (this._viewExpansionStack.has(viewKey)) {
                    throw new ValidationError(`infinite recursion detected in rules for relation "${rel.view.name}"`, '42P17');
                }
                this._viewExpansionStack.add(viewKey);
                const prevRole = this.authContext ? this.authContext.activeRole : null;
                const savedCteScopes = this._cteScopes;
                // Views resolve relations in their own namespace without seeing caller-scoped CTEs
                this._cteScopes = [];
                if (this.authContext) {
                    // Expand view internals under definer permissions (PostgreSQL view security model)
                    this.authContext.activeRole = rel.view.owner || 'postgres';
                }
                try {
                    const viewQueryAst = parseSql(rel.view.querySql);
                    const alias = node.alias || rel.view.name;
                    return this.bindDerivedTable(viewQueryAst, alias, rel.view.columnAliases || null, context);
                } finally {
                    this._cteScopes = savedCteScopes;
                    if (this.authContext) {
                        this.authContext.activeRole = prevRole;
                    }
                    this._viewExpansionStack.delete(viewKey);
                }
            }
            const { schema, table } = rel;
            if (this.authContext) {
                assertRelationPrivilege(this.authContext.databaseManager, table, this.authContext.activeRole, 'SELECT');
            }
            context.registerTable(node.alias || node.tableName, table, schema);
            return {
                type: 'BoundTable',
                schema,
                table: node.tableName,
                alias: node.alias,
                tableDescriptor: table
            };
        }

        if (node.type === 'TABLE_FUNCTION') {
            const fnName = String(node.functionName || '').toUpperCase();
            const boundArgs = (node.arguments || []).map(a => this.expressionBinder.bindExpression(a, context));
            const alias = node.alias || fnName.toLowerCase();
            const colName = node.columnAliases?.[0] || alias;
            let dataType = 'TEXT';

            if (fnName === 'UNNEST') {
                if (boundArgs.length !== 1) {
                    throw new ValidationError(`unnest takes 1 argument, got ${boundArgs.length}`, '42883');
                }
                const argType = boundArgs[0]?.dataType;
                const elemType = TypeSystem.isArrayType(argType) ? TypeSystem.getArrayElementType(argType) : 'TEXT';
                dataType = (elemType === 'ANY' || elemType === 'UNKNOWN' || elemType === 'NULL') ? 'TEXT' : elemType;
            } else if (fnName === 'GENERATE_SERIES') {
                if (boundArgs.length < 2 || boundArgs.length > 3) {
                    throw new ValidationError(`generate_series takes 2 or 3 arguments, got ${boundArgs.length}`, '42883');
                }
                const t0 = (boundArgs[0]?.dataType || '').toUpperCase();
                const t1 = (boundArgs[1]?.dataType || '').toUpperCase();
                const t2 = (boundArgs[2]?.dataType || '').toUpperCase();
                if (t0 === 'TIMESTAMPTZ' || t1 === 'TIMESTAMPTZ') {
                    if (boundArgs.length < 3) {
                        throw new ValidationError('generate_series(timestamptz, timestamptz, interval) requires a step argument', '42883');
                    }
                    dataType = 'TIMESTAMPTZ';
                } else if (t0 === 'TIMESTAMP' || t1 === 'TIMESTAMP' || t0 === 'DATE' || t1 === 'DATE') {
                    if (boundArgs.length < 3) {
                        throw new ValidationError('generate_series(timestamp, timestamp, interval) requires a step argument', '42883');
                    }
                    dataType = 'TIMESTAMP';
                } else if (t0 === 'NUMERIC' || t1 === 'NUMERIC' || t2 === 'NUMERIC' || t0 === 'DECIMAL' || t1 === 'DECIMAL' || t2 === 'DECIMAL') {
                    dataType = 'NUMERIC';
                } else if (t0 === 'BIGINT' || t1 === 'BIGINT' || t2 === 'BIGINT') {
                    dataType = 'BIGINT';
                } else {
                    dataType = 'INTEGER';
                }
            } else {
                throw new ValidationError(`Unsupported table function: ${fnName}`, '42883');
            }

            const colDescriptors = [new ColumnDescriptor({ name: colName, dataType })];
            const funcTableDesc = new TableDescriptor(alias, colDescriptors, null, '__func__', null, true);
            funcTableDesc.isTableFunction = true;
            context.registerTable(alias, funcTableDesc, '__func__');
            return {
                type: 'BoundTableFunction',
                functionName: fnName,
                args: boundArgs,
                alias,
                columnAliases: node.columnAliases || null,
                tableDescriptor: funcTableDesc
            };
        }

        if (node.type === 'JOIN_CLAUSE') {
            const left = this.bindFrom(node.left, context);
            const right = this.bindFrom(node.right, context);

            let condition = null;
            if (node.condition) {
                if (node.condition.type === 'ON_CONDITION') {
                    condition = this.expressionBinder.bindExpression(node.condition.expression, context, null, 'BOOLEAN');
                    if (!TypeSystem.isBoolean(condition.dataType) && condition.dataType !== 'NULL' && condition.dataType !== 'UNKNOWN') {
                        throw new ValidationError(`JOIN condition must be a boolean expression, but got ${condition.dataType}`, '42804');
                    }
                    if (this.expressionBinder.hasWindowFunctions(condition)) {
                        throw new ValidationError('Window functions are not allowed in JOIN conditions', '42803');
                    }
                } else {
                    condition = node.condition;
                }
            }

            return {
                type: 'BoundJoin',
                left,
                right,
                joinType: node.joinType,
                condition
            };
        }

        return node;
    }

    validateGroupBy(columns, groupBy, having, distinctOn = null) {
        const expressionsToCheck = columns.map(c => c.boundExpression);
        if (having) expressionsToCheck.push(having);
        if (Array.isArray(distinctOn)) {
            expressionsToCheck.push(...distinctOn);
        }

        const groupExpressions = groupBy || [];
        const hasAggs = expressionsToCheck.some(e => this.expressionBinder.hasAggregates(e));

        if (!groupBy && !hasAggs) return;

        expressionsToCheck.forEach(expr => {
            if (!this.isValidGroupByExpression(expr, groupExpressions)) {
                let name = 'Expression';
                if (expr.type === 'BoundColumn') name = `Column '${expr.column}'`;
                throw new ValidationError(`${name} must appear in the GROUP BY clause or be used in an aggregate function`, '42803');
            }
        });
    }

    isValidGroupByExpression(expr, groupExpressions, outerDepth = 0) {
        if (!expr) return true;

        if (outerDepth === 0 || this._hasOnlyOuterColsAtDepth(expr, outerDepth)) {
            if (groupExpressions.some(g => this.expressionBinder.areBoundExpressionsEqual(expr, g))) {
                return true;
            }
        }

        if (expr.type === 'BoundColumn') {
            // Only columns belonging to the GROUP BY query itself (outerLevel === outerDepth)
            // must appear in groupExpressions; inner-table columns and outer constants are valid.
            return (expr.outerLevel || 0) !== outerDepth;
        }

        if (expr.type === 'BoundFunction' && expr.isAggregate && outerDepth === 0) return true;
        if (expr.type === 'BoundLiteral' || expr.type === 'BoundStar' || expr.type === 'BoundParameter') return true;

        if (expr.type === 'BoundBinaryExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.right, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundUnaryExpression') {
            return this.isValidGroupByExpression(expr.right, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundFunction') {
            return expr.args.every(arg => this.isValidGroupByExpression(arg, groupExpressions, outerDepth)) &&
                (!expr.filter || this.isValidGroupByExpression(expr.filter, groupExpressions, outerDepth));
        }
        if (expr.type === 'BoundWindowFunction') {
            return (expr.args || []).every(arg => this.isValidGroupByExpression(arg, groupExpressions, outerDepth)) &&
                (!expr.filter || this.isValidGroupByExpression(expr.filter, groupExpressions, outerDepth)) &&
                (expr.partitionBy || []).every(p => this.isValidGroupByExpression(p, groupExpressions, outerDepth)) &&
                (expr.orderBy || []).every(o => this.isValidGroupByExpression(o.expression, groupExpressions, outerDepth));
        }
        if (expr.type === 'BoundCastExpression') {
            return this.isValidGroupByExpression(expr.expression, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundAtTimeZoneExpression') {
            return this.isValidGroupByExpression(expr.expression, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.timezone, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundCoalesceExpression') {
            return expr.arguments.every(arg => this.isValidGroupByExpression(arg, groupExpressions, outerDepth));
        }
        if (expr.type === 'BoundNullIfExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.right, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundBetweenExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.lowerBound, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.upperBound, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundIsNullExpression' || expr.type === 'BoundIsBooleanTestExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundIsDistinctFromExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.right, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundArrayQuantifiedExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.arrayExpr, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundArrayLiteral') {
            return (expr.elements || []).every(el => this.isValidGroupByExpression(el, groupExpressions, outerDepth));
        }
        if (expr.type === 'BoundSubscriptExpression') {
            return this.isValidGroupByExpression(expr.target, groupExpressions, outerDepth) &&
                this.isValidGroupByExpression(expr.index, groupExpressions, outerDepth);
        }
        if (expr.type === 'BoundInListExpression') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                (expr.values || []).every(v => this.isValidGroupByExpression(v, groupExpressions, outerDepth));
        }
        if (expr.type === 'BoundCaseExpression') {
            return (!expr.baseExpression || this.isValidGroupByExpression(expr.baseExpression, groupExpressions, outerDepth)) &&
                expr.cases.every(c =>
                    this.isValidGroupByExpression(c.condition, groupExpressions, outerDepth) &&
                    this.isValidGroupByExpression(c.result, groupExpressions, outerDepth)
                ) &&
                (!expr.elseResult || this.isValidGroupByExpression(expr.elseResult, groupExpressions, outerDepth));
        }
        if (expr.type === 'BoundScalarSubquery' || expr.type === 'BoundSubqueryExists') {
            return this._isValidSubqueryForGroupBy(expr.subquery, groupExpressions, outerDepth + 1);
        }
        if (expr.type === 'BoundSubqueryIn' || expr.type === 'BoundSubqueryAny' || expr.type === 'BoundSubqueryAll') {
            return this.isValidGroupByExpression(expr.left, groupExpressions, outerDepth) &&
                this._isValidSubqueryForGroupBy(expr.subquery, groupExpressions, outerDepth + 1);
        }

        return false;
    }

    /**
     * Checks that any outer-scope column references inside a subquery (at `outerDepth`)
     * appear in the outer query's GROUP BY expressions.
     * @param {Object} boundNode - BoundSelect or BoundSetOperation node.
     * @param {Array} groupExpressions - Outer query GROUP BY expressions.
     * @param {number} outerDepth - Subquery nesting depth relative to the GROUP BY query.
     * @returns {boolean}
     */
    _isValidSubqueryForGroupBy(boundNode, groupExpressions, outerDepth) {
        if (!boundNode) return true;
        if (boundNode.type === 'BoundSetOperation') {
            return this._isValidSubqueryForGroupBy(boundNode.left, groupExpressions, outerDepth) &&
                this._isValidSubqueryForGroupBy(boundNode.right, groupExpressions, outerDepth);
        }

        const exprs = [
            ...(boundNode.distinctOn || []),
            ...(boundNode.selectList || []).map(s => s.boundExpression),
            boundNode.where,
            ...(boundNode.groupBy || []),
            boundNode.having,
            ...(boundNode.orderBy || []).map(o => o.expression),
            boundNode.limit,
            boundNode.offset
        ].filter(Boolean);

        return exprs.every(e => this.isValidGroupByExpression(e, groupExpressions, outerDepth));
    }

    /**
     * Returns true when `expr` references at least one column at `outerDepth` and none
     * from inner scopes (`outerLevel < outerDepth`), preventing shadowed inner tables
     * from matching outer GROUP BY expressions.
     * @param {Object} expr - Bound expression.
     * @param {number} outerDepth - Target outer scope depth.
     * @returns {boolean}
     */
    _hasOnlyOuterColsAtDepth(expr, outerDepth) {
        let hasAtDepth = false;
        let hasInner = false;

        const visit = (node) => {
            if (!node || typeof node !== 'object' || hasInner) return;
            if (node.type === 'BoundColumn') {
                const lvl = node.outerLevel || 0;
                if (lvl < outerDepth) {
                    hasInner = true;
                } else if (lvl === outerDepth) {
                    hasAtDepth = true;
                }
                return;
            }
            if (node.type === 'BoundSelect' || node.type === 'BoundSetOperation') {
                return;
            }
            for (const val of Object.values(node)) {
                if (Array.isArray(val)) {
                    val.forEach(visit);
                } else if (val && typeof val === 'object') {
                    visit(val);
                }
            }
        };

        visit(expr);
        return hasAtDepth && !hasInner;
    }

    /**
     * Bind a SET_OPERATION node (UNION, INTERSECT, EXCEPT) and any trailing ORDER BY / LIMIT / OFFSET.
     * Validates that both sides produce the same number of columns with compatible types.
     * @param {Object} node - Raw SET_OPERATION AST node.
     * @param {BindingContext|null} [parentContext=null] - Enclosing scope when inside a subquery.
     * @returns {Object} BoundSetOperation node.
     */
    bindSetOperation(node, parentContext = null) {
        if (node.forLock) {
            throw new ValidationError(
                `FOR ${node.forLock.lockMode} is not allowed with UNION/INTERSECT/EXCEPT`,
                '0A000'
            );
        }

        const boundLeft = parentContext ? this.bindSubquerySelect(node.left, parentContext) : this.bind(node.left);
        const boundRight = parentContext ? this.bindSubquerySelect(node.right, parentContext) : this.bind(node.right);

        const branchForLock = boundLeft?.forLock || boundRight?.forLock;
        if (branchForLock) {
            throw new ValidationError(
                `FOR ${branchForLock.lockMode} is not allowed with UNION/INTERSECT/EXCEPT`,
                '0A000'
            );
        }

        const leftColumns = this._getSetOperationColumns(boundLeft);
        const rightColumns = this._getSetOperationColumns(boundRight);

        if (leftColumns.length !== rightColumns.length) {
            throw new ValidationError(
                `Each ${node.operator} query must have the same number of columns`,
                '42601'
            );
        }

        for (let i = 0; i < leftColumns.length; i++) {
            const leftExpr = leftColumns[i].boundExpression;
            const rightExpr = rightColumns[i].boundExpression;
            if (leftExpr?.type === 'BoundParameter' && leftExpr.dataType === 'UNKNOWN' &&
                rightColumns[i].dataType && !['UNKNOWN', 'NULL', 'ANY'].includes(rightColumns[i].dataType)) {
                this.inferParameterType(leftExpr.index, rightColumns[i].dataType);
                leftColumns[i].dataType = leftExpr.dataType;
            } else if (rightExpr?.type === 'BoundParameter' && rightExpr.dataType === 'UNKNOWN' &&
                leftColumns[i].dataType && !['UNKNOWN', 'NULL', 'ANY'].includes(leftColumns[i].dataType)) {
                this.inferParameterType(rightExpr.index, leftColumns[i].dataType);
                rightColumns[i].dataType = rightExpr.dataType;
            }
            const leftType = leftColumns[i].dataType;
            const rightType = rightColumns[i].dataType;
            if (!TypeSystem.isCompatible(leftType, rightType)) {
                throw new ValidationError(
                    `${node.operator} types ${leftType} and ${rightType} cannot be matched`,
                    '42804'
                );
            }
        }

        const boundOrderBy = node.orderBy
            ? this._bindSetOperationOrderBy(node.orderBy, leftColumns)
            : null;

        // Combined set operation LIMIT/OFFSET cannot reference table columns
        const limitContext = new BindingContext(this.catalog);
        const { boundLimit, boundOffset } = this._bindLimitOffset(node.limit, node.offset, limitContext);
        const boundOuterModifiers = this._bindOuterModifiers(node.outerModifiers, leftColumns);

        return {
            type: 'BoundSetOperation',
            operator: node.operator,
            all: node.all,
            left: boundLeft,
            right: boundRight,
            selectList: leftColumns,
            orderBy: boundOrderBy,
            limit: boundLimit,
            offset: boundOffset,
            ...(boundOuterModifiers ? { outerModifiers: boundOuterModifiers } : {})
        };
    }

    /**
     * Bind outer modifier clauses attached to a parenthesized query that already had inner clauses.
     * @param {Array<Object>|undefined} outerModifiers - Raw outer modifier objects.
     * @param {Array<Object>} outputColumns - Output column list from the query.
     * @returns {Array<Object>|null} Bound outer modifiers or null.
     */
    _bindOuterModifiers(outerModifiers, outputColumns) {
        if (!outerModifiers || outerModifiers.length === 0) {
            return null;
        }
        const limitContext = new BindingContext(this.catalog);
        return outerModifiers.map(mod => {
            const orderBy = mod.orderBy ? this._bindSetOperationOrderBy(mod.orderBy, outputColumns) : null;
            const { boundLimit: limit, boundOffset: offset } = this._bindLimitOffset(mod.limit, mod.offset, limitContext);
            return { orderBy, limit, offset };
        });
    }

    /**
     * Bind LIMIT and OFFSET expressions, validating numeric types and rejecting negative constants.
     * @param {Object|null} limitNode - Raw LIMIT expression AST.
     * @param {Object|null} offsetNode - Raw OFFSET expression AST.
     * @param {BindingContext} context - Binding scope.
     * @returns {{ boundLimit: Object|null, boundOffset: Object|null }}
     */
    _bindLimitOffset(limitNode, offsetNode, context) {
        let boundLimit = null;
        if (limitNode) {
            boundLimit = this.expressionBinder.bindExpression(limitNode, context, null, 'INTEGER');
            if (this.expressionBinder.hasWindowFunctions(boundLimit)) {
                throw new ValidationError('argument of LIMIT must not contain window functions', '42803');
            }
            if (!TypeSystem.isNumeric(boundLimit.dataType) && boundLimit.dataType !== 'NULL') {
                throw new ValidationError(`LIMIT must be an integer, but got ${boundLimit.dataType}`, '42804');
            }
            if (this._isNegativeConstant(boundLimit)) {
                throw new ValidationError('LIMIT must not be negative', '2201W');
            }
        }

        let boundOffset = null;
        if (offsetNode) {
            boundOffset = this.expressionBinder.bindExpression(offsetNode, context, null, 'INTEGER');
            if (this.expressionBinder.hasWindowFunctions(boundOffset)) {
                throw new ValidationError('argument of OFFSET must not contain window functions', '42803');
            }
            if (!TypeSystem.isNumeric(boundOffset.dataType) && boundOffset.dataType !== 'NULL') {
                throw new ValidationError(`OFFSET must be an integer, but got ${boundOffset.dataType}`, '42804');
            }
            if (this._isNegativeConstant(boundOffset)) {
                throw new ValidationError('OFFSET must not be negative', '2201X');
            }
        }

        return { boundLimit, boundOffset };
    }

    /**
     * Returns true if a bound expression is an obvious negative numeric constant.
     * @param {Object} expr - Bound expression node.
     * @returns {boolean}
     */
    _isNegativeConstant(expr) {
        if (!expr) return false;
        if (expr.type === 'BoundLiteral') {
            if (typeof expr.value === 'number') return expr.value < 0;
            if (typeof expr.value === 'bigint') return expr.value < 0n;
            if (typeof expr.value === 'string' && (expr.dataType === 'NUMERIC' || expr.dataType === 'DECIMAL')) {
                return Number(expr.value) < 0;
            }
        }
        if (expr.type === 'BoundUnaryExpression' && (expr.operator === '-' || expr.operator === 'MINUS')) {
            if (expr.right?.type === 'BoundLiteral') {
                if (typeof expr.right.value === 'number') return expr.right.value > 0;
                if (typeof expr.right.value === 'bigint') return expr.right.value > 0n;
                if (typeof expr.right.value === 'string' && (expr.right.dataType === 'NUMERIC' || expr.right.dataType === 'DECIMAL')) {
                    return Number(expr.right.value) > 0;
                }
            }
        }
        return false;
    }

    /**
     * Bind ORDER BY clauses on a set operation against the leftmost SELECT's output columns.
     * Supports 1-based ordinal positions and output column names/aliases.
     * @param {Object|Array} orderByNode - Raw ORDER_BY_CLAUSE AST or items array.
     * @param {Array<Object>} outputColumns - Output columns from the leftmost SELECT.
     * @returns {Array<{ columnIndex: number, expression: Object, direction: string }>}
     */
    _bindSetOperationOrderBy(orderByNode, outputColumns) {
        const orderItems = orderByNode.type === 'ORDER_BY_CLAUSE' ? orderByNode.orderByExpressions : orderByNode;
        return orderItems.map(item => {
            const expr = item.expression;
            const direction = (item.direction || item.order || 'ASC').toUpperCase();
            const nullsOrder = item.nullsOrder
                ? item.nullsOrder.toUpperCase()
                : (direction === 'DESC' ? 'FIRST' : 'LAST');

            if (expr.type === 'LITERAL' && expr.dataType === 'NUMBER') {
                const pos = expr.value;
                if (!Number.isInteger(pos) || pos < 1 || pos > outputColumns.length) {
                    throw new ValidationError(`ORDER BY position ${pos} is not in select list`, '42P10');
                }
                return {
                    columnIndex: pos - 1,
                    expression: {
                        type: 'BoundLiteral',
                        dataType: 'INTEGER',
                        value: pos
                    },
                    direction,
                    nullsOrder
                };
            }

            if (
                expr.type === 'UNARY_EXPRESSION' &&
                expr.operator === 'MINUS' &&
                expr.right?.type === 'LITERAL' &&
                expr.right?.dataType === 'NUMBER'
            ) {
                throw new ValidationError(`ORDER BY position -${expr.right.value} is not in select list`, '42P10');
            }

            if (expr.type === 'IDENTIFIER') {
                const targetName = expr.value.toLowerCase();
                const matches = [];
                for (let i = 0; i < outputColumns.length; i++) {
                    if (this._getOutputColumnName(outputColumns[i]) === targetName) {
                        matches.push(i);
                    }
                }
                if (matches.length === 0) {
                    throw new ValidationError(`Unknown column: ${expr.value}`, '42703');
                }
                if (matches.length > 1) {
                    throw new ValidationError(`ORDER BY '${expr.value}' is ambiguous`, '42702');
                }
                const columnIndex = matches[0];
                return {
                    columnIndex,
                    expression: outputColumns[columnIndex].boundExpression || {
                        type: 'BoundColumn',
                        column: expr.value,
                        table: null,
                        schema: null,
                        dataType: outputColumns[columnIndex].dataType
                    },
                    direction,
                    nullsOrder
                };
            }

            throw new ValidationError('ORDER BY on set operation can only reference output column names or positions', '0A000');
        });
    }

    /**
     * Extracts the lowercase output column name or alias for a select list entry.
     * @param {Object} col - Select list entry with alias and/or boundExpression.
     * @returns {string|null}
     */
    _getOutputColumnName(col) {
        if (col.alias) {
            const alias = typeof col.alias === 'object' ? col.alias.value : col.alias;
            return alias.toLowerCase();
        }
        const expr = col.boundExpression;
        if (!expr) return null;
        if (expr.type === 'BoundColumn') {
            return expr.column.toLowerCase();
        }
        if (expr.type === 'BoundFunction' || expr.type === 'BoundWindowFunction') {
            return expr.name.toLowerCase();
        }
        return null;
    }

    /**
     * Extracts the effective select list from a bound node for set operation validation.
     * @param {Object} boundNode - A BoundSelect or BoundSetOperation node.
     * @returns {Array} Array of objects with at least a dataType property.
     */
    _getSetOperationColumns(boundNode) {
        if (boundNode.type === 'BoundSelect') {
            return boundNode.selectList.map(s => ({
                dataType: s.boundExpression?.dataType || 'UNKNOWN',
                alias: s.alias,
                boundExpression: s.boundExpression
            }));
        }
        if (boundNode.type === 'BoundSetOperation') {
            return this._getSetOperationColumns(boundNode.left);
        }
        return [];
    }
}
