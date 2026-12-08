
import ValidationError from '../../execution-engine/errors/ValidationError.js';
import { EnumValue, compareValues } from '../../execution-engine/ValueUtils.js';
import { resolveParameterValue } from '../../execution-engine/ParameterUtils.js';
import { AGGREGATE_FUNCTION_NAMES } from '../../execution-engine/AggregateUtils.js';
import * as TypeSystem from './TypeSystem.js';

const RANKING_WINDOW_FUNCTIONS = new Set(['ROW_NUMBER', 'RANK', 'DENSE_RANK', 'NTILE']);
const NAVIGATION_WINDOW_FUNCTIONS = new Set(['LAG', 'LEAD', 'FIRST_VALUE', 'LAST_VALUE', 'NTH_VALUE']);
const AGGREGATE_WINDOW_FUNCTIONS = new Set(['COUNT', 'SUM', 'AVG', 'MIN', 'MAX']);
const WINDOW_ONLY_FUNCTIONS = new Set([...RANKING_WINDOW_FUNCTIONS, ...NAVIGATION_WINDOW_FUNCTIONS]);

export const MAX_EXPRESSION_DEPTH = 512;

/**
 * ExpressionBinder transforms AST expressions into BoundNodes.
 */
export class ExpressionBinder {
    /**
     * @param {import('./Binder.js').Binder} binder - Parent binder for subquery delegation.
     */
    constructor(binder) {
        this.binder = binder;
        this._windowDefStack = [];
        this._depth = 0;
    }

    /**
     * Executes `fn` with a query-scoped `Map<string, Object>` of named `WINDOW w AS (...)` definitions active.
     * Isolates nested subqueries from outer SELECT window definitions.
     * @param {Map<string, Object>|null} windowDefs
     * @param {Function} fn
     * @returns {*}
     */
    withWindowDefs(windowDefs, fn) {
        this._windowDefStack.push(windowDefs || null);
        try {
            return fn();
        } finally {
            this._windowDefStack.pop();
        }
    }

    /**
     * Returns the active named window map for the innermost SELECT block, or null.
     * @returns {Map<string, Object>|null}
     */
    _activeWindowDefs() {
        return this._windowDefStack.length > 0
            ? this._windowDefStack[this._windowDefStack.length - 1]
            : null;
    }
    /**
     * Checks whether a bound data type is concrete enough to infer a parameter's type.
     * @param {string|null|undefined} dataType
     * @returns {boolean}
     */
    _isConcreteType(dataType) {
        return Boolean(dataType && dataType !== 'UNKNOWN' && dataType !== 'NULL' && dataType !== 'ANY');
    }

    /**
     * Resolves a user-defined enum type descriptor from the binder's catalog and search path.
     * @param {string|null|undefined} typeName - Raw or canonical type name
     * @returns {Object|null}
     */
    _resolveEnumType(typeName) {
        if (!typeName || TypeSystem.isBuiltinType(typeName)) return null;
        return this.binder.catalog?.resolveEnumType?.(typeName, this.binder.searchPath) ?? null;
    }

    /**
     * Coerces an untyped SQL string literal to match a sibling temporal or extended
     * core type (UUID, BYTEA, JSON/JSONB, ENUM, or ARRAY), without coercing typed text columns.
     * @param {Object} node - Bound operand expression node
     * @param {string|null|undefined} targetType - Sibling SQL type
     */
    _coerceUntypedStringLiteral(node, targetType) {
        if (!node || node.type !== 'BoundLiteral' || node.dataType !== 'STRING' || !targetType) {
            return;
        }
        const enumRec = this._resolveEnumType(targetType);
        if (enumRec && !TypeSystem.isArrayType(targetType)) {
            const idx = enumRec.labels.indexOf(node.value);
            if (idx === -1) {
                throw new ValidationError(`invalid input value for enum ${enumRec.typeName}: "${node.value}"`, '22P02');
            }
            node.dataType = enumRec.typeName;
            node.value = new EnumValue(node.value, idx + 1, enumRec.typeName, enumRec.oid ?? null);
            return;
        }
        if (
            TypeSystem.isTemporal(targetType) ||
            TypeSystem.isUuid(targetType) ||
            TypeSystem.isBytea(targetType) ||
            TypeSystem.isJson(targetType) ||
            TypeSystem.isArrayType(targetType)
        ) {
            node.dataType = targetType.toUpperCase();
        }
    }

    /**
     * Checks whether a bound expression carries fixed-width CHAR(n) length metadata.
     * @param {Object|null|undefined} node - Bound expression node.
     * @returns {boolean}
     */
    _isFixedCharNode(node) {
        return Boolean(
            node &&
            ['CHAR', 'CHARACTER', 'BPCHAR'].includes(node.dataType?.toUpperCase()) &&
            Number.isInteger(node.maxLength) &&
            node.maxLength > 0
        );
    }

    /**
     * Coerces an untyped string literal ('STRING') to space-padded CHAR(n) width when
     * compared directly against a CHAR(n) expression. Typed VARCHAR/TEXT nodes are not coerced.
     * @param {Object} node - Candidate BoundLiteral operand.
     * @param {Object} charNode - Fixed-width CHAR(n) sibling node.
     */
    _coerceUntypedStringLiteralForChar(node, charNode) {
        if (
            node &&
            node.type === 'BoundLiteral' &&
            node.dataType === 'STRING' &&
            typeof node.value === 'string' &&
            this._isFixedCharNode(charNode)
        ) {
            const trimmed = node.value.replace(/ +$/, '');
            if (trimmed.length <= charNode.maxLength) {
                node.value = trimmed.padEnd(charNode.maxLength, ' ');
                node.dataType = 'CHAR';
            }
        }
    }

    /**
     * Bind an AST expression to a bound representation while enforcing a strict nesting ceiling.
     * @param {Object} expr - AST expression node.
     * @param {import('./BindingContext.js').BindingContext} context - Scope context.
     * @param {Map} [aliases] - Optional select aliases for resolution.
     * @param {string|null} [expectedType=null] - Optional contextual SQL type hint for parameter inference.
     * @returns {Object} BoundExpression.
     */
    bindExpression(expr, context, aliases = null, expectedType = null) {
        if (!expr) return null;
        this._depth += 1;
        if (this._depth > MAX_EXPRESSION_DEPTH) {
            this._depth -= 1;
            throw new ValidationError(
                `Expression exceeds maximum nesting depth (${MAX_EXPRESSION_DEPTH})`,
                '54001'
            );
        }
        try {
            return this._bindExpressionInner(expr, context, aliases, expectedType);
        } finally {
            this._depth -= 1;
        }
    }

    _bindExpressionInner(expr, context, aliases = null, expectedType = null) {

        if (expr.type === 'ASTERISK' || (expr.type === 'SELECT_EXPRESSION' && expr.expression.type === 'ASTERISK')) {
            return { type: 'BoundStar', dataType: 'NULL' };
        }

        if (expr.type === 'SELECT_EXPRESSION') {
            return this.bindExpression(expr.expression, context, aliases, expectedType);
        }

        if (expr.type === 'PARAMETER') {
            if (!Number.isInteger(expr.index) || expr.index < 1) {
                throw new ValidationError(`There is no parameter $${expr.index}`, '42P02');
            }
            const node = {
                type: 'BoundParameter',
                index: expr.index,
                dataType: 'UNKNOWN'
            };
            const existing = this.binder.registerParameter(expr.index, node);
            if (existing === 'UNKNOWN' && this._isConcreteType(expectedType)) {
                this.binder.inferParameterType(expr.index, expectedType);
            }
            return node;
        }

        if (expr.type === 'LITERAL') {
            const val = expr.value;
            let type = expr.dataType;
            if (typeof val === 'bigint') type = 'BIGINT';
            else if (type === 'NUMBER') type = 'INTEGER';

            return {
                type: 'BoundLiteral',
                dataType: type,
                value: val
            };
        }

        if (expr.type === 'TYPED_LITERAL') {
            return {
                type: 'BoundLiteral',
                dataType: expr.dataType,
                value: expr.value
            };
        }

        if (expr.type === 'IDENTIFIER') {
            if (aliases && aliases.has(expr.value.toLowerCase())) {
                return aliases.get(expr.value.toLowerCase());
            }

            const { table, column, alias, schema, outerLevel } = context.resolveColumn(expr.value);
            return {
                type: 'BoundColumn',
                column: column.name,
                table: alias || table.name,
                schema,
                dataType: column.dataType,
                ...(column.maxLength != null ? { maxLength: column.maxLength } : {}),
                ...(column.precision != null ? { precision: column.precision } : {}),
                ...(column.scale != null ? { scale: column.scale } : {}),
                ...(outerLevel > 0 ? { outerLevel } : {})
            };
        }

        if (expr.type === 'SCOPED_IDENTIFIER') {
            const { table, column, alias, schema, outerLevel } = context.resolveColumn(expr.attribute, expr.table, expr.schema || null);
            return {
                type: 'BoundColumn',
                column: column.name,
                table: alias || table.name,
                schema,
                dataType: column.dataType,
                ...(column.maxLength != null ? { maxLength: column.maxLength } : {}),
                ...(column.precision != null ? { precision: column.precision } : {}),
                ...(column.scale != null ? { scale: column.scale } : {}),
                ...(outerLevel > 0 ? { outerLevel } : {})
            };
        }

        if (expr.type === 'BINARY_EXPRESSION') {
            return this.bindBinaryExpression(expr, context, aliases, expectedType);
        }

        if (expr.type === 'UNARY_EXPRESSION') {
            return this.bindUnaryExpression(expr, context, aliases, expectedType);
        }

        if (expr.type === 'FUNCTION_CALL') {
            return this.bindFunctionCall(expr, context, aliases, expectedType);
        }

        if (expr.type === 'WINDOW_FUNCTION_EXPRESSION') {
            return this.bindWindowFunction(expr, context, aliases, expectedType);
        }

        if (expr.type === 'BETWEEN_EXPRESSION') {
            return this.bindBetweenExpression(expr, context, aliases);
        }

        if (expr.type === 'IS_NULL_EXPRESSION') {
            return this.bindIsNullExpression(expr, context, aliases);
        }

        if (expr.type === 'IS_DISTINCT_FROM_EXPRESSION') {
            return this.bindIsDistinctFromExpression(expr, context, aliases);
        }

        if (expr.type === 'IS_BOOLEAN_TEST_EXPRESSION') {
            return this.bindIsBooleanTestExpression(expr, context, aliases);
        }

        if (expr.type === 'ARRAY_QUANTIFIED_EXPRESSION') {
            return this.bindArrayQuantifiedExpression(expr, context, aliases);
        }

        if (expr.type === 'CASE_EXPRESSION') {
            return this.bindCaseExpression(expr, context, aliases, expectedType);
        }

        if (expr.type === 'SUBQUERY_EXISTS') {
            return this.bindSubqueryExists(expr, context);
        }

        if (expr.type === 'SCALAR_SUBQUERY') {
            return this.bindScalarSubquery(expr, context);
        }

        if (expr.type === 'SUBQUERY_IN') {
            return this.bindSubqueryIn(expr, context, aliases);
        }

        if (expr.type === 'IN_LIST_EXPRESSION') {
            const left = this.bindExpression(expr.left, context, aliases);
            const leftHint = this._isConcreteType(left.dataType) ? left.dataType : null;
            const values = expr.values.map(v => {
                const boundVal = this.bindExpression(v, context, aliases, leftHint);
                return boundVal;
            });
            const operands = [left, ...values];
            const firstTemporal = operands.find(o => TypeSystem.isTemporal(o.dataType));
            if (firstTemporal) {
                for (const o of operands) {
                    this._coerceUntypedStringLiteral(o, firstTemporal.dataType);
                }
            }
            const firstEnum = operands.find(o => TypeSystem.isEnumTypeName(o.dataType));
            if (firstEnum) {
                for (const o of operands) {
                    this._coerceUntypedStringLiteral(o, firstEnum.dataType);
                }
            }
            const firstChar = operands.find(o => this._isFixedCharNode(o));
            if (firstChar) {
                for (const o of operands) {
                    this._coerceUntypedStringLiteralForChar(o, firstChar);
                }
            }
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType)) {
                const firstConcrete = values.find(v => this._isConcreteType(v.dataType));
                if (firstConcrete) {
                    this.binder.inferParameterType(left.index, firstConcrete.dataType);
                }
            }
            for (const boundVal of values) {
                if (boundVal.type === 'BoundParameter' && !this._isConcreteType(boundVal.dataType) && this._isConcreteType(left.dataType)) {
                    this.binder.inferParameterType(boundVal.index, left.dataType);
                }
                if (
                    !TypeSystem.isCompatible(left.dataType, boundVal.dataType) &&
                    !TypeSystem.isComparableTemporalPair(left.dataType, boundVal.dataType)
                ) {
                    throw new ValidationError(`IN list type mismatch: ${left.dataType} and ${boundVal.dataType}`, '42804');
                }
            }
            return {
                type: 'BoundInListExpression',
                left,
                values,
                negated: Boolean(expr.negated),
                dataType: 'BOOLEAN'
            };
        }

        if (expr.type === 'SUBQUERY_ANY') {
            return this.bindSubqueryAny(expr, context, aliases);
        }

        if (expr.type === 'SUBQUERY_ALL') {
            return this.bindSubqueryAll(expr, context, aliases);
        }

        if (expr.type === 'CAST_EXPRESSION') {
            return this.bindCastExpression(expr, context, aliases);
        }

        if (expr.type === 'ARRAY_LITERAL') {
            return this.bindArrayLiteral(expr, context, aliases, expectedType);
        }

        if (expr.type === 'SUBSCRIPT_EXPRESSION') {
            return this.bindSubscriptExpression(expr, context, aliases);
        }

        if (expr.type === 'COALESCE_EXPRESSION') {
            return this.bindCoalesceExpression(expr, context, aliases, expectedType);
        }

        if (expr.type === 'NULLIF_EXPRESSION') {
            return this.bindNullIfExpression(expr, context, aliases, expectedType);
        }

        if (expr.type === 'AT_TIME_ZONE_EXPRESSION') {
            return this.bindAtTimeZoneExpression(expr, context, aliases);
        }

        return expr;
    }

    /**
     * Binds `expr AT TIME ZONE tz`, inferring `TIMESTAMPTZ` or `TIMESTAMP` from operand type.
     * @param {Object} expr - AST node with type `AT_TIME_ZONE_EXPRESSION`
     * @param {import('./BindingContext.js').BindingContext} context - Scope context
     * @param {Map} [aliases] - Optional select aliases
     * @returns {Object} BoundAtTimeZoneExpression node
     */
    bindAtTimeZoneExpression(expr, context, aliases) {
        const boundExpr = this.bindExpression(expr.expression, context, aliases);
        const boundTz = this.bindExpression(expr.timezone, context, aliases, 'TEXT');

        if (boundExpr.type === 'BoundParameter' && !this._isConcreteType(boundExpr.dataType)) {
            boundExpr.dataType = 'TIMESTAMPTZ';
        }
        if (boundTz.type === 'BoundParameter' && !this._isConcreteType(boundTz.dataType)) {
            boundTz.dataType = 'TEXT';
        }
        if (this._isConcreteType(boundTz.dataType) && !TypeSystem.isText(boundTz.dataType)) {
            throw new ValidationError(`AT TIME ZONE timezone argument must be text, got ${boundTz.dataType}`, '42883');
        }

        const resultType = TypeSystem.resolveAtTimeZoneType(boundExpr.dataType);
        if (!resultType) {
            throw new ValidationError(`AT TIME ZONE cannot be applied to type ${boundExpr.dataType}`, '42883');
        }

        return {
            type: 'BoundAtTimeZoneExpression',
            expression: boundExpr,
            timezone: boundTz,
            dataType: resultType
        };
    }

    bindBinaryExpression(expr, context, aliases, expectedType = null) {
        const comparisonOps = [
            '=', '<>', '<', '>', '<=', '>=',
            'EQUAL', 'NOT_EQUAL', 'LESS_THAN', 'MORE_THAN', 'LESS_THAN_OR_EQUAL', 'GREATER_THAN_OR_EQUAL'
        ];
        const patternOps = [
            'LIKE', 'ILIKE',
            '~', '!~', '~*', '!~*',
            'REGEX_MATCH', 'REGEX_NOT_MATCH', 'REGEX_IMATCH', 'REGEX_NOT_IMATCH'
        ];
        const containmentOps = ['@>', '<@', '?', '?|', '?&'];
        const jsonExtractOps = ['->', '#>'];
        const jsonExtractTextOps = ['->>', '#>>'];
        const booleanOps = [...comparisonOps, ...patternOps, ...containmentOps];
        const numericOps = ['+', '-', '*', '/', 'PLUS', 'MINUS', 'MULTIPLY', 'DIVIDE', 'ASTERISK', 'SLASH'];
        const logicalOps = ['AND', 'OR'];
        const isConcatOp = expr.operator === '||' || expr.operator === 'CONCAT';
        const isJsonExtractOp = jsonExtractOps.includes(expr.operator) || jsonExtractTextOps.includes(expr.operator);

        const operandHint = logicalOps.includes(expr.operator)
            ? 'BOOLEAN'
            : (patternOps.includes(expr.operator) ? 'TEXT' : null);

        const left = this.bindExpression(expr.left, context, aliases, operandHint);
        const rightHint = isConcatOp && TypeSystem.isArrayType(left.dataType)
            ? TypeSystem.getArrayElementType(left.dataType)
            : (['#>', '#>>', '?|', '?&'].includes(expr.operator) ? 'TEXT[]' : (expr.operator === '?' ? 'TEXT' : operandHint));
        const right = this.bindExpression(expr.right, context, aliases, rightHint);

        const isAdditiveOp = ['+', '-', 'PLUS', 'MINUS'].includes(expr.operator);
        const hasTemporalOperand = TypeSystem.isTemporal(left.dataType) || TypeSystem.isTemporal(right.dataType);

        // Propagate concrete operand types to unconstrained sibling parameters
        if (isJsonExtractOp) {
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType)) {
                this.binder.inferParameterType(left.index, 'JSONB');
            }
            if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType)) {
                const pathType = (expr.operator === '#>' || expr.operator === '#>>') ? 'TEXT[]' : 'TEXT';
                this.binder.inferParameterType(right.index, pathType);
            }
        } else if (containmentOps.includes(expr.operator)) {
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType)) {
                this.binder.inferParameterType(left.index, this._isConcreteType(right.dataType) ? right.dataType : 'JSONB');
            }
            if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType)) {
                const rType = ['?|', '?&'].includes(expr.operator)
                    ? 'TEXT[]'
                    : (expr.operator === '?' ? 'TEXT' : (this._isConcreteType(left.dataType) ? left.dataType : 'JSONB'));
                this.binder.inferParameterType(right.index, rType);
            }
        } else if (isConcatOp) {
            const leftIsArr = TypeSystem.isArrayType(left.dataType);
            const rightIsArr = TypeSystem.isArrayType(right.dataType);
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType)) {
                this.binder.inferParameterType(
                    left.index,
                    rightIsArr ? right.dataType : (TypeSystem.isJson(right.dataType) ? right.dataType : 'TEXT')
                );
            }
            if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType)) {
                this.binder.inferParameterType(
                    right.index,
                    leftIsArr ? TypeSystem.getArrayElementType(left.dataType) : (TypeSystem.isJson(left.dataType) ? left.dataType : 'TEXT')
                );
            }
        } else if (comparisonOps.includes(expr.operator)) {
            const isLiteralCoercibleTarget = (dt) =>
                TypeSystem.isTemporal(dt) ||
                TypeSystem.isUuid(dt) ||
                TypeSystem.isBytea(dt) ||
                TypeSystem.isJson(dt) ||
                TypeSystem.isEnumTypeName(dt) ||
                TypeSystem.isArrayType(dt);
            if (isLiteralCoercibleTarget(left.dataType)) {
                this._coerceUntypedStringLiteral(right, left.dataType);
            } else if (isLiteralCoercibleTarget(right.dataType)) {
                this._coerceUntypedStringLiteral(left, right.dataType);
            } else if (this._isFixedCharNode(left)) {
                this._coerceUntypedStringLiteralForChar(right, left);
            } else if (this._isFixedCharNode(right)) {
                this._coerceUntypedStringLiteralForChar(left, right);
            }
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType) && this._isConcreteType(right.dataType)) {
                this.binder.inferParameterType(left.index, right.dataType);
            } else if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType) && this._isConcreteType(left.dataType)) {
                this.binder.inferParameterType(right.index, left.dataType);
            }
        } else if (isAdditiveOp && hasTemporalOperand) {
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType)) {
                if (expectedType && TypeSystem.isTemporal(expectedType)) {
                    this.binder.inferParameterType(left.index, expectedType);
                }
            }
            if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType)) {
                if (left.dataType?.toUpperCase() === 'DATE' && expectedType?.toUpperCase() === 'DATE') {
                    this.binder.inferParameterType(right.index, 'INTEGER');
                } else if (TypeSystem.isTemporal(left.dataType)) {
                    this.binder.inferParameterType(right.index, 'INTERVAL');
                }
            }
        } else if (numericOps.includes(expr.operator)) {
            const numericFallback = TypeSystem.isNumeric(expectedType) ? expectedType : 'NUMERIC';
            if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType)) {
                this.binder.inferParameterType(left.index, TypeSystem.isNumeric(right.dataType) ? right.dataType : numericFallback);
            }
            if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType)) {
                this.binder.inferParameterType(right.index, TypeSystem.isNumeric(left.dataType) ? left.dataType : numericFallback);
            }
        }

        let dataType = 'UNKNOWN';

        if (isJsonExtractOp) {
            const leftUpper = left.dataType?.toUpperCase() || 'UNKNOWN';
            if (!TypeSystem.isJson(leftUpper) && !['UNKNOWN', 'NULL', 'ANY', 'STRING', 'TEXT'].includes(leftUpper)) {
                throw new ValidationError(`operator does not exist: ${left.dataType} ${expr.operator} ${right.dataType}`, '42883');
            }
            if (jsonExtractTextOps.includes(expr.operator)) {
                dataType = 'TEXT';
            } else {
                dataType = leftUpper === 'JSON' ? 'JSON' : 'JSONB';
            }
        } else if (isConcatOp) {
            if (TypeSystem.isArrayType(left.dataType) && TypeSystem.isArrayType(right.dataType)) {
                dataType = TypeSystem.getArrayElementType(left.dataType) !== 'ANY'
                    ? left.dataType.toUpperCase()
                    : right.dataType.toUpperCase();
            } else if (TypeSystem.isArrayType(left.dataType)) {
                dataType = left.dataType.toUpperCase();
            } else if (TypeSystem.isArrayType(right.dataType)) {
                dataType = right.dataType.toUpperCase();
            } else if (left.dataType?.toUpperCase() === 'JSONB' || right.dataType?.toUpperCase() === 'JSONB') {
                dataType = 'JSONB';
            } else {
                dataType = 'TEXT';
            }
        } else if (logicalOps.includes(expr.operator)) {
            if (!TypeSystem.isBoolean(left.dataType) && left.dataType !== 'NULL' && left.dataType !== 'UNKNOWN') {
                throw new ValidationError(`Invalid operand type for ${expr.operator}: ${left.dataType}. Must be BOOLEAN.`, '42804');
            }
            if (!TypeSystem.isBoolean(right.dataType) && right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN') {
                throw new ValidationError(`Invalid operand type for ${expr.operator}: ${right.dataType}. Must be BOOLEAN.`, '42804');
            }
            dataType = 'BOOLEAN';
        } else if (isAdditiveOp && (TypeSystem.isTemporal(left.dataType) || TypeSystem.isTemporal(right.dataType))) {
            const temporalResultType = TypeSystem.resolveTemporalArithmeticType(expr.operator, left.dataType, right.dataType);
            if (!temporalResultType) {
                throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType} and ${right.dataType}`, '42804');
            }
            dataType = temporalResultType;
        } else if (numericOps.includes(expr.operator)) {
            if (!TypeSystem.isNumeric(left.dataType) || !TypeSystem.isNumeric(right.dataType)) {
                if ((left.dataType !== 'NULL' && left.dataType !== 'UNKNOWN') &&
                    (right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN')) {
                    throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType} and ${right.dataType}. Both must be numeric.`, '42804');
                }
            }
            dataType = this.promoteNumericTypes(left.dataType, right.dataType);
        } else if (booleanOps.includes(expr.operator)) {
            if (left.dataType === 'UNKNOWN' || right.dataType === 'UNKNOWN' || left.dataType === 'NULL' || right.dataType === 'NULL') {
                dataType = 'BOOLEAN';
            } else if (TypeSystem.isNumeric(left.dataType) && TypeSystem.isNumeric(right.dataType)) {
                dataType = 'BOOLEAN';
            } else if (TypeSystem.isBoolean(left.dataType) && TypeSystem.isBoolean(right.dataType)) {
                dataType = 'BOOLEAN';
            } else if (TypeSystem.isText(left.dataType) && TypeSystem.isText(right.dataType)) {
                dataType = 'BOOLEAN';
            } else if (TypeSystem.isTemporal(left.dataType) && TypeSystem.isTemporal(right.dataType)) {
                if (!TypeSystem.isComparableTemporalPair(left.dataType, right.dataType)) {
                    throw new ValidationError(`Cannot compare ${left.dataType} with ${right.dataType}`, '42804');
                }
                dataType = 'BOOLEAN';
            } else if (left.dataType?.toLowerCase() === right.dataType?.toLowerCase()) {
                dataType = 'BOOLEAN';
            } else if (TypeSystem.isJson(left.dataType) && TypeSystem.isJson(right.dataType)) {
                dataType = 'BOOLEAN';
            } else if (
                TypeSystem.isArrayType(left.dataType) &&
                TypeSystem.isArrayType(right.dataType) &&
                (TypeSystem.isCompatible(left.dataType, right.dataType) || TypeSystem.isCompatible(right.dataType, left.dataType))
            ) {
                dataType = 'BOOLEAN';
            } else if (containmentOps.includes(expr.operator)) {
                dataType = 'BOOLEAN';
            } else {
                throw new ValidationError(`Invalid operand types for ${expr.operator}: ${left.dataType} and ${right.dataType}`, '42804');
            }
        }

        return {
            type: 'BoundBinaryExpression',
            operator: expr.operator,
            left,
            right,
            dataType
        };
    }

    bindUnaryExpression(expr, context, aliases, expectedType = null) {
        let operandHint = null;
        if (expr.operator === 'NOT') {
            operandHint = 'BOOLEAN';
        } else if (['-', '+', 'MINUS', 'PLUS'].includes(expr.operator)) {
            operandHint = TypeSystem.isNumeric(expectedType) ? expectedType : 'NUMERIC';
        }

        const right = this.bindExpression(expr.right, context, aliases, operandHint);
        let dataType = right.dataType;

        if (expr.operator === 'NOT') {
            if (!TypeSystem.isBoolean(right.dataType) && right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN') {
                throw new ValidationError(`Invalid operand type for NOT: ${right.dataType}. Must be BOOLEAN.`, '42804');
            }
            dataType = 'BOOLEAN';
        } else if (['-', '+', 'MINUS', 'PLUS'].includes(expr.operator)) {
            if (!TypeSystem.isNumeric(right.dataType) && right.dataType !== 'NULL' && right.dataType !== 'UNKNOWN') {
                throw new ValidationError(`Invalid operand type for unary ${expr.operator}: ${right.dataType}. Must be numeric.`, '42804');
            }
        }

        return {
            type: 'BoundUnaryExpression',
            operator: expr.operator,
            right,
            dataType
        };
    }

    bindFunctionCall(expr, context, aliases, expectedType = null) {
        const funcName = expr.functionName.toUpperCase();
        const args = expr.arguments.map((arg, idx) => {
            let argHint = null;
            if ([
                'ABS', 'SUM', 'AVG', 'STDDEV', 'STDDEV_SAMP', 'STDDEV_POP',
                'VARIANCE', 'VAR_SAMP', 'VAR_POP',
                'CEIL', 'CEILING', 'FLOOR', 'SQRT', 'SIGN', 'LN', 'LOG', 'POWER', 'POW', 'SLEEP', 'PG_SLEEP'
            ].includes(funcName)) {
                argHint = TypeSystem.isNumeric(expectedType) ? expectedType : 'NUMERIC';
            } else if (['ROUND', 'TRUNC', 'TRUNCATE'].includes(funcName)) {
                argHint = idx === 0 ? 'NUMERIC' : 'INTEGER';
            } else if (['BOOL_AND', 'EVERY', 'BOOL_OR'].includes(funcName)) {
                argHint = 'BOOLEAN';
            } else if (funcName === 'STRING_AGG') {
                argHint = 'TEXT';
            } else if (funcName === 'JSON_OBJECT_AGG' || funcName === 'JSONB_OBJECT_AGG') {
                argHint = idx === 0 ? 'TEXT' : null;
            } else if ([
                'ASCII', 'LENGTH', 'CHAR_LENGTH', 'CHARACTER_LENGTH', 'UPPER', 'LOWER',
                'MD5', 'TRIM', 'BTRIM', 'LTRIM', 'RTRIM', 'REPLACE', 'POSITION', 'STRPOS',
                'REVERSE', 'INITCAP', 'PG_GET_SERIAL_SEQUENCE', 'NEXTVAL', 'CURRVAL'
            ].includes(funcName)) {
                argHint = 'TEXT';
            } else if (['SUBSTR', 'SUBSTRING'].includes(funcName)) {
                argHint = idx === 0 ? 'TEXT' : 'INTEGER';
            } else if (['LEFT', 'RIGHT', 'REPEAT'].includes(funcName)) {
                argHint = idx === 0 ? 'TEXT' : 'INTEGER';
            } else if (['LPAD', 'RPAD'].includes(funcName)) {
                argHint = idx === 1 ? 'INTEGER' : 'TEXT';
            } else if (funcName === 'SPLIT_PART') {
                argHint = idx === 2 ? 'INTEGER' : 'TEXT';
            } else if (funcName === 'SETVAL') {
                argHint = idx === 0 ? 'TEXT' : (idx === 1 ? 'BIGINT' : 'BOOLEAN');
            } else if (funcName === 'CURRENT_SCHEMAS') {
                argHint = 'BOOLEAN';
            } else if (funcName === 'CURRENT_SETTING') {
                argHint = idx === 0 ? 'TEXT' : 'BOOLEAN';
            } else if (funcName === 'TO_DATE') {
                argHint = 'TEXT';
            } else if (funcName === 'TO_TIMESTAMP') {
                argHint = expr.arguments.length === 1 ? 'DOUBLE PRECISION' : 'TEXT';
            } else if (funcName === 'PG_GET_USERBYID' || funcName === 'PG_TABLE_IS_VISIBLE' ||
                funcName === 'PG_CANCEL_BACKEND' || funcName === 'PG_TERMINATE_BACKEND') {
                argHint = 'INTEGER';
            } else if (funcName === 'FORMAT_TYPE' || funcName === 'COL_DESCRIPTION') {
                argHint = 'INTEGER';
            } else if (funcName === 'OBJ_DESCRIPTION') {
                argHint = idx === 0 ? 'INTEGER' : 'TEXT';
            } else if (funcName === 'PG_GET_EXPR') {
                argHint = idx === 0 ? 'TEXT' : (idx === 1 ? 'INTEGER' : 'BOOLEAN');
            } else if (funcName === 'PG_GET_INDEXDEF') {
                argHint = idx === 2 ? 'BOOLEAN' : 'INTEGER';
            } else if (funcName === 'PG_GET_CONSTRAINTDEF') {
                argHint = idx === 0 ? 'INTEGER' : 'BOOLEAN';
            } else if ([
                'PG_ADVISORY_LOCK', 'PG_ADVISORY_LOCK_SHARED',
                'PG_TRY_ADVISORY_LOCK', 'PG_TRY_ADVISORY_LOCK_SHARED',
                'PG_ADVISORY_UNLOCK', 'PG_ADVISORY_UNLOCK_SHARED',
                'PG_ADVISORY_XACT_LOCK', 'PG_ADVISORY_XACT_LOCK_SHARED',
                'PG_TRY_ADVISORY_XACT_LOCK', 'PG_TRY_ADVISORY_XACT_LOCK_SHARED'
            ].includes(funcName)) {
                argHint = expr.arguments.length === 1 ? 'BIGINT' : 'INTEGER';
            }
            return this.bindExpression(arg, context, aliases, argHint);
        });
        if (funcName === 'MOD' && args.length === 2) {
            const [a, b] = args;
            if (a.type === 'BoundParameter' && !this._isConcreteType(a.dataType)) {
                this.binder.inferParameterType(a.index, TypeSystem.isNumeric(b.dataType) ? b.dataType : 'NUMERIC');
            }
            if (b.type === 'BoundParameter' && !this._isConcreteType(b.dataType)) {
                this.binder.inferParameterType(b.index, TypeSystem.isNumeric(a.dataType) ? a.dataType : 'NUMERIC');
            }
        }
        const argTypes = args.map(a => a.dataType);

        let dataType = TypeSystem.inferFunctionReturnType(funcName, argTypes);
        if (funcName === 'GREATEST' || funcName === 'LEAST') {
            if (args.length < 1) {
                throw new ValidationError(`${funcName} requires at least 1 argument`, '42883');
            }
            dataType = this.inferCommonType(argTypes);
        }
        const isAgg = AGGREGATE_FUNCTION_NAMES.has(funcName);
        const distinct = Boolean(expr.distinct);

        if (WINDOW_ONLY_FUNCTIONS.has(funcName)) {
            throw new ValidationError(`window function ${expr.functionName} requires an OVER clause`, '42809');
        }

        if (distinct && !isAgg) {
            throw new ValidationError(`DISTINCT specified, but ${expr.functionName} is not an aggregate function`, '42809');
        }
        if (expr.orderBy && !isAgg) {
            throw new ValidationError(`ORDER BY specified, but ${expr.functionName} is not an aggregate function`, '42809');
        }
        if (expr.filter && !isAgg) {
            throw new ValidationError(`FILTER specified, but ${expr.functionName} is not an aggregate function`, '42809');
        }

        let boundOrderBy = null;
        let boundFilter = null;

        if (expr.filter) {
            boundFilter = this.bindExpression(expr.filter, context, aliases, 'BOOLEAN');
            if (
                boundFilter.dataType &&
                boundFilter.dataType !== 'NULL' &&
                boundFilter.dataType !== 'UNKNOWN' &&
                boundFilter.dataType !== 'ANY' &&
                !TypeSystem.isBoolean(boundFilter.dataType)
            ) {
                throw new ValidationError(`argument of FILTER must be type boolean, not type ${boundFilter.dataType}`, '42804');
            }
            if (this.hasAggregates(boundFilter)) {
                throw new ValidationError('FILTER clause cannot contain aggregate functions', '42803');
            }
            if (this.hasWindowFunctions(boundFilter)) {
                throw new ValidationError('FILTER clause cannot contain window functions', '42803');
            }
        }

        if (isAgg) {
            if (args.some(arg => this.hasAggregates(arg))) {
                throw new ValidationError(`Aggregate function ${expr.functionName} cannot contain aggregate function calls`, '42803');
            }
            if (args.some(arg => this.hasWindowFunctions(arg))) {
                throw new ValidationError(`Aggregate function ${expr.functionName} cannot contain window function calls`, '42803');
            }

            const twoArgAggs = ['STRING_AGG', 'JSON_OBJECT_AGG', 'JSONB_OBJECT_AGG'];
            if (twoArgAggs.includes(funcName)) {
                if (args.length !== 2) {
                    throw new ValidationError(`${funcName} takes exactly two arguments`, '42883');
                }
            } else if (args.length !== 1) {
                throw new ValidationError(`${funcName} takes exactly one argument`, '42883');
            }

            if (distinct && args[0]?.type === 'BoundStar') {
                throw new ValidationError(`DISTINCT cannot be used with * in ${funcName}`, '42601');
            }

            if (funcName !== 'COUNT' && args.some(a => a.type === 'BoundStar')) {
                throw new ValidationError(`${funcName} does not accept * as an argument`, '42883');
            }

            if (['SUM', 'AVG', 'STDDEV', 'STDDEV_SAMP', 'STDDEV_POP', 'VARIANCE', 'VAR_SAMP', 'VAR_POP'].includes(funcName) && args[0].type !== 'BoundStar') {
                const argType = argTypes[0];
                if (argType && argType !== 'NULL' && argType !== 'UNKNOWN' && argType !== 'ANY' && !TypeSystem.isNumeric(argType)) {
                    throw new ValidationError(`Function ${funcName} requires numeric argument, got ${argType}`, '42883');
                }
            }

            if (['BOOL_AND', 'EVERY', 'BOOL_OR'].includes(funcName)) {
                const argType = argTypes[0];
                if (argType && argType !== 'NULL' && argType !== 'UNKNOWN' && argType !== 'ANY' && !TypeSystem.isBoolean(argType)) {
                    throw new ValidationError(`Function ${funcName} requires boolean argument, got ${argType}`, '42883');
                }
            }

            if (funcName === 'STRING_AGG') {
                for (let i = 0; i < 2; i++) {
                    const argType = argTypes[i];
                    if (argType && argType !== 'NULL' && argType !== 'UNKNOWN' && argType !== 'ANY' && !TypeSystem.isText(argType)) {
                        throw new ValidationError(`Function STRING_AGG requires text arguments, got ${argType}`, '42883');
                    }
                }
            }

            if (Array.isArray(expr.orderBy) && expr.orderBy.length > 0) {
                boundOrderBy = expr.orderBy.map(item => {
                    const boundOrderExpr = this.bindExpression(item.expression, context, aliases);
                    if (this.hasAggregates(boundOrderExpr)) {
                        throw new ValidationError(`Aggregate function ${expr.functionName} cannot contain aggregate function calls in ORDER BY`, '42803');
                    }
                    const direction = (item.direction || item.order || 'ASC').toUpperCase();
                    const nullsOrder = item.nullsOrder
                        ? item.nullsOrder.toUpperCase()
                        : (direction === 'DESC' ? 'FIRST' : 'LAST');
                    return {
                        expression: boundOrderExpr,
                        direction,
                        nullsOrder
                    };
                });
            }
        }

        if (['CURRENT_TIMESTAMP', 'CURRENT_DATE', 'CURRENT_TIME', 'NOW', 'RANDOM', 'CURRENT_SCHEMA', 'CURRENT_USER', 'SESSION_USER'].includes(funcName)) {
            if (args.length > 0) {
                throw new ValidationError(`${funcName} takes no arguments`, '42883');
            }
        }

        if (funcName === 'CURRENT_DATABASE') {
            if (args.length > 0) {
                throw new ValidationError('CURRENT_DATABASE takes no arguments', '42883');
            }
        }

        if (funcName === 'CURRENT_SETTING') {
            if (args.length < 1 || args.length > 2) {
                throw new ValidationError(`CURRENT_SETTING takes 1 or 2 arguments, got ${args.length}`, '42883');
            }
            if (args.length === 2) {
                const missingOkType = argTypes[1];
                if (
                    missingOkType &&
                    missingOkType !== 'NULL' &&
                    missingOkType !== 'UNKNOWN' &&
                    missingOkType !== 'ANY' &&
                    !TypeSystem.isBoolean(missingOkType)
                ) {
                    throw new ValidationError(`CURRENT_SETTING second argument must be BOOLEAN, got ${missingOkType}`, '42804');
                }
            }
        }

        return {
            type: 'BoundFunction',
            name: expr.functionName,
            args,
            dataType,
            isAggregate: isAgg,
            ...(distinct && { distinct: true }),
            ...(boundOrderBy && { orderBy: boundOrderBy }),
            ...(boundFilter && { filter: boundFilter })
        };
    }

    /**
     * Resolves and binds a window specification (`OVER (...)` or `WINDOW w AS (...)`),
     * merging optional named-window inheritance and applying PostgreSQL default frame rules.
     * @param {Object} overAst - Raw window specification AST node
     * @param {import('./BindingContext.js').BindingContext} context - FROM binding scope
     * @param {Map<string, Object>|null} [windowDefs=null] - Named windows in current SELECT block
     * @returns {{ partitionBy: Array<Object>, orderBy: Array<Object>, frame: Object }}
     */
    bindWindowSpec(overAst, context, windowDefs = this._activeWindowDefs()) {
        const rawSpec = overAst || {};
        let baseSpec = null;
        if (rawSpec.windowName) {
            const key = String(rawSpec.windowName).toLowerCase();
            baseSpec = windowDefs ? windowDefs.get(key) : null;
            if (!baseSpec) {
                throw new ValidationError(`window "${rawSpec.windowName}" does not exist`, '42704');
            }
        }

        const rawPart = rawSpec.partitionBy || [];
        const rawOrder = rawSpec.orderBy || [];
        const rawFrame = rawSpec.frame || null;

        if (baseSpec) {
            if (rawPart.length > 0 && baseSpec.partitionBy.length > 0) {
                throw new ValidationError(`cannot override PARTITION BY clause of window "${rawSpec.windowName}"`, '42P20');
            }
            if (rawOrder.length > 0 && baseSpec.orderBy.length > 0) {
                throw new ValidationError(`cannot override ORDER BY clause of window "${rawSpec.windowName}"`, '42P20');
            }
            if (rawFrame && baseSpec.hasExplicitFrame) {
                throw new ValidationError(`cannot copy window "${rawSpec.windowName}" because it has a frame clause`, '42P20');
            }
        }

        const boundLocalPart = rawPart.map(p => {
            const bp = this.bindExpression(p, context, null);
            if (this.hasWindowFunctions(bp)) {
                throw new ValidationError('window function calls cannot be nested', '42P20');
            }
            return bp;
        });

        const boundLocalOrder = rawOrder.map(item => {
            const exprNode = this.bindExpression(item.expression, context, null);
            if (this.hasWindowFunctions(exprNode)) {
                throw new ValidationError('window function calls cannot be nested', '42P20');
            }
            const direction = (item.direction || item.order || 'ASC').toUpperCase();
            const nullsOrder = item.nullsOrder
                ? item.nullsOrder.toUpperCase()
                : (direction === 'DESC' ? 'FIRST' : 'LAST');
            return {
                expression: exprNode,
                direction,
                nullsOrder,
                isResolvedExpression: true
            };
        });

        const partitionBy = (baseSpec && baseSpec.partitionBy.length > 0)
            ? baseSpec.partitionBy
            : boundLocalPart;
        const orderBy = (baseSpec && baseSpec.orderBy.length > 0)
            ? baseSpec.orderBy
            : boundLocalOrder;

        let frame;
        let hasExplicitFrame = false;
        if (baseSpec && baseSpec.hasExplicitFrame) {
            frame = baseSpec.frame;
            hasExplicitFrame = true;
        } else if (rawFrame) {
            frame = this._bindAndValidateWindowFrame(rawFrame, orderBy, context);
            hasExplicitFrame = true;
        } else {
            // PostgreSQL default frame: RANGE UNBOUNDED PRECEDING..CURRENT ROW when ORDER BY is present
            // (includes peer ties), or RANGE UNBOUNDED PRECEDING..UNBOUNDED FOLLOWING otherwise.
            frame = {
                mode: 'RANGE',
                start: { type: 'UNBOUNDED_PRECEDING' },
                end: orderBy.length > 0 ? { type: 'CURRENT_ROW' } : { type: 'UNBOUNDED_FOLLOWING' },
                isDefault: true
            };
        }

        return { partitionBy, orderBy, frame, hasExplicitFrame };
    }

    /**
     * Binds and validates a window frame specification (`ROWS` / `RANGE` bounds and offsets).
     * @param {Object} rawFrame - Parsed frame AST
     * @param {Array<Object>} orderBy - Bound window ORDER BY items
     * @param {import('./BindingContext.js').BindingContext} context - FROM binding scope
     * @returns {{ mode: 'ROWS'|'RANGE', start: Object, end: Object, isDefault: boolean }}
     * @private
     */
    _bindAndValidateWindowFrame(rawFrame, orderBy, context) {
        const mode = rawFrame.mode;
        const rawStart = rawFrame.start;
        const rawEnd = rawFrame.end || { type: 'CURRENT_ROW' };

        if (rawStart.type === 'UNBOUNDED_FOLLOWING') {
            throw new ValidationError('frame start cannot be UNBOUNDED FOLLOWING', '42P20');
        }
        if (rawEnd.type === 'UNBOUNDED_PRECEDING') {
            throw new ValidationError('frame end cannot be UNBOUNDED PRECEDING', '42P20');
        }
        if (rawStart.type === 'FOLLOWING' && (rawEnd.type === 'CURRENT_ROW' || rawEnd.type === 'PRECEDING')) {
            throw new ValidationError('frame starting from offset following cannot end with current row or preceding', '42P20');
        }
        if (rawStart.type === 'CURRENT_ROW' && rawEnd.type === 'PRECEDING') {
            throw new ValidationError('frame starting from current row cannot have preceding rows', '42P20');
        }

        const hasRangeOffset = mode === 'RANGE' &&
            (rawStart.type === 'PRECEDING' || rawStart.type === 'FOLLOWING' ||
             rawEnd.type === 'PRECEDING' || rawEnd.type === 'FOLLOWING');

        if (hasRangeOffset) {
            if (orderBy.length !== 1) {
                throw new ValidationError('RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column', '42P20');
            }
            const sortType = (orderBy[0].expression.dataType || 'UNKNOWN').toUpperCase();
            if (
                sortType !== 'UNKNOWN' && sortType !== 'NULL' && sortType !== 'ANY' &&
                !TypeSystem.isNumeric(sortType) && !TypeSystem.isTemporal(sortType)
            ) {
                throw new ValidationError(`RANGE with offset PRECEDING/FOLLOWING is not supported for column type ${sortType}`, '42804');
            }
        }

        const bindFrameBound = (bound) => {
            if (bound.type !== 'PRECEDING' && bound.type !== 'FOLLOWING') {
                return { type: bound.type };
            }
            let offsetHint = 'INTEGER';
            if (mode === 'RANGE' && orderBy.length === 1) {
                const sortType = (orderBy[0].expression.dataType || 'UNKNOWN').toUpperCase();
                if (sortType === 'DATE') {
                    offsetHint = 'INTERVAL';
                } else if (TypeSystem.isTemporal(sortType)) {
                    offsetHint = 'INTERVAL';
                } else if (TypeSystem.isNumeric(sortType)) {
                    offsetHint = sortType;
                }
            }
            const boundOffset = this.bindExpression(bound.offset, context, null, offsetHint);
            if (this.hasWindowFunctions(boundOffset)) {
                throw new ValidationError('window function calls cannot be nested', '42P20');
            }
            if (this.hasAggregates(boundOffset)) {
                throw new ValidationError(`argument of ${mode} must not contain aggregate functions`, '42803');
            }
            if (this.binder._boundExprReferencesColumn(boundOffset)) {
                throw new ValidationError(`argument of ${mode} must not contain variables`, '42P20');
            }

            const offType = (boundOffset.dataType || 'UNKNOWN').toUpperCase();
            if (mode === 'ROWS') {
                if (offType !== 'UNKNOWN' && offType !== 'NULL' && !TypeSystem.isNumeric(offType)) {
                    throw new ValidationError(`argument of ROWS must be type integer, not type ${offType}`, '42804');
                }
            } else {
                const sortType = (orderBy[0].expression.dataType || 'UNKNOWN').toUpperCase();
                if (offType !== 'UNKNOWN' && offType !== 'NULL') {
                    if (TypeSystem.isTemporal(sortType)) {
                        const validDateOffset = sortType === 'DATE' && (offType === 'INTERVAL' || TypeSystem.isNumeric(offType));
                        const validTemporalOffset = sortType !== 'DATE' && offType === 'INTERVAL';
                        if (!validDateOffset && !validTemporalOffset) {
                            throw new ValidationError(`RANGE offset type ${offType} is incompatible with ORDER BY type ${sortType}`, '42804');
                        }
                    } else if (TypeSystem.isNumeric(sortType) && !TypeSystem.isNumeric(offType)) {
                        throw new ValidationError(`RANGE offset type ${offType} is incompatible with ORDER BY type ${sortType}`, '42804');
                    }
                }
            }

            if (this.binder._isNegativeConstant(boundOffset)) {
                throw new ValidationError(`argument of ${mode} must not be negative`, '22023');
            }

            return { type: bound.type, offset: boundOffset };
        };

        return {
            mode,
            start: bindFrameBound(rawStart),
            end: bindFrameBound(rawEnd),
            isDefault: false
        };
    }

    /**
     * Binds a `WINDOW_FUNCTION_EXPRESSION` AST node, validating function signatures,
     * `FILTER (WHERE ...)` clauses, `OVER (...)` window specs, frames, and return types.
     * @param {Object} expr - Raw WINDOW_FUNCTION_EXPRESSION AST node
     * @param {import('./BindingContext.js').BindingContext} context - FROM binding scope
     * @param {Map|null} [aliases=null] - Unused inside OVER arguments
     * @param {string|null} [expectedType=null] - Optional contextual return type hint
     * @returns {Object} BoundWindowFunction node
     */
    bindWindowFunction(expr, context, _aliases = null, expectedType = null) {
        const funcName = expr.functionName.toUpperCase();
        const isRanking = RANKING_WINDOW_FUNCTIONS.has(funcName);
        const isNavigation = NAVIGATION_WINDOW_FUNCTIONS.has(funcName);
        const isAgg = AGGREGATE_WINDOW_FUNCTIONS.has(funcName);

        if (!isRanking && !isNavigation && !isAgg) {
            throw new ValidationError(`OVER specified, but ${expr.functionName} is not a window function`, '42809');
        }
        if (expr.distinct) {
            throw new ValidationError('DISTINCT is not implemented for window functions', '0A000');
        }

        let boundFilter = null;
        if (expr.filter) {
            if (!isAgg) {
                throw new ValidationError('FILTER is not implemented for non-aggregate window functions', '0A000');
            }
            boundFilter = this.bindExpression(expr.filter, context, null, 'BOOLEAN');
            if (!TypeSystem.isBoolean(boundFilter.dataType) && boundFilter.dataType !== 'NULL' && boundFilter.dataType !== 'UNKNOWN') {
                throw new ValidationError(`FILTER clause must be a boolean expression, but got ${boundFilter.dataType}`, '42804');
            }
            if (this.hasAggregates(boundFilter)) {
                throw new ValidationError('FILTER clause cannot contain aggregate functions', '42803');
            }
            if (this.hasWindowFunctions(boundFilter)) {
                throw new ValidationError('window function calls cannot be nested', '42P20');
            }
        }

        const rawArgs = expr.arguments || [];
        let args;
        if (funcName === 'LAG' || funcName === 'LEAD') {
            if (rawArgs.length < 1 || rawArgs.length > 3) {
                throw new ValidationError(`${funcName} takes 1 to 3 arguments, got ${rawArgs.length}`, '42883');
            }
            const arg0 = this.bindExpression(rawArgs[0], context, null, expectedType);
            args = [arg0];
            if (rawArgs.length >= 2) {
                args.push(this.bindExpression(rawArgs[1], context, null, 'INTEGER'));
            }
            if (rawArgs.length === 3) {
                const defHint = this._isConcreteType(arg0.dataType) ? arg0.dataType : expectedType;
                const arg2 = this.bindExpression(rawArgs[2], context, null, defHint);
                if (this._isConcreteType(arg0.dataType)) {
                    this._coerceUntypedStringLiteral(arg2, arg0.dataType);
                } else if (this._isConcreteType(arg2.dataType)) {
                    this._coerceUntypedStringLiteral(arg0, arg2.dataType);
                }
                if (this._isFixedCharNode(arg0)) {
                    this._coerceUntypedStringLiteralForChar(arg2, arg0);
                } else if (this._isFixedCharNode(arg2)) {
                    this._coerceUntypedStringLiteralForChar(arg0, arg2);
                }
                if (arg0.type === 'BoundParameter' && !this._isConcreteType(arg0.dataType) && this._isConcreteType(arg2.dataType)) {
                    this.binder.inferParameterType(arg0.index, arg2.dataType);
                }
                args.push(arg2);
            }
        } else {
            args = rawArgs.map((arg, idx) => {
                let argHint = null;
                if (funcName === 'NTILE' || (funcName === 'NTH_VALUE' && idx === 1)) {
                    argHint = 'INTEGER';
                } else if (['SUM', 'AVG'].includes(funcName)) {
                    argHint = 'NUMERIC';
                } else if (idx === 0 && ['FIRST_VALUE', 'LAST_VALUE', 'NTH_VALUE', 'MIN', 'MAX'].includes(funcName)) {
                    argHint = expectedType;
                }
                return this.bindExpression(arg, context, null, argHint);
            });
        }

        if (args.some(arg => this.hasWindowFunctions(arg))) {
            throw new ValidationError('window function calls cannot be nested', '42P20');
        }

        const argTypes = args.map(a => a.dataType);

        if (['ROW_NUMBER', 'RANK', 'DENSE_RANK'].includes(funcName)) {
            if (args.length !== 0) {
                throw new ValidationError(`${funcName} takes no arguments`, '42883');
            }
        } else if (funcName === 'NTILE') {
            if (args.length !== 1 || args[0].type === 'BoundStar') {
                throw new ValidationError('NTILE takes exactly one integer argument', '42883');
            }
            if (this._isConcreteType(argTypes[0]) && !TypeSystem.isNumeric(argTypes[0])) {
                throw new ValidationError(`NTILE requires numeric argument, got ${argTypes[0]}`, '42883');
            }
        } else if (funcName === 'FIRST_VALUE' || funcName === 'LAST_VALUE') {
            if (args.length !== 1 || args[0].type === 'BoundStar') {
                throw new ValidationError(`${funcName} takes exactly one expression argument`, '42883');
            }
        } else if (funcName === 'NTH_VALUE') {
            if (args.length !== 2 || args[0].type === 'BoundStar' || args[1].type === 'BoundStar') {
                throw new ValidationError('NTH_VALUE takes exactly two arguments', '42883');
            }
            if (this._isConcreteType(argTypes[1]) && !TypeSystem.isNumeric(argTypes[1])) {
                throw new ValidationError(`NTH_VALUE second argument must be numeric, got ${argTypes[1]}`, '42883');
            }
        } else if (funcName === 'LAG' || funcName === 'LEAD') {
            if (args[0].type === 'BoundStar') {
                throw new ValidationError(`${funcName} does not accept * as an argument`, '42883');
            }
            if (args.length >= 2 && (args[1].type === 'BoundStar' || (this._isConcreteType(argTypes[1]) && !TypeSystem.isNumeric(argTypes[1])))) {
                throw new ValidationError(`${funcName} offset must be numeric, got ${argTypes[1]}`, '42883');
            }
        } else if (isAgg) {
            if (args.length !== 1) {
                throw new ValidationError(`${funcName} takes exactly one argument`, '42883');
            }
            if (funcName !== 'COUNT' && args[0].type === 'BoundStar') {
                throw new ValidationError(`${funcName} does not accept * as an argument`, '42883');
            }
            if (['SUM', 'AVG'].includes(funcName) && args[0].type !== 'BoundStar') {
                if (this._isConcreteType(argTypes[0]) && !TypeSystem.isNumeric(argTypes[0])) {
                    throw new ValidationError(`Function ${funcName} requires numeric argument, got ${argTypes[0]}`, '42883');
                }
            }
        }

        let dataType = TypeSystem.inferWindowFunctionReturnType(funcName, argTypes);
        if ((funcName === 'LAG' || funcName === 'LEAD') && args.length === 3) {
            const common = this.inferCommonType([argTypes[0], argTypes[2]]);
            dataType = common === 'UNKNOWN' ? 'ANY' : common;
        }

        const { partitionBy, orderBy, frame } = this.bindWindowSpec(expr.over, context);

        return {
            type: 'BoundWindowFunction',
            name: expr.functionName,
            args,
            dataType,
            isWindow: true,
            ...(boundFilter && { filter: boundFilter }),
            partitionBy,
            orderBy,
            frame
        };
    }

    bindBetweenExpression(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases);
        const leftHint = this._isConcreteType(left.dataType) ? left.dataType : null;
        const lowerBound = this.bindExpression(expr.lowerBound, context, aliases, leftHint);
        const upperBound = this.bindExpression(expr.upperBound, context, aliases, leftHint);

        const operands = [left, lowerBound, upperBound];
        const firstTemporal = operands.find(o => TypeSystem.isTemporal(o.dataType));
        if (firstTemporal) {
            for (const o of operands) {
                this._coerceUntypedStringLiteral(o, firstTemporal.dataType);
            }
        }
        const firstEnum = operands.find(o => TypeSystem.isEnumTypeName(o.dataType));
        if (firstEnum) {
            for (const o of operands) {
                this._coerceUntypedStringLiteral(o, firstEnum.dataType);
            }
        }
        const firstChar = operands.find(o => this._isFixedCharNode(o));
        if (firstChar) {
            for (const o of operands) {
                this._coerceUntypedStringLiteralForChar(o, firstChar);
            }
        }
        const firstConcrete = operands.find(o => this._isConcreteType(o.dataType));
        if (firstConcrete) {
            for (const o of operands) {
                if (o.type === 'BoundParameter' && !this._isConcreteType(o.dataType)) {
                    this.binder.inferParameterType(o.index, firstConcrete.dataType);
                }
            }
        }

        const concreteTypes = operands
            .map(o => o.dataType)
            .filter(t => t !== 'NULL' && t !== 'UNKNOWN');

        if (concreteTypes.length >= 2) {
            const first = concreteTypes[0];
            for (let i = 1; i < concreteTypes.length; i++) {
                const other = concreteTypes[i];
                const bothNumeric = TypeSystem.isNumeric(first) && TypeSystem.isNumeric(other);
                const bothText = TypeSystem.isText(first) && TypeSystem.isText(other);
                const bothTemporal = TypeSystem.isComparableTemporalPair(first, other);
                const sameType = first === other;
                if (!bothNumeric && !bothText && !bothTemporal && !sameType) {
                    throw new ValidationError(`Invalid operand types for BETWEEN: ${first} and ${other}`, '42804');
                }
            }
        }

        return {
            type: 'BoundBetweenExpression',
            left,
            lowerBound,
            upperBound,
            dataType: 'BOOLEAN'
        };
    }

    bindIsNullExpression(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases);
        return {
            type: 'BoundIsNullExpression',
            left,
            isNot: expr.isNot,
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Checks whether two concrete SQL types can be directly compared using equality/ordering operators.
     * @param {string} leftType
     * @param {string} rightType
     * @returns {boolean}
     */
    _areComparableOperandTypes(leftType, rightType) {
        if (!leftType || !rightType) return true;
        const l = leftType.toUpperCase();
        const r = rightType.toUpperCase();
        if (l === 'UNKNOWN' || r === 'UNKNOWN' || l === 'NULL' || r === 'NULL' || l === 'ANY' || r === 'ANY') {
            return true;
        }
        if (l === r) return true;
        if (TypeSystem.isNumeric(l) && TypeSystem.isNumeric(r)) return true;
        if (TypeSystem.isBoolean(l) && TypeSystem.isBoolean(r)) return true;
        if (TypeSystem.isText(l) && TypeSystem.isText(r)) return true;
        if (TypeSystem.isTemporal(l) && TypeSystem.isTemporal(r)) {
            return TypeSystem.isComparableTemporalPair(l, r);
        }
        if (TypeSystem.isJson(l) && TypeSystem.isJson(r)) return true;
        if (TypeSystem.isArrayType(l) && TypeSystem.isArrayType(r)) {
            return TypeSystem.isCompatible(l, r) || TypeSystem.isCompatible(r, l);
        }
        return false;
    }

    /**
     * Binds `left IS [NOT] DISTINCT FROM right`, coercing untyped literals and inferring parameter types.
     * Always yields non-null `BOOLEAN`.
     * @param {Object} expr - AST node with type `IS_DISTINCT_FROM_EXPRESSION`
     * @param {import('./BindingContext.js').BindingContext} context - Scope context
     * @param {Map|null} [aliases] - Optional select aliases
     * @returns {Object} BoundIsDistinctFromExpression node
     */
    bindIsDistinctFromExpression(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases);
        const right = this.bindExpression(expr.right, context, aliases);

        const isLiteralCoercibleTarget = (dt) =>
            TypeSystem.isTemporal(dt) ||
            TypeSystem.isUuid(dt) ||
            TypeSystem.isBytea(dt) ||
            TypeSystem.isJson(dt) ||
            TypeSystem.isEnumTypeName(dt) ||
            TypeSystem.isArrayType(dt);

        if (isLiteralCoercibleTarget(left.dataType)) {
            this._coerceUntypedStringLiteral(right, left.dataType);
        } else if (isLiteralCoercibleTarget(right.dataType)) {
            this._coerceUntypedStringLiteral(left, right.dataType);
        } else if (this._isFixedCharNode(left)) {
            this._coerceUntypedStringLiteralForChar(right, left);
        } else if (this._isFixedCharNode(right)) {
            this._coerceUntypedStringLiteralForChar(left, right);
        }

        if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType) && this._isConcreteType(right.dataType)) {
            this.binder.inferParameterType(left.index, right.dataType);
        } else if (right.type === 'BoundParameter' && !this._isConcreteType(right.dataType) && this._isConcreteType(left.dataType)) {
            this.binder.inferParameterType(right.index, left.dataType);
        }

        if (!this._areComparableOperandTypes(left.dataType, right.dataType)) {
            throw new ValidationError(
                `Invalid operand types for IS ${expr.isNot ? 'NOT ' : ''}DISTINCT FROM: ${left.dataType} and ${right.dataType}`,
                '42804'
            );
        }

        return {
            type: 'BoundIsDistinctFromExpression',
            left,
            right,
            isNot: Boolean(expr.isNot),
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Binds `expr IS [NOT] TRUE | FALSE | UNKNOWN`, requiring a boolean operand and always yielding `BOOLEAN`.
     * @param {Object} expr - AST node with type `IS_BOOLEAN_TEST_EXPRESSION`
     * @param {import('./BindingContext.js').BindingContext} context - Scope context
     * @param {Map|null} [aliases] - Optional select aliases
     * @returns {Object} BoundIsBooleanTestExpression node
     */
    bindIsBooleanTestExpression(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases, 'BOOLEAN');
        if (!TypeSystem.isBoolean(left.dataType) && left.dataType !== 'NULL' && left.dataType !== 'UNKNOWN') {
            throw new ValidationError(
                `argument of IS ${expr.isNot ? 'NOT ' : ''}${expr.target} must be type boolean, not type ${left.dataType}`,
                '42804'
            );
        }
        return {
            type: 'BoundIsBooleanTestExpression',
            left,
            target: expr.target,
            isNot: Boolean(expr.isNot),
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Binds `left <op> ANY|ALL (array_expr)`, validating that the right-hand side is an array
     * and inferring untyped `$param` as `ARRAY` of the left-hand element type for PgWire `Describe`.
     * @param {Object} expr - AST node with type `ARRAY_QUANTIFIED_EXPRESSION`
     * @param {import('./BindingContext.js').BindingContext} context - Scope context
     * @param {Map|null} [aliases] - Optional select aliases
     * @returns {Object} BoundArrayQuantifiedExpression node
     */
    bindArrayQuantifiedExpression(expr, context, aliases) {
        const isLikeOp = ['LIKE', 'ILIKE', 'NOT_LIKE', 'NOT_ILIKE'].includes(expr.operator);
        const leftHint = isLikeOp ? 'TEXT' : null;
        const left = this.bindExpression(expr.left, context, aliases, leftHint);

        let expectedArrayType = null;
        if (isLikeOp) {
            expectedArrayType = 'TEXT[]';
        } else if (this._isConcreteType(left.dataType)) {
            const baseElem = left.dataType.toUpperCase() === 'STRING' ? 'TEXT' : left.dataType.toUpperCase();
            expectedArrayType = TypeSystem.makeArrayType(baseElem);
        }

        const arrayExpr = this.bindExpression(expr.arrayExpr, context, aliases, expectedArrayType);

        if (expectedArrayType) {
            this._coerceUntypedStringLiteral(arrayExpr, expectedArrayType);
        }

        if (
            arrayExpr.type === 'BoundParameter' &&
            !this._isConcreteType(arrayExpr.dataType) &&
            expectedArrayType
        ) {
            this.binder.inferParameterType(arrayExpr.index, expectedArrayType);
        }

        if (
            left.type === 'BoundParameter' &&
            !this._isConcreteType(left.dataType) &&
            TypeSystem.isArrayType(arrayExpr.dataType)
        ) {
            const elemType = TypeSystem.getArrayElementType(arrayExpr.dataType);
            if (this._isConcreteType(elemType)) {
                this.binder.inferParameterType(left.index, elemType);
            }
        }

        const rhsType = arrayExpr.dataType?.toUpperCase() || 'UNKNOWN';
        if (
            rhsType !== 'NULL' &&
            rhsType !== 'UNKNOWN' &&
            rhsType !== 'ANY' &&
            !TypeSystem.isArrayType(rhsType)
        ) {
            throw new ValidationError(
                `op ${expr.quantifier} (array) requires array on right side, got ${arrayExpr.dataType}`,
                '42809'
            );
        }

        if (TypeSystem.isArrayType(rhsType)) {
            const elemType = TypeSystem.getArrayElementType(rhsType);
            if (isLikeOp) {
                if (this._isConcreteType(left.dataType) && !TypeSystem.isText(left.dataType)) {
                    throw new ValidationError(
                        `Invalid operand types for ${expr.operator} ${expr.quantifier}: ${left.dataType} and ${rhsType}`,
                        '42804'
                    );
                }
                if (this._isConcreteType(elemType) && !TypeSystem.isText(elemType)) {
                    throw new ValidationError(
                        `Invalid operand types for ${expr.operator} ${expr.quantifier}: ${left.dataType} and ${rhsType}`,
                        '42804'
                    );
                }
            } else if (!this._areComparableOperandTypes(left.dataType, elemType)) {
                throw new ValidationError(
                    `Invalid operand types for ${expr.operator} ${expr.quantifier}: ${left.dataType} and ${rhsType}`,
                    '42804'
                );
            }
        }

        return {
            type: 'BoundArrayQuantifiedExpression',
            left,
            operator: expr.operator,
            quantifier: expr.quantifier,
            arrayExpr,
            dataType: 'BOOLEAN'
        };
    }

    bindCaseExpression(expr, context, aliases, expectedType = null) {
        const baseExpression = expr.baseExpression ? this.bindExpression(expr.baseExpression, context, aliases) : null;
        const baseHint = baseExpression && this._isConcreteType(baseExpression.dataType) ? baseExpression.dataType : null;

        const cases = expr.cases.map(c => {
            const condHint = baseExpression ? baseHint : 'BOOLEAN';
            const condition = this.bindExpression(c.condition, context, aliases, condHint);
            if (!baseExpression) {
                if (!TypeSystem.isBoolean(condition.dataType) && condition.dataType !== 'NULL' && condition.dataType !== 'UNKNOWN') {
                    throw new ValidationError(`CASE WHEN condition must be BOOLEAN, got ${condition.dataType}`, '42804');
                }
            } else {
                if (TypeSystem.isEnumTypeName(baseExpression.dataType)) {
                    this._coerceUntypedStringLiteral(condition, baseExpression.dataType);
                } else if (TypeSystem.isEnumTypeName(condition.dataType)) {
                    this._coerceUntypedStringLiteral(baseExpression, condition.dataType);
                } else if (this._isFixedCharNode(baseExpression)) {
                    this._coerceUntypedStringLiteralForChar(condition, baseExpression);
                } else if (this._isFixedCharNode(condition)) {
                    this._coerceUntypedStringLiteralForChar(baseExpression, condition);
                }
                if (baseExpression.type === 'BoundParameter' && !this._isConcreteType(baseExpression.dataType) && this._isConcreteType(condition.dataType)) {
                    this.binder.inferParameterType(baseExpression.index, condition.dataType);
                }
            }
            return {
                condition,
                result: this.bindExpression(c.result, context, aliases, expectedType)
            };
        });

        const elseResult = expr.elseResult ? this.bindExpression(expr.elseResult, context, aliases, expectedType) : null;

        // Deduce overall data type from the first non-null THEN/ELSE result
        let dataType = 'UNKNOWN';
        for (const c of cases) {
            if (c.result.dataType && c.result.dataType !== 'NULL' && c.result.dataType !== 'UNKNOWN') {
                dataType = c.result.dataType;
                break;
            }
        }
        if (dataType === 'UNKNOWN' && elseResult && elseResult.dataType !== 'NULL' && elseResult.dataType !== 'UNKNOWN') {
            dataType = elseResult.dataType;
        }
        if (dataType === 'UNKNOWN' && this._isConcreteType(expectedType)) {
            dataType = expectedType.toUpperCase();
        }
        if (this._isConcreteType(dataType)) {
            for (const c of cases) {
                if (c.result.type === 'BoundParameter' && !this._isConcreteType(c.result.dataType)) {
                    this.binder.inferParameterType(c.result.index, dataType);
                }
            }
            if (elseResult && elseResult.type === 'BoundParameter' && !this._isConcreteType(elseResult.dataType)) {
                this.binder.inferParameterType(elseResult.index, dataType);
            }
        }

        return {
            type: 'BoundCaseExpression',
            baseExpression,
            cases,
            elseResult,
            dataType
        };
    }

    /**
     * Bind an EXISTS (subquery) expression.
     * @param {Object} expr - AST node with type SUBQUERY_EXISTS.
     * @param {import('./BindingContext.js').BindingContext} context - Current scope.
     * @returns {Object} BoundSubqueryExists node.
     */
    bindSubqueryExists(expr, context) {
        const boundSubquery = this.binder.bindSubquerySelect(expr.subquery, context);
        return {
            type: 'BoundSubqueryExists',
            subquery: boundSubquery,
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Bind a scalar subquery (SELECT ...) used as an expression value.
     * @param {Object} expr - AST node with type SCALAR_SUBQUERY.
     * @param {import('./BindingContext.js').BindingContext} context - Current scope.
     * @returns {Object} BoundScalarSubquery node.
     */
    bindScalarSubquery(expr, context) {
        const boundSubquery = this.binder.bindSubquerySelect(expr.subquery, context);

        if (boundSubquery.selectList.length !== 1) {
            throw new ValidationError(`Subquery must return only one column, but returns ${boundSubquery.selectList.length}`, '42601');
        }

        const innerType = boundSubquery.selectList[0].boundExpression?.dataType || 'UNKNOWN';

        return {
            type: 'BoundScalarSubquery',
            subquery: boundSubquery,
            dataType: innerType
        };
    }

    /**
     * Bind expr IN (subquery) or expr NOT IN (subquery).
     * @param {Object} expr - AST node with type SUBQUERY_IN.
     * @param {import('./BindingContext.js').BindingContext} context - Current scope.
     * @param {Map} [aliases] - Optional select aliases.
     * @returns {Object} BoundSubqueryIn node.
     */
    bindSubqueryIn(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases);
        const boundSubquery = this.binder.bindSubquerySelect(expr.subquery, context);

        if (boundSubquery.selectList.length !== 1) {
            throw new ValidationError(`Subquery in IN must return only one column, but returns ${boundSubquery.selectList.length}`, '42601');
        }

        const innerType = boundSubquery.selectList[0].boundExpression?.dataType;
        if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType) && this._isConcreteType(innerType)) {
            this.binder.inferParameterType(left.index, innerType);
        }

        return {
            type: 'BoundSubqueryIn',
            left,
            subquery: boundSubquery,
            negated: expr.negated,
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Bind expr operator ANY/SOME (subquery).
     * @param {Object} expr - AST node with type SUBQUERY_ANY.
     * @param {import('./BindingContext.js').BindingContext} context - Current scope.
     * @param {Map} [aliases] - Optional select aliases.
     * @returns {Object} BoundSubqueryAny node.
     */
    bindSubqueryAny(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases);
        const boundSubquery = this.binder.bindSubquerySelect(expr.subquery, context);

        if (boundSubquery.selectList.length !== 1) {
            throw new ValidationError(`Subquery in ANY must return only one column, but returns ${boundSubquery.selectList.length}`, '42601');
        }

        const innerType = boundSubquery.selectList[0].boundExpression?.dataType;
        if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType) && this._isConcreteType(innerType)) {
            this.binder.inferParameterType(left.index, innerType);
        }

        return {
            type: 'BoundSubqueryAny',
            left,
            operator: expr.operator,
            subquery: boundSubquery,
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Bind expr operator ALL (subquery).
     * @param {Object} expr - AST node with type SUBQUERY_ALL.
     * @param {import('./BindingContext.js').BindingContext} context - Current scope.
     * @param {Map} [aliases] - Optional select aliases.
     * @returns {Object} BoundSubqueryAll node.
     */
    bindSubqueryAll(expr, context, aliases) {
        const left = this.bindExpression(expr.left, context, aliases);
        const boundSubquery = this.binder.bindSubquerySelect(expr.subquery, context);

        if (boundSubquery.selectList.length !== 1) {
            throw new ValidationError(`Subquery in ALL must return only one column, but returns ${boundSubquery.selectList.length}`, '42601');
        }

        const innerType = boundSubquery.selectList[0].boundExpression?.dataType;
        if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType) && this._isConcreteType(innerType)) {
            this.binder.inferParameterType(left.index, innerType);
        }

        return {
            type: 'BoundSubqueryAll',
            left,
            operator: expr.operator,
            subquery: boundSubquery,
            dataType: 'BOOLEAN'
        };
    }

    /**
     * Bind a CAST(expr AS type) or expr::type expression.
     * Validates source→target compatibility at bind time; value validation deferred to runtime.
     * @param {Object} expr - AST node with type CAST_EXPRESSION.
     * @param {import('./BindingContext.js').BindingContext} context - Scope context.
     * @param {Map} [aliases] - Optional select aliases.
     * @returns {Object} BoundCastExpression node.
     */
    bindCastExpression(expr, context, aliases) {
        let targetType = expr.targetType.dataType;
        let boundTargetType = expr.targetType;
        if (!TypeSystem.isBuiltinType(targetType)) {
            const isArr = TypeSystem.isArrayType(targetType);
            const enumRec = this._resolveEnumType(targetType);
            if (!enumRec) {
                throw new ValidationError(`type "${targetType}" does not exist`, '42704');
            }
            targetType = isArr ? `${enumRec.typeName}[]` : enumRec.typeName;
            boundTargetType = {
                ...expr.targetType,
                dataType: targetType,
                enumLabels: [...enumRec.labels],
                enumOid: enumRec.oid ?? null
            };
        }
        const boundExpr = this.bindExpression(expr.expression, context, aliases, targetType);
        const sourceType = boundExpr.dataType;

        // Validate that the cast is structurally possible (bind-time rejection)
        if (sourceType && sourceType !== 'NULL' && sourceType !== 'UNKNOWN' && sourceType !== 'ANY') {
            const castable = this._isCastable(sourceType, targetType);
            if (!castable) {
                throw new ValidationError(`Cannot cast type ${sourceType} to ${targetType}`, '42846');
            }
        }

        return {
            type: 'BoundCastExpression',
            expression: boundExpr,
            targetType: boundTargetType,
            dataType: targetType
        };
    }

    /**
     * Bind an `ARRAY[...]` constructor expression, inferring element type from elements or context.
     * @param {Object} expr - AST node with type `ARRAY_LITERAL`
     * @param {import('./BindingContext.js').BindingContext} context - Scope context
     * @param {Map} [aliases] - Optional select aliases
     * @param {string|null} [expectedType=null] - Contextual expected SQL type
     * @returns {Object} BoundArrayLiteral node
     */
    bindArrayLiteral(expr, context, aliases, expectedType = null) {
        const expectedElem = TypeSystem.isArrayType(expectedType)
            ? TypeSystem.getArrayElementType(expectedType)
            : null;
        const boundElements = (expr.elements || []).map(el =>
            this.bindExpression(el, context, aliases, expectedElem)
        );
        let elementType = expectedElem && this._isConcreteType(expectedElem) ? expectedElem : 'ANY';
        if (boundElements.length > 0) {
            const concreteTypes = boundElements
                .map(el => el.dataType)
                .filter(t => t && t !== 'NULL' && t !== 'UNKNOWN' && t !== 'ANY');
            if (concreteTypes.length > 0) {
                const inferred = this.inferCommonType(concreteTypes);
                elementType = inferred === 'STRING' ? 'TEXT' : inferred.toUpperCase();
            }
        }
        return {
            type: 'BoundArrayLiteral',
            elements: boundElements,
            elementType,
            dataType: TypeSystem.makeArrayType(elementType)
        };
    }

    /**
     * Bind a subscript expression (`arr[idx]` or `json[key]`).
     * @param {Object} expr - AST node with type `SUBSCRIPT_EXPRESSION`
     * @param {import('./BindingContext.js').BindingContext} context - Scope context
     * @param {Map} [aliases] - Optional select aliases
     * @returns {Object} BoundSubscriptExpression node
     */
    bindSubscriptExpression(expr, context, aliases) {
        const target = this.bindExpression(expr.target, context, aliases);
        const index = this.bindExpression(expr.index, context, aliases);
        const targetType = target.dataType?.toUpperCase() || 'UNKNOWN';
        if (TypeSystem.isArrayType(targetType)) {
            if (index.type === 'BoundParameter' && !this._isConcreteType(index.dataType)) {
                this.binder.inferParameterType(index.index, 'INTEGER');
            } else if (
                index.dataType &&
                !['NULL', 'UNKNOWN', 'ANY'].includes(index.dataType.toUpperCase()) &&
                !TypeSystem.isNumeric(index.dataType)
            ) {
                throw new ValidationError(`array subscript must have integer type, not ${index.dataType}`, '42804');
            }
            return {
                type: 'BoundSubscriptExpression',
                target,
                index,
                dataType: TypeSystem.getArrayElementType(targetType) || 'ANY'
            };
        }
        if (TypeSystem.isJson(targetType) || targetType === 'UNKNOWN' || targetType === 'ANY') {
            return {
                type: 'BoundSubscriptExpression',
                target,
                index,
                dataType: targetType === 'JSON' ? 'JSON' : 'JSONB'
            };
        }
        throw new ValidationError(`cannot subscript type ${target.dataType}`, '42804');
    }

    bindCoalesceExpression(expr, context, aliases, expectedType = null) {
        if (!expr.arguments || expr.arguments.length < 1) {
            throw new ValidationError("COALESCE must have at least one argument", '42883');
        }

        const boundArgs = expr.arguments.map(arg => this.bindExpression(arg, context, aliases, expectedType));
        const argTypes = boundArgs.map(arg => arg.dataType);
        let dataType = this.inferCommonType(argTypes);
        if (dataType === 'UNKNOWN' && this._isConcreteType(expectedType)) {
            dataType = expectedType.toUpperCase();
        }
        if (this._isConcreteType(dataType)) {
            for (const arg of boundArgs) {
                if (arg.type === 'BoundParameter' && !this._isConcreteType(arg.dataType)) {
                    this.binder.inferParameterType(arg.index, dataType);
                }
            }
        }

        return {
            type: 'BoundCoalesceExpression',
            arguments: boundArgs,
            dataType
        };
    }

    bindNullIfExpression(expr, context, aliases, expectedType = null) {
        const left = this.bindExpression(expr.left, context, aliases, expectedType);
        const rightHint = this._isConcreteType(left.dataType) ? left.dataType : expectedType;
        const right = this.bindExpression(expr.right, context, aliases, rightHint);
        if (left.type === 'BoundParameter' && !this._isConcreteType(left.dataType) && this._isConcreteType(right.dataType)) {
            this.binder.inferParameterType(left.index, right.dataType);
        }

        return {
            type: 'BoundNullIfExpression',
            left,
            right,
            dataType: left.dataType
        };
    }

    /**
     * Checks if a cast from sourceType to targetType is structurally valid.
     * @param {string} sourceType - Source data type name.
     * @param {string} targetType - Target data type name.
     * @returns {boolean} True if the cast is allowed.
     */
    _isCastable(sourceType, targetType) {
        const src = sourceType?.toUpperCase();
        const dst = targetType?.toUpperCase();
        // Any type can cast to TEXT/VARCHAR/CHAR (string representation)
        if (TypeSystem.isText(dst)) return true;
        // TEXT can cast to anything (value validation at runtime)
        if (TypeSystem.isText(src)) return true;
        // Numeric ↔ Numeric
        if (TypeSystem.isNumeric(src) && TypeSystem.isNumeric(dst)) return true;
        // Boolean ↔ Integer
        if (TypeSystem.isBoolean(src) && TypeSystem.isNumeric(dst)) return true;
        if (TypeSystem.isNumeric(src) && TypeSystem.isBoolean(dst)) return true;
        // Same category
        if (TypeSystem.isTemporal(src) && TypeSystem.isTemporal(dst)) return true;
        // JSON <-> JSONB
        if (TypeSystem.isJson(src) && TypeSystem.isJson(dst)) return true;
        // Typed ARRAY <-> Typed ARRAY
        if (TypeSystem.isArrayType(src) && TypeSystem.isArrayType(dst)) {
            const se = TypeSystem.getArrayElementType(src);
            const de = TypeSystem.getArrayElementType(dst);
            if (se === 'ANY' || de === 'ANY' || se === 'NULL' || se === 'UNKNOWN') return true;
            return this._isCastable(se, de);
        }
        if (src === dst) return true;
        return false;
    }

    promoteNumericTypes(leftType, rightType) {
        if (leftType === 'DOUBLE PRECISION' || rightType === 'DOUBLE PRECISION') return 'DOUBLE PRECISION';
        if (leftType === 'REAL' || rightType === 'REAL') return 'REAL';
        if (['NUMERIC', 'DECIMAL'].includes(leftType) || ['NUMERIC', 'DECIMAL'].includes(rightType)) return 'NUMERIC';
        if (leftType === 'BIGINT' || rightType === 'BIGINT') return 'BIGINT';
        return 'INTEGER';
    }

    inferCommonType(types) {
        const validTypes = types.filter(t => t && t !== 'NULL' && t !== 'UNKNOWN');
        if (validTypes.length === 0) return 'UNKNOWN';

        if (validTypes.every(t => t === validTypes[0])) return validTypes[0];

        const allNumeric = validTypes.every(t => TypeSystem.isNumeric(t));
        if (allNumeric) {
            return validTypes.reduce((acc, curr) => this.promoteNumericTypes(acc, curr));
        }

        const allText = validTypes.every(t => TypeSystem.isText(t));
        if (allText) return 'TEXT';

        const allTemporal = validTypes.every(t => TypeSystem.isTemporal(t));
        if (allTemporal) {
            if (validTypes.includes('TIMESTAMPTZ')) return 'TIMESTAMPTZ';
            if (validTypes.includes('TIMESTAMP')) return 'TIMESTAMP';
            return validTypes[0];
        }

        const uniqueTypes = [...new Set(validTypes)];
        throw new ValidationError(`COALESCE types ${uniqueTypes.join(' and ')} cannot be matched`, '42804');
    }

    hasAggregates(expr) {
        if (!expr) return false;
        if (expr.type === 'BoundFunction' && expr.isAggregate) return true;
        if (expr.type === 'BoundFunction' && expr.filter && this.hasAggregates(expr.filter)) return true;
        if (expr.type === 'BoundWindowFunction') {
            return (expr.args || []).some(a => this.hasAggregates(a)) ||
                Boolean(expr.filter && this.hasAggregates(expr.filter)) ||
                (expr.partitionBy || []).some(p => this.hasAggregates(p)) ||
                (expr.orderBy || []).some(o => this.hasAggregates(o.expression));
        }

        // Subquery nodes without outer operands have fully isolated scope
        if (expr.type === 'BoundSubqueryExists' || expr.type === 'BoundScalarSubquery') {
            return false;
        }

        // IN, ANY, ALL have an outer-scope left operand that must be checked,
        // but their inner subquery scope is isolated
        if (expr.type === 'BoundSubqueryIn' || expr.type === 'BoundSubqueryAny' || expr.type === 'BoundSubqueryAll') {
            return this.hasAggregates(expr.left);
        }

        if (expr.type === 'BoundCastExpression') {
            return this.hasAggregates(expr.expression);
        }

        if (expr.type === 'BoundArrayLiteral') {
            return (expr.elements || []).some(el => this.hasAggregates(el));
        }

        if (expr.type === 'BoundSubscriptExpression') {
            return this.hasAggregates(expr.target) || this.hasAggregates(expr.index);
        }

        if (expr.type === 'BoundCoalesceExpression') {
            return expr.arguments.some(arg => this.hasAggregates(arg));
        }

        if (expr.type === 'BoundNullIfExpression') {
            return this.hasAggregates(expr.left) || this.hasAggregates(expr.right);
        }

        if (expr.type === 'BoundBetweenExpression') {
            return this.hasAggregates(expr.left) ||
                this.hasAggregates(expr.lowerBound) ||
                this.hasAggregates(expr.upperBound);
        }

        if (expr.type === 'BoundIsNullExpression' || expr.type === 'BoundIsBooleanTestExpression') {
            return this.hasAggregates(expr.left);
        }

        if (expr.type === 'BoundIsDistinctFromExpression') {
            return this.hasAggregates(expr.left) || this.hasAggregates(expr.right);
        }

        if (expr.type === 'BoundArrayQuantifiedExpression') {
            return this.hasAggregates(expr.left) || this.hasAggregates(expr.arrayExpr);
        }

        if (expr.type === 'BoundAtTimeZoneExpression') {
            return this.hasAggregates(expr.expression) || this.hasAggregates(expr.timezone);
        }

        if (expr.type === 'BoundInListExpression') {
            return this.hasAggregates(expr.left) ||
                (expr.values || []).some(v => this.hasAggregates(v));
        }

        if (expr.type === 'BoundCaseExpression') {
            return (expr.baseExpression ? this.hasAggregates(expr.baseExpression) : false) ||
                expr.cases.some(c => this.hasAggregates(c.condition) || this.hasAggregates(c.result)) ||
                (expr.elseResult ? this.hasAggregates(expr.elseResult) : false);
        }

        if (expr.left && this.hasAggregates(expr.left)) return true;
        if (expr.right && this.hasAggregates(expr.right)) return true;
        if (expr.args && expr.args.some(arg => this.hasAggregates(arg))) return true;

        return false;
    }

    /**
     * Checks recursively whether a bound expression contains any window function call
     * within the current query scope (stopping at nested subqueries).
     * @param {Object|null|undefined} expr - Bound expression node
     * @returns {boolean}
     */
    hasWindowFunctions(expr) {
        if (!expr || typeof expr !== 'object') return false;
        if (expr.type === 'BoundWindowFunction' || expr.type === 'WINDOW_FUNCTION_EXPRESSION') return true;
        if (expr.type === 'BoundSubqueryExists' || expr.type === 'BoundScalarSubquery') return false;
        if (expr.type === 'BoundSubqueryIn' || expr.type === 'BoundSubqueryAny' || expr.type === 'BoundSubqueryAll') {
            return this.hasWindowFunctions(expr.left);
        }
        if (expr.type === 'BoundCastExpression') return this.hasWindowFunctions(expr.expression);
        if (expr.type === 'BoundArrayLiteral') return (expr.elements || []).some(el => this.hasWindowFunctions(el));
        if (expr.type === 'BoundSubscriptExpression') {
            return this.hasWindowFunctions(expr.target) || this.hasWindowFunctions(expr.index);
        }
        if (expr.type === 'BoundCoalesceExpression') return expr.arguments.some(arg => this.hasWindowFunctions(arg));
        if (expr.type === 'BoundNullIfExpression') {
            return this.hasWindowFunctions(expr.left) || this.hasWindowFunctions(expr.right);
        }
        if (expr.type === 'BoundBetweenExpression') {
            return this.hasWindowFunctions(expr.left) ||
                this.hasWindowFunctions(expr.lowerBound) ||
                this.hasWindowFunctions(expr.upperBound);
        }
        if (expr.type === 'BoundIsNullExpression' || expr.type === 'BoundIsBooleanTestExpression') {
            return this.hasWindowFunctions(expr.left);
        }
        if (expr.type === 'BoundIsDistinctFromExpression') {
            return this.hasWindowFunctions(expr.left) || this.hasWindowFunctions(expr.right);
        }
        if (expr.type === 'BoundArrayQuantifiedExpression') {
            return this.hasWindowFunctions(expr.left) || this.hasWindowFunctions(expr.arrayExpr);
        }
        if (expr.type === 'BoundAtTimeZoneExpression') {
            return this.hasWindowFunctions(expr.expression) || this.hasWindowFunctions(expr.timezone);
        }
        if (expr.type === 'BoundInListExpression') {
            return this.hasWindowFunctions(expr.left) || (expr.values || []).some(v => this.hasWindowFunctions(v));
        }
        if (expr.type === 'BoundCaseExpression') {
            return (expr.baseExpression ? this.hasWindowFunctions(expr.baseExpression) : false) ||
                expr.cases.some(c => this.hasWindowFunctions(c.condition) || this.hasWindowFunctions(c.result)) ||
                (expr.elseResult ? this.hasWindowFunctions(expr.elseResult) : false);
        }
        if (expr.type === 'BoundFunction') {
            return (expr.args || []).some(arg => this.hasWindowFunctions(arg)) ||
                Boolean(expr.filter && this.hasWindowFunctions(expr.filter));
        }
        if (expr.left && this.hasWindowFunctions(expr.left)) return true;
        if (expr.right && this.hasWindowFunctions(expr.right)) return true;
        if (expr.args && expr.args.some(arg => this.hasWindowFunctions(arg))) return true;
        return false;
    }

    /**
     * Structural equality check for bound expression trees.
     * @param {Object} a - First bound expression
     * @param {Object} b - Second bound expression
     * @returns {boolean}
     */
    areBoundExpressionsEqual(a, b) {
        if (!a || !b) return a === b;
        if (a.type !== b.type) return false;

        if (a.type === 'BoundStar') return true;

        if (a.type === 'BoundColumn') {
            return a.column?.toLowerCase() === b.column?.toLowerCase() &&
                a.table?.toLowerCase() === b.table?.toLowerCase() &&
                (a.schema?.toLowerCase() ?? null) === (b.schema?.toLowerCase() ?? null);
        }
        if (a.type === 'BoundLiteral') {
            return a.value === b.value && a.dataType === b.dataType;
        }
        if (a.type === 'BoundParameter') {
            return a.index === b.index;
        }
        if (a.type === 'BoundBinaryExpression') {
            return a.operator === b.operator &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundExpressionsEqual(a.right, b.right);
        }
        if (a.type === 'BoundUnaryExpression') {
            return a.operator === b.operator &&
                this.areBoundExpressionsEqual(a.right, b.right);
        }
        if (a.type === 'BoundFunction') {
            const aOrder = a.orderBy || [];
            const bOrder = b.orderBy || [];
            return a.name?.toUpperCase() === b.name?.toUpperCase() &&
                Boolean(a.distinct) === Boolean(b.distinct) &&
                this.areBoundExpressionsEqual(a.filter || null, b.filter || null) &&
                a.args.length === b.args.length &&
                a.args.every((arg, i) => this.areBoundExpressionsEqual(arg, b.args[i])) &&
                aOrder.length === bOrder.length &&
                aOrder.every((o, i) =>
                    (o.direction || o.order || 'ASC') === (bOrder[i].direction || bOrder[i].order || 'ASC') &&
                    (o.nullsOrder ?? null) === (bOrder[i].nullsOrder ?? null) &&
                    this.areBoundExpressionsEqual(o.expression, bOrder[i].expression)
                ) &&
                this.areBoundExpressionsEqual(a.filter || null, b.filter || null);
        }
        if (a.type === 'BoundWindowFunction') {
            if (a.name?.toUpperCase() !== b.name?.toUpperCase()) return false;
            if (!this.areBoundExpressionsEqual(a.filter || null, b.filter || null)) return false;
            if ((a.args?.length || 0) !== (b.args?.length || 0)) return false;
            if (!a.args.every((arg, i) => this.areBoundExpressionsEqual(arg, b.args[i]))) return false;
            const ap = a.partitionBy || [];
            const bp = b.partitionBy || [];
            if (ap.length !== bp.length || !ap.every((p, i) => this.areBoundExpressionsEqual(p, bp[i]))) return false;
            const ao = a.orderBy || [];
            const bo = b.orderBy || [];
            if (ao.length !== bo.length) return false;
            if (!ao.every((o, i) =>
                o.direction === bo[i].direction &&
                o.nullsOrder === bo[i].nullsOrder &&
                this.areBoundExpressionsEqual(o.expression, bo[i].expression)
            )) {
                return false;
            }
            const af = a.frame || {};
            const bf = b.frame || {};
            return af.mode === bf.mode &&
                af.start?.type === bf.start?.type &&
                this.areBoundExpressionsEqual(af.start?.offset || null, bf.start?.offset || null) &&
                af.end?.type === bf.end?.type &&
                this.areBoundExpressionsEqual(af.end?.offset || null, bf.end?.offset || null);
        }
        if (a.type === 'BoundCastExpression') {
            return a.targetType?.dataType === b.targetType?.dataType &&
                a.targetType?.maxLength === b.targetType?.maxLength &&
                (a.targetType?.precision ?? null) === (b.targetType?.precision ?? null) &&
                (a.targetType?.scale ?? null) === (b.targetType?.scale ?? null) &&
                this.areBoundExpressionsEqual(a.expression, b.expression);
        }
        if (a.type === 'BoundAtTimeZoneExpression') {
            return this.areBoundExpressionsEqual(a.expression, b.expression) &&
                this.areBoundExpressionsEqual(a.timezone, b.timezone);
        }
        if (a.type === 'BoundArrayLiteral') {
            const aElems = a.elements || [];
            const bElems = b.elements || [];
            return a.elementType === b.elementType &&
                aElems.length === bElems.length &&
                aElems.every((el, i) => this.areBoundExpressionsEqual(el, bElems[i]));
        }
        if (a.type === 'BoundSubscriptExpression') {
            return this.areBoundExpressionsEqual(a.target, b.target) &&
                this.areBoundExpressionsEqual(a.index, b.index);
        }
        if (a.type === 'BoundCoalesceExpression') {
            return a.arguments.length === b.arguments.length &&
                a.arguments.every((arg, i) => this.areBoundExpressionsEqual(arg, b.arguments[i]));
        }
        if (a.type === 'BoundNullIfExpression') {
            return this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundExpressionsEqual(a.right, b.right);
        }
        if (a.type === 'BoundBetweenExpression') {
            return this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundExpressionsEqual(a.lowerBound, b.lowerBound) &&
                this.areBoundExpressionsEqual(a.upperBound, b.upperBound);
        }
        if (a.type === 'BoundIsNullExpression') {
            return Boolean(a.isNot) === Boolean(b.isNot) &&
                this.areBoundExpressionsEqual(a.left, b.left);
        }
        if (a.type === 'BoundIsDistinctFromExpression') {
            return Boolean(a.isNot) === Boolean(b.isNot) &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundExpressionsEqual(a.right, b.right);
        }
        if (a.type === 'BoundIsBooleanTestExpression') {
            return a.target === b.target &&
                Boolean(a.isNot) === Boolean(b.isNot) &&
                this.areBoundExpressionsEqual(a.left, b.left);
        }
        if (a.type === 'BoundArrayQuantifiedExpression') {
            return a.operator === b.operator &&
                a.quantifier === b.quantifier &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundExpressionsEqual(a.arrayExpr, b.arrayExpr);
        }
        if (a.type === 'BoundInListExpression') {
            const aVals = a.values || [];
            const bVals = b.values || [];
            return Boolean(a.negated) === Boolean(b.negated) &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                aVals.length === bVals.length &&
                aVals.every((v, i) => this.areBoundExpressionsEqual(v, bVals[i]));
        }
        if (a.type === 'BoundCaseExpression') {
            return this.areBoundExpressionsEqual(a.baseExpression, b.baseExpression) &&
                a.cases.length === b.cases.length &&
                a.cases.every((c, i) =>
                    this.areBoundExpressionsEqual(c.condition, b.cases[i].condition) &&
                    this.areBoundExpressionsEqual(c.result, b.cases[i].result)
                ) &&
                this.areBoundExpressionsEqual(a.elseResult, b.elseResult);
        }
        if (a.type === 'BoundScalarSubquery' || a.type === 'BoundSubqueryExists') {
            return this.areBoundSelectsEqual(a.subquery, b.subquery);
        }
        if (a.type === 'BoundSubqueryIn') {
            return Boolean(a.negated) === Boolean(b.negated) &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundSelectsEqual(a.subquery, b.subquery);
        }
        if (a.type === 'BoundSubqueryAny' || a.type === 'BoundSubqueryAll') {
            return a.operator === b.operator &&
                this.areBoundExpressionsEqual(a.left, b.left) &&
                this.areBoundSelectsEqual(a.subquery, b.subquery);
        }
        return false;
    }

    /**
     * Structural equality check for bound SELECT nodes (used for GROUP BY matching).
     * @param {Object} a - First BoundSelect node.
     * @param {Object} b - Second BoundSelect node.
     * @returns {boolean}
     */
    areBoundSelectsEqual(a, b) {
        if (!a || !b) return a === b;
        if (a.type !== b.type || a.type !== 'BoundSelect') return false;
        if (Boolean(a.distinct) !== Boolean(b.distinct)) return false;

        const aDistinctOn = a.distinctOn || [];
        const bDistinctOn = b.distinctOn || [];
        if (Boolean(a.distinctOn) !== Boolean(b.distinctOn) || aDistinctOn.length !== bDistinctOn.length) return false;
        if (!aDistinctOn.every((d, i) => this.areBoundExpressionsEqual(d, bDistinctOn[i]))) return false;

        if (!this.areBoundFromsEqual(a.from, b.from)) return false;
        if ((a.selectList?.length || 0) !== (b.selectList?.length || 0)) return false;
        if (!a.selectList.every((s, i) =>
            this.areBoundExpressionsEqual(s.boundExpression, b.selectList[i].boundExpression)
        )) {
            return false;
        }
        if (!this.areBoundExpressionsEqual(a.where, b.where)) return false;

        const aGroup = a.groupBy || [];
        const bGroup = b.groupBy || [];
        if (Boolean(a.groupBy) !== Boolean(b.groupBy) || aGroup.length !== bGroup.length) return false;
        if (!aGroup.every((g, i) => this.areBoundExpressionsEqual(g, bGroup[i]))) return false;

        if (!this.areBoundExpressionsEqual(a.having, b.having)) return false;

        const aOrder = a.orderBy || [];
        const bOrder = b.orderBy || [];
        if (Boolean(a.orderBy) !== Boolean(b.orderBy) || aOrder.length !== bOrder.length) return false;
        if (!aOrder.every((o, i) =>
            o.direction === bOrder[i].direction &&
            (o.nullsOrder ?? null) === (bOrder[i].nullsOrder ?? null) &&
            this.areBoundExpressionsEqual(o.expression, bOrder[i].expression)
        )) {
            return false;
        }

        return this.areBoundExpressionsEqual(a.limit, b.limit) &&
            this.areBoundExpressionsEqual(a.offset, b.offset);
    }

    /**
     * Structural equality check for bound FROM nodes.
     * @param {Object} a - First bound FROM node.
     * @param {Object} b - Second bound FROM node.
     * @returns {boolean}
     */
    areBoundFromsEqual(a, b) {
        if (!a || !b) return a === b;
        if (a.type !== b.type) return false;

        if (a.type === 'BoundTable') {
            return (a.schema || null) === (b.schema || null) &&
                a.table?.toLowerCase() === b.table?.toLowerCase() &&
                (a.alias?.toLowerCase() || null) === (b.alias?.toLowerCase() || null);
        }
        if (a.type === 'BoundJoin') {
            return a.joinType === b.joinType &&
                this.areBoundFromsEqual(a.left, b.left) &&
                this.areBoundFromsEqual(a.right, b.right) &&
                this.areBoundExpressionsEqual(a.condition, b.condition);
        }
        return false;
    }
}

const OP_CANONICAL_MAP = new Map([
    ['=', '='], ['EQUAL', '='],
    ['<>', '<>'], ['!=', '<>'], ['NOT_EQUAL', '<>'],
    ['<', '<'], ['LESS_THAN', '<'],
    ['<=', '<='], ['LESS_THAN_OR_EQUAL', '<='],
    ['>', '>'], ['MORE_THAN', '>'], ['GREATER_THAN', '>'],
    ['>=', '>='], ['GREATER_THAN_OR_EQUAL', '>=']
]);

function normalizeBinaryOp(op) {
    return OP_CANONICAL_MAP.get(op) || op;
}

/**
 * Compares two bound expression trees for structural equivalence within a single-table
 * context, ignoring table/alias qualifiers on `BoundColumn` nodes and normalizing operator aliases.
 * @param {Object|null} a - First bound expression
 * @param {Object|null} b - Second bound expression
 * @returns {boolean}
 */
export function areBoundExpressionsEquivalentForTable(a, b) {
    if (!a || !b) return a === b;
    if (a.type !== b.type) return false;

    if (a.type === 'BoundColumn') {
        return a.column?.toLowerCase() === b.column?.toLowerCase();
    }
    if (a.type === 'BoundLiteral') {
        if (a.dataType?.toLowerCase() !== b.dataType?.toLowerCase()) return false;
        if (a.value === b.value) return true;
        if (a.value !== null && b.value !== null && a.value !== undefined && b.value !== undefined) {
            try {
                return compareValues(a.value, b.value) === 0;
            } catch {
                return false;
            }
        }
        return false;
    }
    if (a.type === 'BoundParameter') {
        return a.index === b.index;
    }
    if (a.type === 'BoundBinaryExpression') {
        const opA = normalizeBinaryOp(a.operator);
        const opB = normalizeBinaryOp(b.operator);
        if (opA !== opB) return false;
        return areBoundExpressionsEquivalentForTable(a.left, b.left) &&
            areBoundExpressionsEquivalentForTable(a.right, b.right);
    }
    if (a.type === 'BoundUnaryExpression') {
        return a.operator === b.operator &&
            areBoundExpressionsEquivalentForTable(a.right || a.operand, b.right || b.operand);
    }
    if (a.type === 'BoundFunction') {
        const argsA = a.args || [];
        const argsB = b.args || [];
        return a.name?.toUpperCase() === b.name?.toUpperCase() &&
            Boolean(a.distinct) === Boolean(b.distinct) &&
            argsA.length === argsB.length &&
            argsA.every((arg, i) => areBoundExpressionsEquivalentForTable(arg, argsB[i])) &&
            areBoundExpressionsEquivalentForTable(a.filter || null, b.filter || null);
    }
    if (a.type === 'BoundCastExpression') {
        return a.targetType?.dataType?.toLowerCase() === b.targetType?.dataType?.toLowerCase() &&
            areBoundExpressionsEquivalentForTable(a.expression, b.expression);
    }
    if (a.type === 'BoundCoalesceExpression') {
        const argsA = a.arguments || [];
        const argsB = b.arguments || [];
        return argsA.length === argsB.length &&
            argsA.every((arg, i) => areBoundExpressionsEquivalentForTable(arg, argsB[i]));
    }
    if (a.type === 'BoundNullIfExpression') {
        return areBoundExpressionsEquivalentForTable(a.left, b.left) &&
            areBoundExpressionsEquivalentForTable(a.right, b.right);
    }
    if (a.type === 'BoundIsNullExpression' || a.type === 'BoundIsBooleanTestExpression') {
        return Boolean(a.isNot) === Boolean(b.isNot) &&
            a.target === b.target &&
            areBoundExpressionsEquivalentForTable(a.left, b.left);
    }
    if (a.type === 'BoundIsDistinctFromExpression') {
        return Boolean(a.isNot) === Boolean(b.isNot) &&
            areBoundExpressionsEquivalentForTable(a.left, b.left) &&
            areBoundExpressionsEquivalentForTable(a.right, b.right);
    }
    if (a.type === 'BoundBetweenExpression') {
        return Boolean(a.negated) === Boolean(b.negated) &&
            areBoundExpressionsEquivalentForTable(a.left, b.left) &&
            areBoundExpressionsEquivalentForTable(a.lowerBound, b.lowerBound) &&
            areBoundExpressionsEquivalentForTable(a.upperBound, b.upperBound);
    }
    if (a.type === 'BoundInListExpression') {
        const va = a.values || [];
        const vb = b.values || [];
        return Boolean(a.negated) === Boolean(b.negated) &&
            areBoundExpressionsEquivalentForTable(a.left, b.left) &&
            va.length === vb.length &&
            va.every((v, i) => areBoundExpressionsEquivalentForTable(v, vb[i]));
    }
    if (a.type === 'BoundCaseExpression') {
        const ca = a.cases || [];
        const cb = b.cases || [];
        return areBoundExpressionsEquivalentForTable(a.baseExpression || null, b.baseExpression || null) &&
            areBoundExpressionsEquivalentForTable(a.elseResult || null, b.elseResult || null) &&
            ca.length === cb.length &&
            ca.every((c, i) =>
                areBoundExpressionsEquivalentForTable(c.condition, cb[i].condition) &&
                areBoundExpressionsEquivalentForTable(c.result, cb[i].result)
            );
    }
    if (a.type === 'BoundSubscriptExpression') {
        return areBoundExpressionsEquivalentForTable(a.target, b.target) &&
            areBoundExpressionsEquivalentForTable(a.index, b.index);
    }
    if (a.type === 'BoundAtTimeZoneExpression') {
        return areBoundExpressionsEquivalentForTable(a.expression, b.expression) &&
            areBoundExpressionsEquivalentForTable(a.timezone, b.timezone);
    }
    if (a.type === 'BoundLikeExpression') {
        return a.operator === b.operator &&
            areBoundExpressionsEquivalentForTable(a.left || a.expression, b.left || b.expression) &&
            areBoundExpressionsEquivalentForTable(a.right || a.pattern, b.right || b.pattern);
    }
    return false;
}

function splitAndConjunctsLocal(expr, out = []) {
    if (!expr) return out;
    if (expr.type === 'BoundBinaryExpression' && expr.operator === 'AND') {
        splitAndConjunctsLocal(expr.left, out);
        splitAndConjunctsLocal(expr.right, out);
    } else {
        out.push(expr);
    }
    return out;
}

function resolveConstValueForImplication(node, params) {
    if (!node) return { ok: false };
    if (node.type === 'BoundLiteral') {
        return { ok: true, value: node.value };
    }
    if (node.type === 'BoundParameter') {
        if (!Array.isArray(params)) return { ok: false };
        try {
            return { ok: true, value: resolveParameterValue(node, params) };
        } catch {
            return { ok: false };
        }
    }
    if (node.type === 'BoundUnaryExpression' && ['-', '+', 'MINUS', 'PLUS'].includes(node.operator) && node.right?.type === 'BoundLiteral') {
        const v = node.right.value;
        if (typeof v === 'number' || typeof v === 'bigint') {
            const neg = node.operator === '-' || node.operator === 'MINUS';
            return { ok: true, value: neg ? -v : v };
        }
    }
    return { ok: false };
}

function extractSimpleTargetPredicate(expr, params) {
    if (!expr) return null;
    if (expr.type === 'BoundColumn' && TypeSystem.isBoolean(expr.dataType)) {
        return { target: expr, op: '=', value: true, hasValue: true };
    }
    if (expr.type === 'BoundUnaryExpression' && expr.operator === 'NOT' && expr.right?.type === 'BoundColumn' && TypeSystem.isBoolean(expr.right.dataType)) {
        return { target: expr.right, op: '=', value: false, hasValue: true };
    }
    if (expr.type === 'BoundIsBooleanTestExpression') {
        if (expr.target === 'TRUE' && !expr.isNot) {
            return { target: expr.left, op: '=', value: true, hasValue: true };
        }
        if (expr.target === 'FALSE' && !expr.isNot) {
            return { target: expr.left, op: '=', value: false, hasValue: true };
        }
        if (expr.target === 'UNKNOWN' && expr.isNot) {
            return { target: expr.left, op: 'IS_NOT_NULL', hasValue: false };
        }
        return null;
    }
    if (expr.type === 'BoundIsNullExpression') {
        return { target: expr.left, op: expr.isNot ? 'IS_NOT_NULL' : 'IS_NULL', hasValue: false };
    }
    if (expr.type === 'BoundBetweenExpression' && !expr.negated) {
        const lo = resolveConstValueForImplication(expr.lowerBound, params);
        const hi = resolveConstValueForImplication(expr.upperBound, params);
        if (lo.ok && hi.ok && lo.value !== null && hi.value !== null) {
            return { target: expr.left, op: 'BETWEEN', lo: lo.value, hi: hi.value, hasValue: true };
        }
        return null;
    }
    if (expr.type === 'BoundInListExpression' && !expr.negated && Array.isArray(expr.values) && expr.values.length > 0) {
        const vals = [];
        for (const item of expr.values) {
            const r = resolveConstValueForImplication(item, params);
            if (!r.ok) return null;
            if (r.value !== null && r.value !== undefined) vals.push(r.value);
        }
        if (vals.length === 0) return null;
        return { target: expr.left, op: 'IN', values: vals, hasValue: true };
    }
    if (expr.type === 'BoundBinaryExpression') {
        const op = normalizeBinaryOp(expr.operator);
        if (!['=', '<>', '<', '<=', '>', '>='].includes(op)) return null;
        const rRight = resolveConstValueForImplication(expr.right, params);
        if (rRight.ok && rRight.value !== null && rRight.value !== undefined) {
            return { target: expr.left, op, value: rRight.value, hasValue: true };
        }
        const rLeft = resolveConstValueForImplication(expr.left, params);
        if (rLeft.ok && rLeft.value !== null && rLeft.value !== undefined) {
            const flipMap = { '=': '=', '<>': '<>', '<': '>', '<=': '>=', '>': '<', '>=': '<=' };
            return { target: expr.right, op: flipMap[op], value: rLeft.value, hasValue: true };
        }
    }
    return null;
}

function doesSimpleAtomImply(qAtom, wAtom) {
    if (!qAtom || !wAtom) return false;
    if (!areBoundExpressionsEquivalentForTable(qAtom.target, wAtom.target)) return false;

    if (wAtom.op === 'IS_NOT_NULL') {
        return ['IS_NOT_NULL', '=', '<', '<=', '>', '>=', 'BETWEEN', 'IN'].includes(qAtom.op);
    }
    if (wAtom.op === 'IS_NULL') {
        return qAtom.op === 'IS_NULL';
    }
    if (qAtom.op === 'BETWEEN') {
        return doesSimpleAtomImply({ target: qAtom.target, op: '>=', value: qAtom.lo, hasValue: true }, wAtom) ||
            doesSimpleAtomImply({ target: qAtom.target, op: '<=', value: qAtom.hi, hasValue: true }, wAtom);
    }
    if (qAtom.op === 'IN') {
        return qAtom.values.every(v => doesSimpleAtomImply({ target: qAtom.target, op: '=', value: v, hasValue: true }, wAtom));
    }
    if (!qAtom.hasValue || !wAtom.hasValue) return false;

    let cmp;
    try {
        cmp = compareValues(qAtom.value, wAtom.value);
    } catch {
        return false;
    }

    if (qAtom.op === '=') {
        if (wAtom.op === '=') return cmp === 0;
        if (wAtom.op === '<>') return cmp !== 0;
        if (wAtom.op === '>') return cmp > 0;
        if (wAtom.op === '>=') return cmp >= 0;
        if (wAtom.op === '<') return cmp < 0;
        if (wAtom.op === '<=') return cmp <= 0;
    }
    if (qAtom.op === '>') {
        if (wAtom.op === '>' || wAtom.op === '>=') return cmp >= 0;
        if (wAtom.op === '<>') return cmp >= 0;
    }
    if (qAtom.op === '>=') {
        if (wAtom.op === '>=') return cmp >= 0;
        if (wAtom.op === '>' || wAtom.op === '<>') return cmp > 0;
    }
    if (qAtom.op === '<') {
        if (wAtom.op === '<' || wAtom.op === '<=') return cmp <= 0;
        if (wAtom.op === '<>') return cmp <= 0;
    }
    if (qAtom.op === '<=') {
        if (wAtom.op === '<=') return cmp <= 0;
        if (wAtom.op === '<' || wAtom.op === '<>') return cmp < 0;
    }
    if (qAtom.op === '<>' && wAtom.op === '<>') {
        return cmp === 0;
    }
    return false;
}

/**
 * Checks whether a query `WHERE` condition logically implies a partial index's `WHERE` predicate.
 * Used by both `Optimizer` (partial index scan eligibility) and `Binder` (`ON CONFLICT (...) WHERE ...` inference).
 * @param {Object|null} condition - Query filter / ON CONFLICT target WHERE predicate
 * @param {Object|null} indexPredicate - Bound partial index `whereClause.bound`
 * @param {Array<*>|null} [params=null] - Optional query parameters
 * @returns {boolean}
 */
export function doesConditionImplyIndexPredicate(condition, indexPredicate, params = null) {
    if (!indexPredicate) return true;
    if (!condition) return false;

    // Handle top-level OR in query condition: (A OR B) implies W iff both A and B imply W
    if (condition.type === 'BoundBinaryExpression' && condition.operator === 'OR') {
        return doesConditionImplyIndexPredicate(condition.left, indexPredicate, params) &&
            doesConditionImplyIndexPredicate(condition.right, indexPredicate, params);
    }

    const requiredConjuncts = splitAndConjunctsLocal(indexPredicate);
    const queryConjuncts = splitAndConjunctsLocal(condition);

    for (const wConj of requiredConjuncts) {
        let satisfied = false;
        const wAtom = extractSimpleTargetPredicate(wConj, null);
        for (const qConj of queryConjuncts) {
            if (areBoundExpressionsEquivalentForTable(qConj, wConj)) {
                satisfied = true;
                break;
            }
            if (qConj.type === 'BoundBinaryExpression' && qConj.operator === 'OR') {
                if (doesConditionImplyIndexPredicate(qConj, wConj, params)) {
                    satisfied = true;
                    break;
                }
            }
            if (wAtom) {
                const qAtom = extractSimpleTargetPredicate(qConj, params);
                if (qAtom && doesSimpleAtomImply(qAtom, wAtom)) {
                    satisfied = true;
                    break;
                }
            }
        }
        if (!satisfied) return false;
    }
    return true;
}
