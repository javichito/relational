import { EnumValue, isEnumValue } from '../execution-engine/ValueUtils.js';

/**
 * Converts an expression AST node into a JSON-safe structure, preserving BigInt literals
 * using `{ __bigint: "..." }` tags so `MANIFEST` serialization never throws.
 * @param {*} node - AST node, array, or primitive value
 * @returns {*} JSON-safe representation
 */
export function serializeDefaultExpr(node) {
    if (node === null || node === undefined) return node;
    if (typeof node === 'bigint') {
        return { __bigint: node.toString() };
    }
    if (isEnumValue(node)) {
        return {
            __enum: true,
            label: node.label,
            sortOrder: node.sortOrder,
            ...(node.typeName ? { typeName: node.typeName } : {}),
            ...(node.typeOid != null ? { typeOid: node.typeOid } : {})
        };
    }
    if (Array.isArray(node)) {
        return node.map(serializeDefaultExpr);
    }
    if (typeof node === 'object') {
        const out = {};
        for (const [k, v] of Object.entries(node)) {
            out[k] = serializeDefaultExpr(v);
        }
        return out;
    }
    return node;
}

/**
 * Restores a JSON-serialized expression AST node back to runtime form, reviving
 * `{ __bigint: "..." }` tags back into native `BigInt` values.
 * @param {*} node - Serialized AST node, array, or primitive value
 * @returns {*} Runtime AST representation
 */
export function deserializeDefaultExpr(node) {
    if (node === null || node === undefined) return node;
    if (Array.isArray(node)) {
        return node.map(deserializeDefaultExpr);
    }
    if (typeof node === 'object') {
        if (Object.keys(node).length === 1 && Object.hasOwn(node, '__bigint')) {
            return BigInt(node.__bigint);
        }
        if (node.__enum === true) {
            return new EnumValue(node.label, node.sortOrder, node.typeName ?? null, node.typeOid ?? null);
        }
        const out = {};
        for (const [k, v] of Object.entries(node)) {
            out[k] = deserializeDefaultExpr(v);
        }
        return out;
    }
    return node;
}

const BINARY_OP_SYMBOLS = {
    PLUS: '+',
    MINUS: '-',
    ASTERISK: '*',
    SLASH: '/',
    EQUAL: '=',
    NOT_EQUAL: '<>',
    LESS_THAN: '<',
    LESS_THAN_OR_EQUAL: '<=',
    MORE_THAN: '>',
    GREATER_THAN_OR_EQUAL: '>='
};

/**
 * Formats a column `DEFAULT` AST expression as a readable SQL string for
 * `information_schema.columns.column_default`.
 * @param {Object|null|undefined} expr - Default expression AST node
 * @returns {string|null} SQL representation or null if absent
 */
export function formatDefaultExpr(expr) {
    if (!expr) return null;
    if (typeof expr === 'string') return expr;
    switch (expr.type) {
        case 'IDENTIFIER':
            return String(expr.value ?? '');
        case 'SCOPED_IDENTIFIER':
            return expr.schema ? `${expr.schema}.${expr.table}.${expr.attribute}` : `${expr.table}.${expr.attribute}`;
        case 'LITERAL':
            if (expr.value === null || expr.value === undefined) return 'NULL';
            if (typeof expr.value === 'string' && expr.dataType !== 'NUMERIC' && expr.dataType !== 'DECIMAL') {
                return `'${expr.value.replace(/'/g, "''")}'`;
            }
            if (typeof expr.value === 'boolean') return expr.value ? 'true' : 'false';
            return String(expr.value);
        case 'TYPED_LITERAL':
            return `${expr.dataType} '${String(expr.value).replace(/'/g, "''")}'`;
        case 'FUNCTION_CALL': {
            const upper = expr.functionName.toUpperCase();
            const args = expr.arguments || [];
            if (['CURRENT_TIMESTAMP', 'CURRENT_DATE', 'CURRENT_TIME'].includes(upper) && args.length === 0) {
                return upper;
            }
            return `${expr.functionName.toLowerCase()}(${args.map(formatDefaultExpr).join(', ')})`;
        }
        case 'UNARY_EXPRESSION': {
            const inner = formatDefaultExpr(expr.right);
            if (expr.operator === 'MINUS' || expr.operator === '-') return `-${inner}`;
            if (expr.operator === 'PLUS' || expr.operator === '+') return `+${inner}`;
            return `${expr.operator} ${inner}`;
        }
        case 'BINARY_EXPRESSION': {
            const sym = BINARY_OP_SYMBOLS[expr.operator] || expr.operator;
            return `(${formatDefaultExpr(expr.left)} ${sym} ${formatDefaultExpr(expr.right)})`;
        }
        case 'IS_NULL_EXPRESSION':
            return `(${formatDefaultExpr(expr.left)} IS ${expr.isNot ? 'NOT ' : ''}NULL)`;
        case 'BETWEEN_EXPRESSION':
            return `(${formatDefaultExpr(expr.left)} BETWEEN ${formatDefaultExpr(expr.lowerBound)} AND ${formatDefaultExpr(expr.upperBound)})`;
        case 'IN_LIST_EXPRESSION':
            return `(${formatDefaultExpr(expr.left)} ${expr.negated ? 'NOT ' : ''}IN (${(expr.values || []).map(formatDefaultExpr).join(', ')}))`;
        case 'CAST_EXPRESSION': {
            const target = expr.targetType?.dataType ? expr.targetType.dataType.toLowerCase() : 'text';
            return `${formatDefaultExpr(expr.expression)}::${target}`;
        }
        case 'AT_TIME_ZONE_EXPRESSION':
            return `(${formatDefaultExpr(expr.expression)} AT TIME ZONE ${formatDefaultExpr(expr.timezone)})`;
        case 'COALESCE_EXPRESSION':
            return `COALESCE(${(expr.arguments || []).map(formatDefaultExpr).join(', ')})`;
        case 'NULLIF_EXPRESSION':
            return `NULLIF(${formatDefaultExpr(expr.left)}, ${formatDefaultExpr(expr.right)})`;
        default:
            return String(expr.value ?? '');
    }
}

/**
 * ColumnDescriptor - Encapsulates column metadata.
 * 
 * Immutable value object representing a column's schema definition.
 */
export class ColumnDescriptor {
    /**
     * @param {Object} def - Column definition
     * @param {string} def.name - Column name
     * @param {string} def.dataType - Data type (INTEGER, TEXT, etc.)
     * @param {boolean} [def.notNull=false] - NOT NULL constraint
     * @param {boolean} [def.primaryKey=false] - Is primary key column
     * @param {number} [def.maxLength] - Max length for VARCHAR/CHAR
     * @param {number} [def.precision] - Precision for NUMERIC/DECIMAL
     * @param {number} [def.scale] - Scale for NUMERIC/DECIMAL
     * @param {Object|null} [def.defaultExpr=null] - Structured AST node for column DEFAULT expression
     * @param {boolean} [def.hasDefault] - Whether the column defines an explicit DEFAULT expression
     * @param {*} [def.default] - Optional legacy literal default value
     */
    constructor(def) {
        this.name = def.name;
        this.dataType = def.dataType;
        this.notNull = def.notNull ?? false;
        this.primaryKey = def.primaryKey ?? false;

        const baseType = String(def.dataType || '').replace(/\[\]$/, '').toUpperCase();
        if (baseType === 'NUMERIC' || baseType === 'DECIMAL') {
            // Backward compatibility: older manifests stored NUMERIC precision in `maxLength`.
            const rawPrecision = def.precision ?? def.maxLength ?? null;
            this.precision = rawPrecision !== null && rawPrecision !== undefined ? rawPrecision : null;
            this.scale = this.precision !== null ? (def.scale ?? 0) : (def.scale ?? null);
            this.maxLength = null;
        } else {
            this.maxLength = def.maxLength ?? null;
            this.precision = null;
            this.scale = null;
        }

        this.isSerial = def.isSerial ?? false;
        this.sequenceName = def.sequenceName ?? null;
        this.enumLabels = Array.isArray(def.enumLabels) ? Object.freeze([...def.enumLabels]) : null;
        this.enumOid = def.enumOid ?? null;

        let defaultExpr = def.defaultExpr !== undefined && def.defaultExpr !== null
            ? deserializeDefaultExpr(def.defaultExpr)
            : null;
        let hasDefault = def.hasDefault ?? (defaultExpr !== null);

        if (!defaultExpr && def.default !== undefined) {
            const raw = def.default;
            let litType = 'NUMBER';
            if (raw === null) litType = 'NULL';
            else if (typeof raw === 'boolean') litType = 'BOOLEAN';
            else if (typeof raw === 'string') litType = 'STRING';
            defaultExpr = { type: 'LITERAL', value: raw, dataType: litType };
            hasDefault = true;
        }

        this.defaultExpr = defaultExpr;
        this.hasDefault = Boolean(hasDefault);
        if (defaultExpr && defaultExpr.type === 'LITERAL') {
            this.default = defaultExpr.value;
        }

        Object.freeze(this);
    }

    /**
     * Serialize this column descriptor for MANIFEST persistence.
     * @returns {Object}
     */
    toJSON() {
        return {
            name: this.name,
            dataType: this.dataType,
            notNull: this.notNull,
            primaryKey: this.primaryKey,
            ...(this.maxLength !== null && { maxLength: this.maxLength }),
            ...(this.precision !== null && { precision: this.precision }),
            ...(this.scale !== null && { scale: this.scale }),
            ...(this.isSerial && { isSerial: true }),
            ...(this.sequenceName !== null && { sequenceName: this.sequenceName }),
            ...(this.enumLabels !== null && { enumLabels: [...this.enumLabels] }),
            ...(this.enumOid !== null && { enumOid: this.enumOid }),
            ...(this.hasDefault && {
                hasDefault: true,
                defaultExpr: serializeDefaultExpr(this.defaultExpr)
            })
        };
    }

    /**
     * Reconstruct a ColumnDescriptor from a MANIFEST JSON object.
     * @param {Object} json
     * @returns {ColumnDescriptor}
     */
    static fromJSON(json) {
        return new ColumnDescriptor(json);
    }
}

/**
 * Computes the PostgreSQL `pg_attribute.atttypmod` value for a column descriptor.
 * Returns `maxLength + 4` for CHAR/VARCHAR, `((precision << 16) | scale) + 4`
 * for NUMERIC/DECIMAL, and `-1` otherwise.
 * @param {ColumnDescriptor|Object} col - Column descriptor
 * @returns {number}
 */
export function computeAttTypmod(col) {
    if (!col) return -1;
    const baseType = String(col.dataType || '').replace(/\[\]$/, '').toUpperCase();
    if (
        baseType === 'CHAR' || baseType === 'CHARACTER' || baseType === 'BPCHAR' ||
        baseType === 'VARCHAR' || baseType === 'CHARACTER VARYING'
    ) {
        return col.maxLength ? col.maxLength + 4 : -1;
    }
    if (baseType === 'NUMERIC' || baseType === 'DECIMAL') {
        const precision = col.precision ?? col.maxLength ?? null;
        if (precision !== null && precision !== undefined) {
            const scale = col.scale ?? 0;
            return ((precision << 16) | scale) + 4;
        }
        return -1;
    }
    return -1;
}

/**
 * Formats a column's SQL type with length or precision/scale modifiers for
 * `SHOW COLUMNS` and `DESCRIBE`.
 * @param {ColumnDescriptor|Object} col - Column descriptor
 * @returns {string}
 */
export function formatColumnTypeDisplay(col) {
    const dt = col.dataType || '';
    const isArr = dt.endsWith('[]');
    const base = isArr ? dt.slice(0, -2) : dt;
    const suffix = isArr ? '[]' : '';
    if (col.enumLabels) {
        const displayBase = base.startsWith('public.') ? base.slice('public.'.length) : base;
        return `${displayBase}${suffix}`;
    }
    const upperBase = base.toUpperCase();
    if (upperBase === 'NUMERIC' || upperBase === 'DECIMAL') {
        const precision = col.precision ?? col.maxLength ?? null;
        if (precision !== null && precision !== undefined) {
            const scale = col.scale ?? 0;
            return `${base}(${precision}, ${scale})${suffix}`;
        }
        return dt;
    }
    if (col.maxLength) {
        return `${base}(${col.maxLength})${suffix}`;
    }
    return dt;
}
