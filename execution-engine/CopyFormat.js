import { StringDecoder } from 'node:string_decoder';
import ValidationError from './errors/ValidationError.js';
import { validateAndCastValue } from './ValueUtils.js';

const INTEGER_TYPES = new Set(['SMALLINT', 'INT', 'INTEGER', 'BIGINT', 'SERIAL', 'BIGSERIAL', 'SMALLSERIAL']);
const FLOAT_TYPES = new Set(['REAL', 'FLOAT', 'DOUBLE PRECISION', 'DOUBLE']);
const TIMESTAMP_TYPES = new Set(['TIMESTAMP', 'TIMESTAMPTZ']);

/**
 * Validate and resolve normalized `COPY` formatting options with PostgreSQL defaults.
 * @param {Object} [rawOptions={}] - Parsed COPY option flags/values
 * @returns {{ format: 'text'|'csv', delimiter: string, nullString: string, header: boolean, quote: string, escape: string }}
 */
export function normalizeCopyOptions(rawOptions = {}) {
    const rawFormat = rawOptions.format ? String(rawOptions.format).trim().toLowerCase() : 'text';
    if (rawFormat === 'binary') {
        throw new ValidationError('COPY binary format is not supported', '0A000');
    }
    if (rawFormat !== 'text' && rawFormat !== 'csv') {
        throw new ValidationError(`COPY format "${rawOptions.format}" not recognized`, '22023');
    }

    if (rawFormat === 'text' && (rawOptions.quote !== undefined || rawOptions.escape !== undefined)) {
        throw new ValidationError('COPY quote and escape options are only allowed in CSV mode', '0A000');
    }

    const delimiter = rawOptions.delimiter !== undefined
        ? String(rawOptions.delimiter)
        : (rawFormat === 'csv' ? ',' : '\t');

    if (delimiter.length !== 1 || delimiter === '\n' || delimiter === '\r') {
        throw new ValidationError('COPY delimiter must be a single one-byte character (not newline or carriage return)', '22023');
    }

    const nullString = rawOptions.nullString !== undefined
        ? String(rawOptions.nullString)
        : (rawFormat === 'csv' ? '' : '\\N');

    if (nullString.includes('\n') || nullString.includes('\r')) {
        throw new ValidationError('COPY null representation must not contain newline or carriage return', '22023');
    }

    const quote = rawOptions.quote !== undefined ? String(rawOptions.quote) : '"';
    if (quote.length !== 1 || quote === '\n' || quote === '\r') {
        throw new ValidationError('COPY quote must be a single one-byte character', '22023');
    }
    if (rawFormat === 'csv' && delimiter === quote) {
        throw new ValidationError('COPY delimiter and quote cannot be the same character', '22023');
    }

    const escape = rawOptions.escape !== undefined ? String(rawOptions.escape) : quote;
    if (escape.length !== 1 || escape === '\n' || escape === '\r') {
        throw new ValidationError('COPY escape must be a single one-byte character', '22023');
    }
    if (rawFormat === 'csv' && delimiter === escape) {
        throw new ValidationError('COPY delimiter and escape cannot be the same character', '22023');
    }

    return {
        format: rawFormat,
        delimiter,
        nullString,
        header: Boolean(rawOptions.header),
        quote,
        escape
    };
}

/**
 * Unescape a single raw field from PostgreSQL text `COPY` format, or return `null`
 * if the raw unescaped field matches `options.nullString`.
 * @param {string} rawField - Raw delimiter-separated text field
 * @param {{ nullString: string }} options - Normalized COPY options
 * @returns {string|null}
 */
export function decodeCopyTextField(rawField, options) {
    if (rawField === options.nullString) {
        return null;
    }

    let out = '';
    for (let i = 0; i < rawField.length; i++) {
        const ch = rawField[i];
        if (ch !== '\\' || i + 1 >= rawField.length) {
            out += ch;
            continue;
        }
        const next = rawField[i + 1];
        i += 1;
        switch (next) {
            case '\\':
                out += '\\';
                break;
            case 'b':
                out += '\b';
                break;
            case 'f':
                out += '\f';
                break;
            case 'n':
                out += '\n';
                break;
            case 'r':
                out += '\r';
                break;
            case 't':
                out += '\t';
                break;
            case 'v':
                out += '\v';
                break;
            case 'x': {
                const hexMatch = /^[0-9a-fA-F]{1,2}/.exec(rawField.slice(i + 1));
                if (hexMatch) {
                    out += String.fromCharCode(Number.parseInt(hexMatch[0], 16));
                    i += hexMatch[0].length;
                } else {
                    out += 'x';
                }
                break;
            }
            default: {
                if (next >= '0' && next <= '7') {
                    const octMatch = /^[0-7]{1,3}/.exec(rawField.slice(i));
                    if (octMatch) {
                        out += String.fromCharCode(Number.parseInt(octMatch[0], 8) & 0xff);
                        i += octMatch[0].length - 1;
                        break;
                    }
                }
                out += next;
                break;
            }
        }
    }
    return out;
}

/**
 * Convert a JavaScript runtime column value to PostgreSQL COPY scalar text representation.
 * @param {*} value - Runtime cell value
 * @param {string} [colType='TEXT'] - Normalized SQL column data type
 * @returns {string}
 */
function formatCopyScalar(value, colType = 'TEXT') {
    const upperType = String(colType || 'TEXT').toUpperCase();
    if (typeof value === 'boolean' || upperType === 'BOOLEAN' || upperType === 'BOOL') {
        return value ? 't' : 'f';
    }
    const str = String(value);
    if (TIMESTAMP_TYPES.has(upperType) && str.length >= 19 && str[10] === 'T') {
        return `${str.slice(0, 10)} ${str.slice(11)}`;
    }
    return str;
}

/**
 * Encode a column value for PostgreSQL `COPY ... TO STDOUT` in text format.
 * @param {*} value - Runtime cell value
 * @param {string} colType - Column SQL data type
 * @param {{ delimiter: string, nullString: string }} options - Normalized COPY options
 * @returns {string}
 */
export function encodeCopyTextField(value, colType, options) {
    if (value === null || value === undefined) {
        return options.nullString;
    }

    const str = formatCopyScalar(value, colType);
    let out = '';
    for (let i = 0; i < str.length; i++) {
        const ch = str[i];
        if (ch === '\\') {
            out += '\\\\';
        } else if (ch === '\b') {
            out += '\\b';
        } else if (ch === '\f') {
            out += '\\f';
        } else if (ch === '\n') {
            out += '\\n';
        } else if (ch === '\r') {
            out += '\\r';
        } else if (ch === '\t') {
            out += '\\t';
        } else if (ch === '\v') {
            out += '\\v';
        } else if (ch === options.delimiter) {
            out += `\\${ch}`;
        } else {
            out += ch;
        }
    }
    return out;
}

/**
 * Encode a column value for PostgreSQL `COPY ... TO STDOUT` in CSV format.
 * @param {*} value - Runtime cell value
 * @param {string} colType - Column SQL data type
 * @param {{ delimiter: string, nullString: string, quote: string, escape: string }} options - Normalized COPY options
 * @returns {string}
 */
export function encodeCopyCsvField(value, colType, options) {
    if (value === null || value === undefined) {
        return options.nullString;
    }

    const str = formatCopyScalar(value, colType);
    const mustQuote =
        str === options.nullString ||
        str.includes(options.delimiter) ||
        str.includes(options.quote) ||
        str.includes('\n') ||
        str.includes('\r');

    if (!mustQuote) {
        return str;
    }

    let escaped = '';
    for (let i = 0; i < str.length; i++) {
        const ch = str[i];
        if (ch === options.quote) {
            escaped += `${options.escape}${options.quote}`;
        } else if (options.escape !== options.quote && ch === options.escape) {
            escaped += `${options.escape}${options.escape}`;
        } else {
            escaped += ch;
        }
    }
    return `${options.quote}${escaped}${options.quote}`;
}

/**
 * Format a single COPY output line (including trailing `'\n'`) in text or CSV format.
 * @param {Array<*>} values - Row values
 * @param {string[]} colTypes - Column SQL data type names
 * @param {{ format: 'text'|'csv', delimiter: string, nullString: string, quote: string, escape: string }} options
 * @returns {string}
 */
export function formatCopyRow(values, colTypes, options) {
    const encoded = values.map((val, idx) => {
        const colType = colTypes[idx] || 'TEXT';
        return options.format === 'csv'
            ? encodeCopyCsvField(val, colType, options)
            : encodeCopyTextField(val, colType, options);
    });
    return `${encoded.join(options.delimiter)}\n`;
}

/**
 * Format the header line for `COPY ... TO STDOUT WITH (HEADER true)`.
 * @param {string[]} columnNames - Output column names
 * @param {{ format: 'text'|'csv', delimiter: string, quote: string, escape: string, nullString: string }} options
 * @returns {string}
 */
export function formatCopyHeader(columnNames, options) {
    return formatCopyRow(
        columnNames,
        columnNames.map(() => 'TEXT'),
        options
    );
}

/**
 * Coerce a decoded text/CSV COPY field value into the runtime JavaScript type expected by
 * `validateAndCastValue` and downstream storage encoders.
 * @param {string|null} rawValue - Decoded string field or `null`
 * @param {Object} colDef - Target table column descriptor
 * @returns {*}
 */
export function coerceCopyFieldValue(rawValue, colDef) {
    if (rawValue === null || rawValue === undefined) {
        return validateAndCastValue(null, colDef);
    }

    const colType = String(colDef.dataType || 'TEXT').toUpperCase();
    if (colType === 'BOOLEAN' || colType === 'BOOL') {
        const norm = rawValue.trim().toLowerCase();
        if (norm === 't' || norm === 'true' || norm === 'y' || norm === 'yes' || norm === 'on' || norm === '1') {
            return validateAndCastValue(true, colDef);
        }
        if (norm === 'f' || norm === 'false' || norm === 'n' || norm === 'no' || norm === 'off' || norm === '0') {
            return validateAndCastValue(false, colDef);
        }
        throw new ValidationError(`Invalid input syntax for type boolean: "${rawValue}"`, '22P02');
    }

    if (INTEGER_TYPES.has(colType)) {
        const trimmed = rawValue.trim();
        if (!/^[+-]?\d+$/.test(trimmed)) {
            throw new ValidationError(`Invalid input syntax for type ${colType.toLowerCase()}: "${rawValue}"`, '22P02');
        }
        if (colType === 'BIGINT' || colType === 'BIGSERIAL') {
            return validateAndCastValue(BigInt(trimmed), colDef);
        }
        return validateAndCastValue(Number(trimmed), colDef);
    }

    if (FLOAT_TYPES.has(colType)) {
        const trimmed = rawValue.trim();
        if (trimmed === '') {
            throw new ValidationError(`Invalid input syntax for type ${colType.toLowerCase()}: "${rawValue}"`, '22P02');
        }
        const parsed = Number(trimmed);
        if (Number.isNaN(parsed)) {
            throw new ValidationError(`Invalid input syntax for type ${colType.toLowerCase()}: "${rawValue}"`, '22P02');
        }
        return validateAndCastValue(parsed, colDef);
    }

    if (colType === 'NUMERIC' || colType === 'DECIMAL') {
        return validateAndCastValue(rawValue.trim(), colDef);
    }

    return validateAndCastValue(rawValue, colDef);
}

/**
 * Incremental streaming parser for PostgreSQL `COPY ... FROM STDIN` payloads in text and CSV modes,
 * preserving state cleanly across arbitrary TCP `CopyData` frame splits.
 */
export class CopyStreamParser {
    /**
     * @param {{ format: 'text'|'csv', delimiter: string, nullString: string, header: boolean, quote: string, escape: string }} options
     */
    constructor(options) {
        this.options = options;
        this._decoder = new StringDecoder('utf8');
        this.eofReached = false;
        this._headerConsumed = !options.header;

        // Text-mode line buffer
        this._textBuffer = '';

        // CSV-mode incremental state machine
        this._inQuotes = false;
        this._quotedField = false;
        this._justClosedQuote = false;
        this._pendingEscape = false;
        this._currentField = '';
        this._currentRow = [];
        this._hasRowData = false;
    }

    /**
     * Feed a chunk of UTF-8 COPY data and return all complete logical rows decoded so far.
     * @param {Buffer|string} chunk - Raw incoming data chunk
     * @returns {Array<Array<string|null>>}
     */
    push(chunk) {
        if (this.eofReached) {
            return [];
        }
        const str = Buffer.isBuffer(chunk) ? this._decoder.write(chunk) : String(chunk);
        if (!str) {
            return [];
        }
        return this.options.format === 'csv'
            ? this._pushCsv(str)
            : this._pushText(str);
    }

    /**
     * Flush any trailing unterminated record after `CopyDone` and validate stream completeness.
     * @returns {Array<Array<string|null>>}
     */
    finish() {
        const tail = this._decoder.end();
        const rows = [];
        if (tail && !this.eofReached) {
            rows.push(...(this.options.format === 'csv' ? this._pushCsv(tail) : this._pushText(tail)));
        }

        if (this.eofReached) {
            return rows;
        }

        if (this.options.format === 'csv') {
            if (this._inQuotes && this._pendingEscape && this.options.escape === this.options.quote) {
                // A single trailing quote right before EOF closes the quoted field.
                this._inQuotes = false;
                this._pendingEscape = false;
                this._justClosedQuote = true;
            }
            if (this._inQuotes) {
                throw new ValidationError('unterminated CSV quoted field in COPY input', '22P04');
            }
            if (this._hasRowData || this._currentField.length > 0 || this._quotedField) {
                rows.push(...this._emitCsvRow());
            }
        } else if (this._textBuffer.length > 0) {
            const line = this._textBuffer.endsWith('\r')
                ? this._textBuffer.slice(0, -1)
                : this._textBuffer;
            this._textBuffer = '';
            const decoded = this._decodeTextLine(line);
            if (decoded) {
                rows.push(decoded);
            }
        }

        return rows;
    }

    _pushText(str) {
        this._textBuffer += str;
        const rows = [];

        while (!this.eofReached) {
            const nlIdx = this._textBuffer.indexOf('\n');
            if (nlIdx === -1) {
                break;
            }
            let line = this._textBuffer.slice(0, nlIdx);
            this._textBuffer = this._textBuffer.slice(nlIdx + 1);
            if (line.endsWith('\r')) {
                line = line.slice(0, -1);
            }
            const decoded = this._decodeTextLine(line);
            if (decoded) {
                rows.push(decoded);
            }
        }
        return rows;
    }

    _decodeTextLine(line) {
        if (line === '\\.') {
            this.eofReached = true;
            this._textBuffer = '';
            return null;
        }
        if (!this._headerConsumed) {
            this._headerConsumed = true;
            return null;
        }
        const rawFields = line.split(this.options.delimiter);
        return rawFields.map((raw) => decodeCopyTextField(raw, this.options));
    }

    _emitCsvRow() {
        const finalizedValue = (!this._quotedField && this._currentField === this.options.nullString)
            ? null
            : this._currentField;
        this._currentRow.push(finalizedValue);
        const row = this._currentRow;

        this._currentRow = [];
        this._currentField = '';
        this._quotedField = false;
        this._justClosedQuote = false;
        this._hasRowData = false;

        if (row.length === 1 && row[0] === '\\.') {
            this.eofReached = true;
            return [];
        }
        if (!this._headerConsumed) {
            this._headerConsumed = true;
            return [];
        }
        return [row];
    }

    _pushCsv(str) {
        const rows = [];
        const { delimiter, quote, escape, nullString } = this.options;

        for (let i = 0; i < str.length; i++) {
            const ch = str[i];

            if (this._inQuotes) {
                if (this._pendingEscape) {
                    this._pendingEscape = false;
                    if (ch === quote || ch === escape) {
                        this._currentField += ch;
                        continue;
                    }
                    if (escape === quote) {
                        // A non-quote character means the preceding quote closed this CSV field.
                        this._inQuotes = false;
                        this._justClosedQuote = true;
                        i -= 1;
                        continue;
                    }
                    this._currentField += `${escape}${ch}`;
                    continue;
                }

                if (ch === escape) {
                    this._pendingEscape = true;
                    continue;
                }
                if (ch === quote) {
                    this._inQuotes = false;
                    this._justClosedQuote = true;
                    continue;
                }
                this._currentField += ch;
                continue;
            }

            if (this._pendingEscape) {
                this._pendingEscape = false;
                if (escape === quote) {
                    // Opening `quote` when escape === quote fell through via pendingEscape only on closing.
                    this._currentField += ch;
                } else {
                    this._currentField += ch;
                }
                continue;
            }

            if (this._justClosedQuote) {
                this._justClosedQuote = false;
                if (ch === delimiter) {
                    const val = (!this._quotedField && this._currentField === nullString) ? null : this._currentField;
                    this._currentRow.push(val);
                    this._currentField = '';
                    this._quotedField = false;
                    this._hasRowData = true;
                    continue;
                }
                if (ch === '\r') {
                    this._justClosedQuote = true;
                    continue;
                }
                if (ch === '\n') {
                    rows.push(...this._emitCsvRow());
                    continue;
                }
                throw new ValidationError('extra data after quoted CSV field in COPY input', '22P04');
            }

            if (ch === quote && !this._quotedField && this._currentField.length === 0) {
                this._inQuotes = true;
                this._quotedField = true;
                this._hasRowData = true;
                continue;
            }

            if (ch === delimiter) {
                const val = (!this._quotedField && this._currentField === nullString) ? null : this._currentField;
                this._currentRow.push(val);
                this._currentField = '';
                this._quotedField = false;
                this._hasRowData = true;
                continue;
            }

            if (ch === '\r') {
                continue;
            }

            if (ch === '\n') {
                if (this._hasRowData || this._currentRow.length > 0 || this._currentField.length > 0) {
                    rows.push(...this._emitCsvRow());
                } else if (!this._headerConsumed) {
                    this._headerConsumed = true;
                }
                continue;
            }

            this._currentField += ch;
            this._hasRowData = true;
        }

        // Handle pending doubled-quote at exact chunk boundary when next chunk starts after quote.
        if (this._inQuotes && this._pendingEscape && escape === quote) {
            // Defer decision until the first char of the next chunk or finish().
        }
        return rows;
    }
}
