export const TOKEN_TYPES = {
    KEYWORD: 'KEYWORD',
    NUMBER: 'NUMBER',
    STRING: 'STRING',
    BOOLEAN: 'BOOLEAN',
    IDENTIFIER: 'IDENTIFIER',
    COMMA: 'COMMA',
    SEMICOLON: 'SEMICOLON',
    PLUS: 'PLUS',
    MINUS: 'MINUS',
    ASTERISK: 'ASTERISK',
    SLASH: 'SLASH',
    PARENTHESIS_OPEN: 'PARENTHESIS_OPEN',
    PARENTHESIS_CLOSE: 'PARENTHESIS_CLOSE',
    LESS_THAN: 'LESS_THAN',
    MORE_THAN: 'MORE_THAN',
    LESS_THAN_OR_EQUAL: 'LESS_THAN_OR_EQUAL',
    GREATER_THAN_OR_EQUAL: 'GREATER_THAN_OR_EQUAL',
    EQUAL: 'EQUAL',
    NOT_EQUAL: 'NOT_EQUAL',
    NULL: 'NULL',
    DOT: 'DOT',
    DOUBLE_COLON: 'DOUBLE_COLON',
    EOF: 'EOF' // End of file
};

export class Token {
    constructor(type, value) {
        this.type = type;
        this.value = value;
    }
}