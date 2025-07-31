import Lexer from './lexer.js';
import Parser from './parser.js';
import { TOKEN_TYPES } from './token.js';

/**
 * Given a SQL string, it returns its AST.
 */
export default (sql) => {
    const lexer = new Lexer(sql);
    const parser = new Parser(lexer);

    return parser.parse();
};

export { TOKEN_TYPES };