import parseSql from '../../parser/index.js';
import executeSql, { ValidationError, DivisionByZeroError } from '../../execution-engine/index.js';

export class QueryProxy {
    /**
     * Executes a raw SQL query string through the relational database engine.
     * @param {string} query 
     * @param {object} session 
     * @param {function} callback - callback(error, result)
     */
    static async execute(query, session, callback) {
        try {
            // Trim any trailing null bytes or whitespace just in case
            query = query.replace(/\0$/, '').trim();
            if (!query) {
                // Empty query string behavior in postgres returns empty result
                return callback(null, []);
            }

            const ast = parseSql(query);
            
            console.dir(ast, {
                showHidden: true,
                showColors: true,
                depth: null
            });

            let result = await executeSql(ast, session);
            
            // executeSql returns a null-terminated JSON string (e.g. `{"status":"ok"}\0`)
            if (typeof result === 'string' && result.endsWith('\0')) {
                result = result.slice(0, -1);
                try {
                    result = JSON.parse(result);
                } catch {
                    // Ignore parse error, pass string as is if not JSON
                }
            }

            callback(null, result);
        } catch (e) {
            console.error('Error executing query via pgwire:', e);
            let errorCode = 'XX000'; // internal_error
            if (e instanceof DivisionByZeroError) {
                errorCode = '22012'; // division_by_zero
            } else if (e instanceof ValidationError) {
                errorCode = '42601'; // syntax_error
            }

            e.code = errorCode; // Hack to pass error code back
            callback(e, null);
        }
    }
}
