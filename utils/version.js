import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const { version: packageVersion } = require('../package.json');

/**
 * The current version of the Relational database engine.
 * @type {string}
 */
export const RELATIONAL_VERSION = packageVersion;
