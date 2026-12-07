import fs from 'node:fs/promises';
import os from 'node:os';
import path from 'node:path';
import parseSql from '../../parser/index.js';
import { DEFAULT_DATABASE } from '../../execution-engine/DatabaseManager.js';

let execEnginePromise = null;
let tempDefaultDataDir = null;

/**
 * Lazily load `execution-engine/index.js` while keeping its default data dir out of `./data`.
 * @returns {Promise<Object>}
 */
export async function getExecutionEngine() {
    if (!execEnginePromise) {
        if (!process.env.DATA_DIR) {
            tempDefaultDataDir = await fs.mkdtemp(path.join(os.tmpdir(), 'rel-dst-sql-'));
            process.env.DATA_DIR = tempDefaultDataDir;
        }
        execEnginePromise = import('../../execution-engine/index.js');
    }
    return execEnginePromise;
}

/**
 * Shutdown the shared execution-engine singleton if initialized by SQL DST runs.
 * @returns {Promise<void>}
 */
export async function shutdownSqlEngine() {
    if (execEnginePromise) {
        const mod = await execEnginePromise;
        if (typeof mod.shutdown === 'function') {
            await mod.shutdown();
        }
        execEnginePromise = null;
    }
    if (tempDefaultDataDir) {
        await fs.rm(tempDefaultDataDir, { recursive: true, force: true }).catch(() => {});
        tempDefaultDataDir = null;
    }
}

/**
 * Create a fresh client session object bound to `DEFAULT_DATABASE`.
 * @returns {Object}
 */
export function createSession() {
    return {
        transaction: null,
        searchPath: ['public'],
        currentDatabase: DEFAULT_DATABASE,
        trackFailedTransaction: true
    };
}

/**
 * Execute a SQL statement asynchronously against `dbManager` without calling `driveUntil`.
 * @param {Object} engine - Loaded `execution-engine/index.js` module
 * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} dbManager
 * @param {Object} session
 * @param {string} sql
 * @returns {Promise<Object>}
 */
export async function runSqlRaw(engine, dbManager, session, sql) {
    const ast = parseSql(sql);
    const raw = await engine.runWithDatabaseManager(dbManager, () => engine.default(ast, session, null, [], null));
    const trimmed = typeof raw === 'string' && raw.endsWith('\0') ? raw.slice(0, -1) : raw;
    return typeof trimmed === 'string' ? JSON.parse(trimmed) : trimmed;
}

/**
 * Execute a SQL statement under `dbManager` and drive `env.scheduler` until completion.
 * @param {import('../../utils/env/SimEnv.js').SimEnv} env
 * @param {Object} engine
 * @param {import('../../execution-engine/DatabaseManager.js').DatabaseManager} dbManager
 * @param {Object} session
 * @param {string} sql
 * @returns {Promise<Object>}
 */
export async function execSql(env, engine, dbManager, session, sql) {
    return driveUntil(env, runSqlRaw(engine, dbManager, session, sql));
}

/**
 * Drive `env.scheduler` ticks until `promise` settles or `maxTicks` is exceeded.
 * @template T
 * @param {import('../../utils/env/SimEnv.js').SimEnv} env - Active simulation environment
 * @param {Promise<T>} promise - Async operation running on `env`
 * @param {number} [maxTicks=250000] - Safety cap to detect deadlocks/stalls
 * @returns {Promise<T>}
 */
export async function driveUntil(env, promise, maxTicks = 250000) {
    let settled = false;
    let result;
    let error;
    let failed = false;

    promise.then(
        (val) => {
            settled = true;
            result = val;
        },
        (err) => {
            settled = true;
            failed = true;
            error = err;
        }
    );

    let ticks = 0;
    while (!settled) {
        if (ticks++ >= maxTicks) {
            throw new Error(`Simulation stalled after ${maxTicks} ticks (pending=${env.scheduler.pendingCount()})`);
        }
        const ran = await env.scheduler.tick();
        if (!ran && !settled) {
            // Drain all V8 microtasks (e.g. uncontended async mutexes/memtable reads) before checking for stall.
            await new Promise((resolve) => setImmediate(resolve));
            if (!settled && env.scheduler.pendingCount() === 0) {
                throw new Error('Simulation stalled: promise remained pending with empty scheduler');
            }
        }
    }

    if (failed) {
        throw error;
    }
    return result;
}
