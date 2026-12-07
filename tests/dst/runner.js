import crypto from 'node:crypto';
import fs from 'node:fs/promises';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { runStorageLsmScenario } from './scenarios/storage_lsm_dst.js';
import { runSqlAcidScenario, shutdownSqlEngine } from './scenarios/sql_acid_dst.js';
import { runReplicationScenario } from './scenarios/replication_dst.js';
import { runPitrScenario } from './scenarios/pitr_dst.js';
import { parseSeed } from '../../utils/env/index.js';

const SCENARIOS = {
    storage_lsm: runStorageLsmScenario,
    sql_acid: runSqlAcidScenario,
    replication: runReplicationScenario,
    pitr: runPitrScenario
};

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const REGRESSION_PATH = path.join(__dirname, 'regression_seeds.json');

/**
 * Derive a deterministic 64-bit hex seed from `(seedBase, shard, index)` for sharded CI fuzzing.
 * @param {string} seedBase
 * @param {number} shard
 * @param {number} index
 * @returns {string}
 */
export function deriveSeed(seedBase, shard, index) {
    const digest = crypto
        .createHash('sha256')
        .update(`${seedBase}:${shard}:${index}`)
        .digest();
    return `0x${digest.readBigUInt64BE(0).toString(16)}`;
}

/**
 * Parse CLI arguments for the DST runner.
 * @param {string[]} argv
 * @returns {Object}
 */
function parseArgs(argv) {
    const args = {
        scenario: 'all',
        seed: null,
        seeds: 10,
        seedBase: null,
        shard: 0,
        steps: 150,
        verifyDeterminism: false,
        regression: false,
        traceOut: null
    };

    for (let i = 0; i < argv.length; i++) {
        const raw = argv[i];
        const eqIdx = raw.indexOf('=');
        const flag = eqIdx === -1 ? raw : raw.slice(0, eqIdx);
        const inlineVal = eqIdx === -1 ? null : raw.slice(eqIdx + 1);
        const nextVal = () => (inlineVal !== null ? inlineVal : argv[++i]);

        switch (flag) {
            case '--scenario':
                args.scenario = nextVal();
                break;
            case '--seed':
                args.seed = nextVal();
                break;
            case '--seeds':
                args.seeds = Number(nextVal());
                break;
            case '--seed-base':
                args.seedBase = nextVal();
                break;
            case '--shard':
                args.shard = Number(nextVal());
                break;
            case '--steps':
                args.steps = Number(nextVal());
                break;
            case '--verify-determinism':
                args.verifyDeterminism = true;
                break;
            case '--regression':
                args.regression = true;
                break;
            case '--trace-out':
                args.traceOut = nextVal();
                break;
            default:
                throw new Error(`Unknown DST flag: ${raw}`);
        }
    }
    return args;
}

/**
 * Write a structured failure trace JSON artifact to `traceOutDir` if configured.
 * @param {string|null} traceOutDir
 * @param {string} scenarioName
 * @param {string} seedHex
 * @param {Error} err
 */
async function writeFailureTrace(traceOutDir, scenarioName, seedHex, err) {
    if (!traceOutDir) {
        return;
    }
    await fs.mkdir(traceOutDir, { recursive: true });
    const outPath = path.join(traceOutDir, `${scenarioName}_${seedHex}.json`);
    const payload = {
        scenario: scenarioName,
        seed: seedHex,
        error: err.message,
        stack: err.stack,
        ...(err.buggifyConfig ? { buggifyConfig: err.buggifyConfig } : {}),
        ...(err.dstTrace ? { trace: err.dstTrace } : {})
    };
    await fs.writeFile(outPath, `${JSON.stringify(payload, null, 2)}\n`, 'utf8');
}

/**
 * Run a single `(scenarioName, seed, steps)` job, optionally verifying cross-run determinism.
 * @param {string} scenarioName
 * @param {string|number|bigint} seed
 * @param {number} steps
 * @param {boolean} verifyDeterminism
 * @returns {Promise<Object>}
 */
async function executeRun(scenarioName, seed, steps, verifyDeterminism) {
    const fn = SCENARIOS[scenarioName];
    if (!fn) {
        throw new Error(`Unknown DST scenario "${scenarioName}". Available: ${Object.keys(SCENARIOS).join(', ')}`);
    }
    const res1 = await fn(seed, { steps });
    if (verifyDeterminism) {
        const res2 = await fn(seed, { steps });
        if (res1.stateHash !== res2.stateHash || res1.clockNow !== res2.clockNow) {
            throw new Error(
                `NON-DETERMINISM DETECTED in ${scenarioName} seed=${res1.seed}: ` +
                `run1=(${res1.stateHash}, t=${res1.clockNow}) vs run2=(${res2.stateHash}, t=${res2.clockNow})`
            );
        }
    }
    return res1;
}

/**
 * CLI entrypoint executing DST scenarios, determinism verification, or the regression seed corpus.
 */
async function main() {
    const args = parseArgs(process.argv.slice(2));
    const jobs = [];

    if (args.regression) {
        const raw = await fs.readFile(REGRESSION_PATH, 'utf8');
        const entries = JSON.parse(raw);
        for (const entry of entries) {
            jobs.push({
                scenario: entry.scenario,
                seed: entry.seed,
                steps: entry.steps ?? args.steps
            });
        }
    } else {
        const targetScenarios = args.scenario === 'all' ? Object.keys(SCENARIOS) : [args.scenario];
        for (const scenarioName of targetScenarios) {
            if (args.seed !== null) {
                jobs.push({ scenario: scenarioName, seed: args.seed, steps: args.steps });
            } else {
                const base = args.seedBase || 'local-dst';
                for (let i = 0; i < args.seeds; i++) {
                    jobs.push({
                        scenario: scenarioName,
                        seed: deriveSeed(base, args.shard, i),
                        steps: args.steps
                    });
                }
            }
        }
    }

    let passed = 0;
    try {
        for (const job of jobs) {
            const normHex = `0x${parseSeed(job.seed).toString(16)}`;
            try {
                const res = await executeRun(job.scenario, normHex, job.steps, args.verifyDeterminism);
                passed += 1;
                console.log(
                    `[DST PASS] scenario=${res.scenario} seed=${res.seed} steps=${res.steps} ` +
                    `crashes=${res.crashes ?? 0} hash=${res.stateHash.slice(0, 12)}`
                );
            } catch (err) {
                console.error(`\n[DST FAIL] scenario=${job.scenario} seed=${normHex} steps=${job.steps}`);
                console.error(`Reproduce: npm run dst -- --scenario=${job.scenario} --seed=${normHex} --steps=${job.steps}`);
                console.error(err);
                await writeFailureTrace(args.traceOut, job.scenario, normHex, err);
                process.exitCode = 1;
                return;
            }
        }

        console.log(`\nDST Summary: ${passed}/${jobs.length} run(s) passed.`);
    } finally {
        await shutdownSqlEngine();
    }
}

const isEntrypoint = process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isEntrypoint) {
    main();
}
