#!/usr/bin/env node
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { restoreBackup, verifyBackup } from '../storage/lsm/BackupManager.js';

/**
 * Parse CLI arguments for `relational-restore`.
 * @param {string[]} [argv=process.argv.slice(2)] - CLI arguments excluding node and script path
 * @returns {{ backup: string, target: string|null, walArchiveDir: string|null, targetTxId: number|undefined, targetTime: string|undefined, overwrite: boolean, verifyOnly: boolean, verify: boolean }}
 */
export function parseRestoreArgs(argv = process.argv.slice(2)) {
    const parsed = {
        backup: null,
        target: null,
        walArchiveDir: null,
        targetTxId: undefined,
        targetTime: undefined,
        overwrite: false,
        verifyOnly: false,
        verify: true
    };

    for (let i = 0; i < argv.length; i++) {
        const arg = argv[i];
        const nextValue = () => {
            if (i + 1 >= argv.length) {
                throw new Error(`Missing value for option ${arg}`);
            }
            i += 1;
            return argv[i];
        };

        if (arg === '--backup') {
            parsed.backup = nextValue();
        } else if (arg === '--target') {
            parsed.target = nextValue();
        } else if (arg === '--wal-archive-dir') {
            parsed.walArchiveDir = nextValue();
        } else if (arg === '--target-tx-id') {
            const raw = nextValue();
            if (!/^\d+$/.test(raw.trim())) {
                throw new Error(`Invalid --target-tx-id "${raw}": expected non-negative integer`);
            }
            parsed.targetTxId = Number(raw.trim());
        } else if (arg === '--target-time') {
            parsed.targetTime = nextValue();
        } else if (arg === '--overwrite') {
            parsed.overwrite = true;
        } else if (arg === '--verify-only') {
            parsed.verifyOnly = true;
        } else if (arg === '--no-verify') {
            parsed.verify = false;
        } else {
            throw new Error(`Unknown option: ${arg}`);
        }
    }

    if (!parsed.backup) {
        throw new Error('--backup <backupDir> is required');
    }
    if (!parsed.verifyOnly && !parsed.target) {
        throw new Error('--target <dataDir> is required unless --verify-only is specified');
    }

    return parsed;
}

/**
 * Execute the verify or restore (with optional PITR) workflow for the supplied CLI arguments.
 * @param {string[]} [argv=process.argv.slice(2)] - CLI arguments
 * @returns {Promise<Object>} JSON-serializable verification or restore summary
 */
export async function runRestoreCli(argv = process.argv.slice(2)) {
    const args = parseRestoreArgs(argv);

    if (args.verifyOnly) {
        return await verifyBackup(args.backup);
    }

    return await restoreBackup(args.backup, args.target, {
        walArchiveDir: args.walArchiveDir,
        targetTxId: args.targetTxId,
        targetTime: args.targetTime,
        overwrite: args.overwrite,
        verify: args.verify
    });
}

function isMainModule() {
    if (!process.argv[1]) return false;
    try {
        return fs.realpathSync(process.argv[1]) === fs.realpathSync(fileURLToPath(import.meta.url));
    } catch {
        return path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
    }
}

if (isMainModule()) {
    try {
        const result = await runRestoreCli();
        process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
    } catch (err) {
        process.stderr.write(`Restore failed: ${err.message}\n`);
        process.exit(1);
    }
}
