#!/usr/bin/env node
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { DatabaseManager } from '../execution-engine/DatabaseManager.js';
import { createBackup, verifyBackup } from '../storage/lsm/BackupManager.js';

/**
 * Parse CLI arguments for `relational-backup`.
 * @param {string[]} [argv=process.argv.slice(2)] - CLI arguments excluding node and script path
 * @returns {{ dataDir: string, target: string|null, database: string|null, overwrite: boolean, verifyPath: string|null }}
 */
export function parseBackupArgs(argv = process.argv.slice(2)) {
    const parsed = {
        dataDir: './data',
        target: null,
        database: null,
        overwrite: false,
        verifyPath: null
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

        if (arg === '--data-dir') {
            parsed.dataDir = nextValue();
        } else if (arg === '--target') {
            parsed.target = nextValue();
        } else if (arg === '--database') {
            parsed.database = nextValue();
        } else if (arg === '--overwrite') {
            parsed.overwrite = true;
        } else if (arg === '--verify') {
            parsed.verifyPath = nextValue();
        } else {
            throw new Error(`Unknown option: ${arg}`);
        }
    }

    if (!parsed.verifyPath && !parsed.target) {
        throw new Error('Either --target <backupDir> or --verify <backupDir> is required');
    }

    return parsed;
}

/**
 * Execute the backup or backup-verification workflow for the supplied CLI arguments.
 * @param {string[]} [argv=process.argv.slice(2)] - CLI arguments
 * @returns {Promise<Object>} JSON-serializable backup or verification summary
 */
export async function runBackupCli(argv = process.argv.slice(2)) {
    const args = parseBackupArgs(argv);

    if (args.verifyPath) {
        return await verifyBackup(args.verifyPath);
    }

    const dbManager = new DatabaseManager(args.dataDir, {
        walCheckpointIntervalMs: 0
    });
    await dbManager.open();
    try {
        return await createBackup(dbManager, args.target, {
            scope: args.database ? 'database' : 'cluster',
            database: args.database,
            overwrite: args.overwrite
        });
    } finally {
        await dbManager.closeAll();
    }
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
        const result = await runBackupCli();
        process.stdout.write(`${JSON.stringify(result, null, 2)}\n`);
    } catch (err) {
        process.stderr.write(`Backup failed: ${err.message}\n`);
        process.exit(1);
    }
}
