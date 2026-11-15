import { buildRowKey, isLegacyRowKey, parseRowKey } from './keyUtils.js';

export const ROW_SCHEMA_MIGRATION_ID = 'row_schema_namespace_v1';
const DEFAULT_MIGRATION_BATCH_SIZE = 1000;

/**
 * Migrate legacy primary LSM row keys (`row:{table}:{pk}`) to schema-qualified
 * keys (`row:public.{table}:{pk}`).
 *
 * Processes entries in bounded batches so large datasets do not exhaust memory,
 * closes each scan iterator before mutating the LSMTree, and records completion
 * in the catalog MANIFEST so subsequent startups skip scanning.
 *
 * @param {import('./LSMTree.js').LSMTree} lsm - Opened primary LSMTree
 * @param {import('../../catalog/Catalog.js').Catalog} catalog - Opened Catalog instance
 * @param {Object} [options] - Migration options
 * @param {number} [options.batchSize=1000] - Number of rows to re-key per atomic batch
 * @param {boolean} [options.force=false] - Force scan even if MANIFEST already marks migration complete
 * @returns {Promise<{ migratedCount: number, skipped: boolean }>}
 */
export async function migrateLegacyRowKeys(lsm, catalog, options = {}) {
    const batchSize = options.batchSize ?? DEFAULT_MIGRATION_BATCH_SIZE;
    const force = options.force ?? false;

    if (!force && catalog.isMigrationComplete(ROW_SCHEMA_MIGRATION_ID)) {
        return { migratedCount: 0, skipped: true };
    }

    let migratedCount = 0;
    let cursor = 'row:';

    while (true) {
        const batch = [];
        let lastKey = null;
        let hitBatchLimit = false;

        // ';' immediately follows ':' in ASCII, bounding the scan to all 'row:*' keys
        // eslint-disable-next-line no-await-in-loop
        for await (const entry of lsm.scan(cursor, 'row;')) {
            lastKey = entry.key;

            if (isLegacyRowKey(entry.key)) {
                const parsed = parseRowKey(entry.key);
                const newKey = buildRowKey(parsed.tableName, parsed.encodedPk, 'public');
                batch.push({ type: 'put', key: newKey, value: entry.value });
                batch.push({ type: 'del', key: entry.key });
                migratedCount++;

                if (batch.length >= batchSize * 2) {
                    hitBatchLimit = true;
                    break;
                }
            }
        }

        if (batch.length > 0) {
            // eslint-disable-next-line no-await-in-loop
            await lsm.batch(batch);
        }

        if (!hitBatchLimit || lastKey === null) {
            break;
        }

        // Advance past lastKey so the next scan does not re-visit it
        cursor = lastKey + '\x00';
    }

    await catalog.markMigrationComplete(ROW_SCHEMA_MIGRATION_ID);
    return { migratedCount, skipped: false };
}
