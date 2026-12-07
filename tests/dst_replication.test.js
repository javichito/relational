import { runReplicationScenario } from './dst/scenarios/replication_dst.js';
import { runPitrScenario } from './dst/scenarios/pitr_dst.js';
import { shutdownSqlEngine } from './dst/helpers.js';

describe('Deterministic Simulation Testing - Tier 3 Replication & PITR', () => {
    afterAll(async () => {
        await shutdownSqlEngine();
    });

    test('streaming replication scenario preserves parity across partitions and promotes cleanly with bit-for-bit determinism', async () => {
        const seed = '0x2468ace013579bdf';
        const first = await runReplicationScenario(seed, { steps: 25 });
        const second = await runReplicationScenario(seed, { steps: 25 });

        expect(first.ok).toBe(true);
        expect(second.stateHash).toBe(first.stateHash);
        expect(second.clockNow).toBe(first.clockNow);
        expect(second.partitions).toBe(first.partitions);
    }, 30000);

    test('replication secondary seed passes read-only guards, DDL replication, and catch-up', async () => {
        const res = await runReplicationScenario('0x9182736455aabbcc', { steps: 25 });
        expect(res.ok).toBe(true);
        expect(res.stateHash).toMatch(/^[0-9a-f]{64}$/);
    }, 30000);

    test('PITR backup/restore scenario recovers exact transaction milestones with bit-for-bit determinism', async () => {
        const seed = '0x1122334455667788';
        const first = await runPitrScenario(seed, { steps: 25 });
        const second = await runPitrScenario(seed, { steps: 25 });

        expect(first.ok).toBe(true);
        expect(first.targetTxId).toBeGreaterThan(0);
        expect(second.stateHash).toBe(first.stateHash);
        expect(second.clockNow).toBe(first.clockNow);
        expect(second.targetTxId).toBe(first.targetTxId);
    }, 30000);

    test('PITR secondary seed maintains balance conservation and dynamic index parity after restore', async () => {
        const res = await runPitrScenario('0xfeedfacecafef00d', { steps: 25 });
        expect(res.ok).toBe(true);
        expect(res.targetTxId).toBeGreaterThan(0);
        expect(res.stateHash).toMatch(/^[0-9a-f]{64}$/);
    }, 30000);
});
