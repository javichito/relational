import { runSqlAcidScenario, shutdownSqlEngine } from './dst/scenarios/sql_acid_dst.js';

describe('Tier 2 DST: SQL / MVCC / SSI / Transactional DDL', () => {
    afterAll(async () => {
        await shutdownSqlEngine();
    });

    test('maintains balance conservation, SSI write-skew prevention, and index parity across crash seeds', async () => {
        const seeds = ['0x1', '0x424242', '0xdeadbeefcafebabe'];
        for (const seed of seeds) {
            const res = await runSqlAcidScenario(seed, { steps: 60 });
            expect(res.ok).toBe(true);
            expect(res.crashes).toBeGreaterThanOrEqual(0);
            expect(res.transfersCommitted).toBeGreaterThanOrEqual(0);
        }
    }, 30000);

    test('produces bit-for-bit identical stateHash, virtual clock, and trace for identical seed', async () => {
        const r1 = await runSqlAcidScenario('0xfeedface12345678', { steps: 50 });
        const r2 = await runSqlAcidScenario('0xfeedface12345678', { steps: 50 });

        expect(r1.stateHash).toBe(r2.stateHash);
        expect(r1.clockNow).toBe(r2.clockNow);
        expect(r1.buggifyConfig).toEqual(r2.buggifyConfig);
        expect(r1.trace).toEqual(r2.trace);
    }, 30000);
});
