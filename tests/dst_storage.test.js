import { runStorageLsmScenario } from './dst/scenarios/storage_lsm_dst.js';

describe('Tier 1 DST: Storage Engine (LSMTree + UnifiedWal + TransactionManager)', () => {
    test('maintains ACID, multi-LSM atomicity, and MVCC invariants across crash seeds', async () => {
        const seeds = ['0x1', '0x9f3a1c2b84e10d77', '0xdeadbeefcafebabe', '0x424242'];
        for (const seed of seeds) {
            const res = await runStorageLsmScenario(seed, { steps: 120 });
            expect(res.ok).toBe(true);
            expect(res.crashes).toBeGreaterThanOrEqual(0);
        }
    });

    test('produces bit-for-bit identical stateHash, virtual clock, and trace for identical seed', async () => {
        const r1 = await runStorageLsmScenario('0xfeedface12345678', { steps: 120 });
        const r2 = await runStorageLsmScenario('0xfeedface12345678', { steps: 120 });

        expect(r1.stateHash).toBe(r2.stateHash);
        expect(r1.clockNow).toBe(r2.clockNow);
        expect(r1.buggifyConfig).toEqual(r2.buggifyConfig);
        expect(r1.trace).toEqual(r2.trace);
    });
});
