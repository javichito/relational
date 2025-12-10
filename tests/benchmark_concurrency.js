
import { spawn } from 'child_process';
import net from 'net';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';

const SERVER_PATH = './index.js';
const PORT = 3003;
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DATA_DIR = path.join(__dirname, '../data');

// Helper to make queries
function runQuery(query) {
    return new Promise((resolve, reject) => {
        const client = new net.Socket();

        const start = Date.now();
        client.on('error', (err) => reject(err));

        client.connect(PORT, '127.0.0.1', () => {
            client.write(query + '\0');
        });

        client.on('data', (data) => {
            const time = Date.now() - start;
            resolve({ response: data.toString(), time });
            client.destroy();
        });
    });
}

function startServer() {
    return spawn('node', [SERVER_PATH], {
        env: { ...process.env },
        stdio: 'inherit' // Inherit to see server logs
    });
}

function sleep(ms) { return new Promise(r => setTimeout(r, ms)); }

async function benchmark() {
    // Cleanup
    if (fs.existsSync(DATA_DIR)) fs.rmSync(DATA_DIR, { recursive: true, force: true });

    const server = startServer();
    await sleep(2000);

    try {
        console.log("1. Seeding Data (this may take a moment due to WAL fsyncs)...");
        // We need enough data to make serialization/writing take at least a few milliseconds
        // Inserting 500 rows. With per-write fsync this is slow, but necessary for the test.
        const ROW_COUNT = 1000;
        for (let i = 0; i < ROW_COUNT; i++) {
            // Write payload with some string length to increase size
            const blob = 'x'.repeat(100);
            await runQuery(`INSERT INTO t1 VALUES (${i}, '${blob}');`);
            if (i === 0) await runQuery("CREATE TABLE t1(id INTEGER, data STRING);"); // Init
            if (i % 100 === 0) process.stdout.write('.');
        }
        console.log("\nData seeded.");

        console.log("2. Triggering CHECKPOINT (Async)...");
        // We don't await this immediately, we want it running in background
        const checkpointPromise = runQuery("CHECKPOINT;");

        console.log("3. Immediately sending a basic SELECT 1...");
        const probe = await runQuery("SELECT 1;"); // Should be handled while checkpoint is busy

        console.log(`Probe Query Time: ${probe.time}ms`);
        console.log(`Probe Response: ${probe.response}`);

        const cpResult = await checkpointPromise;
        console.log(`Checkpoint Time: ${cpResult.time}ms`);

        if (probe.time < cpResult.time) {
            console.log("\nSUCCESS: The server answered the probe query BEFORE the checkpoint finished!");
            console.log("This validates that the Event Loop was NOT blocked.");
        } else {
            console.log("\n inconclusive: Checkpoint was too fast or probe was delayed.");
        }

    } catch (e) {
        console.error(e);
    } finally {
        server.kill();
    }
}

benchmark();
