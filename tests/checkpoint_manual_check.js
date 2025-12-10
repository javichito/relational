
import { spawn } from 'child_process';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';

const SERVER_PATH = './index.js';
const PORT = 3003;
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const DATA_DIR = path.join(__dirname, '../data');

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

function startServer(env = process.env) {
    console.log("Starting server...");
    const server = spawn(process.execPath, [SERVER_PATH], {
        env,
        stdio: 'inherit'
    });
    return server;
}

async function runQuery(query) {
    const net = await import('net');
    return new Promise((resolve, reject) => {
        const client = new net.Socket();
        client.connect(PORT, '127.0.0.1', () => {
            client.write(query + '\0');
        });

        client.on('data', (data) => {
            resolve(data.toString());
            client.destroy();
        });

        client.on('error', (err) => {
            reject(err);
        });
    });
}

async function testCheckpoint() {
    // 1. Clean previous data
    if (fs.existsSync(DATA_DIR)) {
        fs.rmSync(DATA_DIR, { recursive: true, force: true });
    }

    // 2. Start server
    let server = startServer();
    await sleep(2000);

    try {
        // 3. Create table and insert data (generate log)
        console.log("Setup data...");
        await runQuery("CREATE TABLE checkpoint_test(id INTEGER);");
        for (let i = 0; i < 10; i++) {
            await runQuery(`INSERT INTO checkpoint_test VALUES (${i});`);
        }

        // 4. Check WAL size
        const walPath = path.join(DATA_DIR, 'relational.wal');
        const walSizeBefore = fs.statSync(walPath).size;
        console.log(`WAL Size Before Checkpoint: ${walSizeBefore} bytes`);

        // 5. Trigger Checkpoint
        console.log("Triggering Checkpoint...");
        const response = await runQuery("CHECKPOINT;");
        console.log("Checkpoint Response:", response);

        // 6. Check WAL size (should be 0 or very small) and Snapshot existence
        const walSizeAfter = fs.statSync(walPath).size;
        console.log(`WAL Size After Checkpoint: ${walSizeAfter} bytes`);

        if (walSizeAfter >= walSizeBefore) {
            console.error("FAILURE: WAL did not shrink!");
            process.exit(1);
        }

        const snapshotPath = path.join(DATA_DIR, 'snapshot.wal');
        if (!fs.existsSync(snapshotPath)) {
            console.error("FAILURE: Snapshot file not created!");
            process.exit(1);
        }
        console.log("SUCCESS: WAL truncated and Snapshot created.");

        // 7. Insert more data (post-checkpoint log)
        await runQuery("INSERT INTO checkpoint_test VALUES (999);");

    } catch (e) {
        console.error("Test failed", e);
    } finally {
        server.kill();
        await sleep(1000);
    }

    // 8. Restart and Verify
    console.log("Restarting server to verify recovery...");
    server = startServer();
    await sleep(2000);

    try {
        const result = await runQuery("SELECT COUNT(*) FROM checkpoint_test;");
        console.log("Verification Result:", result);
        // Expect 10 + 1 = 11 rows
        if (result.includes('[11]')) {
            console.log("SUCCESS: All data recovered from Snapshot + WAL!");
        } else {
            console.error("FAILURE: Data lost or incorrect count.");
            process.exit(1);
        }
    } catch (e) {
        console.error("Verification failed", e);
    } finally {
        server.kill();
    }
}

testCheckpoint();
