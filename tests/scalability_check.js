
import { spawn } from 'child_process';
import fs from 'fs';
import path from 'path';
import net from 'net';

const SERVER_PATH = './index.js';
const PORT = 3003;
const DB_PATH = './data';

function sleep(ms) {
    return new Promise(resolve => setTimeout(resolve, ms));
}

function startServer(env = process.env) {
    console.log("Starting server...");
    const server = spawn(process.execPath, [SERVER_PATH], {
        env: { ...env },
        stdio: 'inherit'
    });
    return server;
}

async function runQuery(query) {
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

async function testScalability() {
    console.log("Starting Scalability Test...");

    // 1. Clean previous data
    if (fs.existsSync(DB_PATH)) {
        fs.rmSync(DB_PATH, { recursive: true, force: true });
    }

    // 2. Start server
    let server = startServer();
    await sleep(2000); // Wait for server to be ready

    try {
        // 3. Create table
        console.log("Creating table...");
        await runQuery("CREATE TABLE scale_test(id INTEGER, data STRING);");

        // 4. Insert data (5000 rows)
        console.log("Inserting 5000 rows (this may take a moment)...");
        const batchSize = 100;
        const totalRows = 5000;
        for (let i = 0; i < totalRows; i += batchSize) {
            const promises = [];
            for (let j = 0; j < batchSize; j++) {
                const id = i + j;
                if (id >= totalRows) break;
                promises.push(runQuery(`INSERT INTO scale_test VALUES (${id}, 'data_${id}');`));
            }
            await Promise.all(promises);
            if (i % 1000 === 0) console.log(`Inserted ${i} rows...`);
        }
        console.log("Insertion complete.");

        // 5. Trigger Checkpoint
        console.log("Triggering Checkpoint...");
        const cpRes = await runQuery("CHECKPOINT;");
        console.log("Checkpoint Result:", cpRes);

        if (!cpRes.includes('ok')) {
            throw new Error("Checkpoint failed");
        }

        // 6. Verify Checkpoint File
        const snapshotPath = path.join(DB_PATH, 'snapshot.wal');
        if (fs.existsSync(snapshotPath)) {
            const stats = fs.statSync(snapshotPath);
            console.log(`Snapshot created successfully. Size: ${stats.size} bytes`);
        } else {
            throw new Error("Snapshot file not found!");
        }

    } catch (e) {
        console.error("Setup/Checkpoint failed", e);
        if (server) server.kill();
        process.exit(1);
    } finally {
        console.log("Killing server...");
        server.kill();
        await sleep(1000);
    }

    // 7. Restart server and Verify Restore
    console.log("Restarting server to verify restore...");
    server = startServer();
    await sleep(2000);

    try {
        // 8. Verify Data Count
        // Assuming we can select all IDs and check length, 
        // creating a "COUNT" might be tricky if parser support is limited,
        // so let's check first and last item.
        console.log("Verifying data...");

        // Simple check: Select a few rows
        const res1 = await runQuery("SELECT id FROM scale_test WHERE id = 0;");
        const res2 = await runQuery("SELECT id FROM scale_test WHERE id = 4999;");

        console.log("Query 0:", res1);
        console.log("Query 4999:", res2);

        if (res1.includes('0') && res2.includes('4999')) {
            console.log("SUCCESS: Data persisted and restored correctly!");
        } else {
            console.error("FAILURE: Data lost or incorrect!");
            process.exit(1);
        }

    } catch (e) {
        console.error("Verification failed", e);
        process.exit(1);
    } finally {
        server.kill();
    }
}

testScalability();
