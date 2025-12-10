
import { spawn } from 'child_process';

const SERVER_PATH = './index.js';
const PORT = 3003;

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

async function testPersistence() {
    // 1. Clean previous data
    const fs = await import('fs');
    if (fs.existsSync('./data')) {
        fs.rmSync('./data', { recursive: true, force: true });
    }

    // 2. Start server
    let server = startServer();
    await sleep(2000); // Wait for server to be ready

    try {
        // 3. Create table and insert data
        console.log("Creating table...");
        await runQuery("CREATE TABLE persistence_test(id INTEGER, name STRING);");
        console.log("Inserting data...");
        await runQuery("INSERT INTO persistence_test VALUES (1, 'Alice');");
        await runQuery("INSERT INTO persistence_test VALUES (2, 'Bob');");
        await runQuery("INSERT INTO persistence_test VALUES (3, 'Javier');");

    } catch (e) {
        console.error("Setup failed", e);
    } finally {
        // 4. Kill server
        console.log("Killing server...");
        server.kill();
        await sleep(1000);
    }

    // 5. Restart server
    console.log("Restarting server...");
    server = startServer();
    await sleep(2000);

    try {
        // 6. Verify data
        console.log("Verifying data...");
        const response = await runQuery("SELECT id, name FROM persistence_test;");
        console.log("Response:", response);

        if (response.includes('Alice') && response.includes('Bob') && response.includes('Javier')) {
            console.log("SUCCESS: Data persisted!");
        } else {
            console.error("FAILURE: Data lost!", response);
            process.exit(1);
        }
    } catch (e) {
        console.error("Verification failed", e);
        process.exit(1);
    } finally {
        server.kill();
    }
}

testPersistence();
