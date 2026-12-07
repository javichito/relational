import crypto from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import fsPromises from 'node:fs/promises';
import net from 'node:net';

/**
 * Production runtime environment delegating directly to Node.js built-in APIs.
 * Mirrors the `SimEnv` interface so storage and execution components are environment-agnostic.
 */
export class RealEnv {
    /**
     * Create a production runtime wrapper.
     */
    constructor() {
        this.isSimulated = false;

        this.fs = {
            open: fsPromises.open.bind(fsPromises),
            readFile: fsPromises.readFile.bind(fsPromises),
            writeFile: fsPromises.writeFile.bind(fsPromises),
            stat: fsPromises.stat.bind(fsPromises),
            rename: fsPromises.rename.bind(fsPromises),
            unlink: fsPromises.unlink.bind(fsPromises),
            mkdir: fsPromises.mkdir.bind(fsPromises),
            readdir: fsPromises.readdir.bind(fsPromises),
            rm: fsPromises.rm.bind(fsPromises),
            mkdtemp: fsPromises.mkdtemp.bind(fsPromises),
            chmod: fsPromises.chmod.bind(fsPromises),
            realpath: fsPromises.realpath.bind(fsPromises),
            createReadStream,
            createWriteStream
        };

        this.clock = {
            now: () => Date.now(),
            hrtimeMs: () => performance.now(),
            setTimeout: (fn, delayMs, ...args) => setTimeout(fn, delayMs, ...args),
            clearTimeout: (id) => clearTimeout(id),
            setInterval: (fn, intervalMs, ...args) => setInterval(fn, intervalMs, ...args),
            clearInterval: (id) => clearInterval(id),
            setImmediate: (fn, ...args) => setImmediate(fn, ...args),
            clearImmediate: (id) => clearImmediate(id),
            sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms))
        };

        const rng = {
            nextFloat: () => Math.random(),
            nextInt: (min, max) => {
                if (!Number.isSafeInteger(min) || !Number.isSafeInteger(max) || min > max) {
                    throw new RangeError(`Invalid nextInt bounds [${min}, ${max}]`);
                }
                return min + Math.floor(Math.random() * (max - min + 1));
            },
            chance: (probability) => {
                if (probability <= 0) {
                    return false;
                }
                if (probability >= 1) {
                    return true;
                }
                return Math.random() < probability;
            },
            buggify: () => false,
            randomBytes: (length) => crypto.randomBytes(length),
            randomUUID: () => crypto.randomUUID(),
            fork: () => rng
        };
        this.rng = rng;

        this.net = {
            createServer: (...args) => net.createServer(...args),
            connect: (...args) => net.connect(...args),
            isIP: (input) => net.isIP(input)
        };
    }
}

/**
 * Shared singleton production environment used as default when no `env` is injected.
 * @type {RealEnv}
 */
export const defaultRealEnv = new RealEnv();
