import crypto from 'node:crypto';

export const SCRAM_DEFAULT_ITERATIONS = 4096;
export const VALID_AUTH_METHODS = new Set(['trust', 'md5', 'scram-sha-256', 'auto']);

/**
 * Generates an RFC 7677 SCRAM-SHA-256 password verifier string suitable for durable storage
 * in `DATABASES_MANIFEST`: `SCRAM-SHA-256$<iterations>:<saltB64>$<storedKeyB64>:<serverKeyB64>`.
 * @param {string} password - Cleartext password
 * @param {number} [iterations=SCRAM_DEFAULT_ITERATIONS] - PBKDF2-HMAC-SHA256 iteration count
 * @param {Buffer} [salt] - 16-byte random salt
 * @returns {string}
 */
export function hashPasswordScramSha256(
    password,
    iterations = SCRAM_DEFAULT_ITERATIONS,
    salt = crypto.randomBytes(16)
) {
    if (typeof password !== 'string') {
        throw new Error('Password must be a string');
    }
    if (!Number.isSafeInteger(iterations) || iterations < 1) {
        throw new Error(`Invalid SCRAM iteration count: ${iterations}`);
    }
    const saltBuf = Buffer.isBuffer(salt) ? salt : Buffer.from(salt);
    const saltedPassword = crypto.pbkdf2Sync(password, saltBuf, iterations, 32, 'sha256');
    const clientKey = crypto.createHmac('sha256', saltedPassword).update('Client Key').digest();
    const storedKey = crypto.createHash('sha256').update(clientKey).digest();
    const serverKey = crypto.createHmac('sha256', saltedPassword).update('Server Key').digest();

    return `SCRAM-SHA-256$${iterations}:${saltBuf.toString('base64')}$${storedKey.toString('base64')}:${serverKey.toString('base64')}`;
}

/**
 * Parses a persisted `SCRAM-SHA-256$<iter>:<salt>$<storedKey>:<serverKey>` verifier string.
 * Returns `null` if the string is missing or malformed.
 * @param {string|null|undefined} hashString - Persisted verifier string
 * @returns {{ iterations: number, salt: Buffer, saltB64: string, storedKey: Buffer, serverKey: Buffer }|null}
 */
export function parseScramVerifier(hashString) {
    if (typeof hashString !== 'string') {
        return null;
    }
    const match = /^SCRAM-SHA-256\$(\d+):([^$]+)\$([^:]+):(.+)$/.exec(hashString);
    if (!match) {
        return null;
    }
    const iterations = Number(match[1]);
    if (!Number.isSafeInteger(iterations) || iterations < 1 || iterations > 10_000_000) {
        return null;
    }
    const saltB64 = match[2];
    const salt = Buffer.from(saltB64, 'base64');
    const storedKey = Buffer.from(match[3], 'base64');
    const serverKey = Buffer.from(match[4], 'base64');
    if (salt.length === 0 || storedKey.length !== 32 || serverKey.length !== 32) {
        return null;
    }
    return { iterations, salt, saltB64, storedKey, serverKey };
}

/**
 * Parses comma-separated `key=value` SCRAM attributes without corrupting base64 `=` padding.
 * @param {string} str
 * @returns {Object<string, string>}
 */
function parseScramAttributes(str) {
    const attrs = Object.create(null);
    for (const part of str.split(',')) {
        const eqIdx = part.indexOf('=');
        if (eqIdx <= 0) {
            return null;
        }
        const key = part.slice(0, eqIdx);
        const val = part.slice(eqIdx + 1);
        attrs[key] = val;
    }
    return attrs;
}

/**
 * Server-side RFC 5802 / RFC 7677 SCRAM-SHA-256 authentication exchange state machine.
 */
export class ScramSha256Session {
    constructor() {
        this.verifier = null;
        this.isDummy = false;
        this.gs2Header = null;
        this.clientFirstMessageBare = null;
        this.serverFirstMessage = null;
        this.combinedNonce = null;
    }

    /**
     * Processes a PostgreSQL `SASLInitialResponse` payload and builds the `server-first-message`.
     * Uses a dummy salt/iteration challenge when `verifier` is null so callers cannot distinguish
     * unknown usernames from wrong passwords before the final verification step.
     * @param {Buffer} saslInitialPayload - Raw PgWire `SASLInitialResponse` payload
     * @param {{ iterations: number, salt: Buffer, saltB64: string, storedKey: Buffer, serverKey: Buffer }|null} verifier
     * @returns {{ serverFirstMessage: string }}
     */
    handleClientFirst(saslInitialPayload, verifier) {
        const nulIdx = saslInitialPayload.indexOf(0);
        if (nulIdx === -1) {
            const err = new Error('Malformed SASLInitialResponse: missing mechanism terminator');
            err.code = '08P01';
            throw err;
        }

        const mechanism = saslInitialPayload.toString('utf8', 0, nulIdx);
        if (mechanism !== 'SCRAM-SHA-256') {
            const err = new Error(`Unsupported SASL authentication mechanism "${mechanism}"`);
            err.code = '28000';
            throw err;
        }

        const lenOffset = nulIdx + 1;
        if (lenOffset + 4 > saslInitialPayload.length) {
            const err = new Error('Malformed SASLInitialResponse: missing client-first-message length');
            err.code = '08P01';
            throw err;
        }

        const clientFirstLen = saslInitialPayload.readInt32BE(lenOffset);
        const dataOffset = lenOffset + 4;
        if (clientFirstLen <= 0 || dataOffset + clientFirstLen > saslInitialPayload.length) {
            const err = new Error('Malformed SASLInitialResponse: invalid client-first-message length');
            err.code = '08P01';
            throw err;
        }

        const clientFirst = saslInitialPayload.subarray(dataOffset, dataOffset + clientFirstLen).toString('utf8');
        const c1 = clientFirst.indexOf(',');
        const c2 = c1 !== -1 ? clientFirst.indexOf(',', c1 + 1) : -1;
        if (c1 === -1 || c2 === -1) {
            const err = new Error('Malformed SCRAM client-first-message GS2 header');
            err.code = '08P01';
            throw err;
        }

        const gs2Flag = clientFirst.slice(0, c1);
        if (gs2Flag !== 'n' && gs2Flag !== 'y') {
            const err = new Error(`Unsupported SCRAM GS2 channel-binding flag "${gs2Flag}"`);
            err.code = '28000';
            throw err;
        }

        this.gs2Header = clientFirst.slice(0, c2 + 1);
        this.clientFirstMessageBare = clientFirst.slice(c2 + 1);

        const attrs = parseScramAttributes(this.clientFirstMessageBare);
        if (!attrs || !attrs.r || attrs.m !== undefined) {
            const err = new Error('Malformed SCRAM client-first-message attributes');
            err.code = '08P01';
            throw err;
        }

        const clientNonce = attrs.r;
        const serverNonce = crypto.randomBytes(18).toString('base64');
        this.combinedNonce = `${clientNonce}${serverNonce}`;

        let saltB64;
        let iterations;
        if (verifier) {
            this.verifier = verifier;
            this.isDummy = false;
            saltB64 = verifier.saltB64;
            iterations = verifier.iterations;
        } else {
            this.verifier = null;
            this.isDummy = true;
            saltB64 = crypto.randomBytes(16).toString('base64');
            iterations = SCRAM_DEFAULT_ITERATIONS;
        }

        this.serverFirstMessage = `r=${this.combinedNonce},s=${saltB64},i=${iterations}`;
        return { serverFirstMessage: this.serverFirstMessage };
    }

    /**
     * Verifies a PostgreSQL `SASLResponse` (`client-final-message`) and computes the
     * RFC 7677 `server-final-message` verifier (`v=<ServerSignature>`).
     * @param {Buffer} clientFinalPayload - Raw PgWire `SASLResponse` payload
     * @returns {{ ok: boolean, serverFinalMessage?: string }}
     */
    handleClientFinal(clientFinalPayload) {
        if (!this.clientFirstMessageBare || !this.serverFirstMessage || !this.combinedNonce) {
            return { ok: false };
        }

        const clientFinal = clientFinalPayload.toString('utf8');
        const proofMarker = ',p=';
        const pIdx = clientFinal.lastIndexOf(proofMarker);
        if (pIdx <= 0) {
            return { ok: false };
        }

        const clientFinalWithoutProof = clientFinal.slice(0, pIdx);
        const proofB64 = clientFinal.slice(pIdx + proofMarker.length);
        const attrs = parseScramAttributes(clientFinalWithoutProof);
        if (!attrs || !attrs.c || !attrs.r) {
            return { ok: false };
        }

        const expectedChannelBinding = Buffer.from(this.gs2Header, 'utf8').toString('base64');
        if (attrs.c !== expectedChannelBinding || attrs.r !== this.combinedNonce) {
            return { ok: false };
        }

        if (this.isDummy || !this.verifier) {
            return { ok: false };
        }

        const clientProof = Buffer.from(proofB64, 'base64');
        if (clientProof.length !== 32) {
            return { ok: false };
        }

        const authMessage = `${this.clientFirstMessageBare},${this.serverFirstMessage},${clientFinalWithoutProof}`;
        const clientSignature = crypto.createHmac('sha256', this.verifier.storedKey).update(authMessage).digest();

        const recoveredClientKey = Buffer.alloc(32);
        for (let i = 0; i < 32; i++) {
            recoveredClientKey[i] = clientProof[i] ^ clientSignature[i];
        }
        const computedStoredKey = crypto.createHash('sha256').update(recoveredClientKey).digest();

        if (!crypto.timingSafeEqual(computedStoredKey, this.verifier.storedKey)) {
            return { ok: false };
        }

        const serverSignature = crypto.createHmac('sha256', this.verifier.serverKey).update(authMessage).digest();
        return {
            ok: true,
            serverFinalMessage: `v=${serverSignature.toString('base64')}`
        };
    }
}

/**
 * Handles PostgreSQL authentication (SCRAM-SHA-256 and MD5) for pgwire connections.
 * Supports static bootstrap credentials as well as role credentials persisted in `DatabaseManager`.
 */
export class Authenticator {
    /**
     * @param {string|null} [user=null] - Expected bootstrap username (optional)
     * @param {string|null} [password=null] - Expected bootstrap plaintext password (optional)
     * @param {{ method?: 'trust'|'md5'|'scram-sha-256'|'auto' }} [options={}] - Auth mode configuration
     */
    constructor(user = null, password = null, options = {}) {
        this.user = user || null;
        this.password = password || null;
        const explicitMethod = options.method ? String(options.method).trim().toLowerCase() : null;
        if (explicitMethod && !VALID_AUTH_METHODS.has(explicitMethod)) {
            throw new Error(`Invalid auth method "${options.method}"`);
        }
        this.method = explicitMethod || ((this.user && this.password) ? 'md5' : 'auto');
        this._staticScramHash = (this.user && this.password)
            ? hashPasswordScramSha256(this.password)
            : null;
    }

    /**
     * Generates a cryptographically random 4-byte salt for MD5 challenge.
     * @returns {Buffer} A 4-byte random salt
     */
    generateSalt() {
        return crypto.randomBytes(4);
    }

    /**
     * Builds an AuthenticationMD5Password wire protocol message.
     * Format: 'R' (int32 length=12) (int32 authType=5) (4-byte salt)
     * @param {Buffer} salt - The 4-byte salt to embed in the challenge
     * @returns {Buffer} The complete wire protocol message
     */
    buildMD5Challenge(salt) {
        const buffer = Buffer.alloc(13);
        buffer.write('R', 0);
        buffer.writeUInt32BE(12, 1);
        buffer.writeUInt32BE(5, 5);
        salt.copy(buffer, 9);
        return buffer;
    }

    /**
     * Verifies a client's MD5 password response against a stored `md5<hex>` verifier hash.
     * @param {Buffer} salt - 4-byte challenge salt
     * @param {string} storedMd5Hash - Stored `'md5' + md5(password + username)` string
     * @param {string} clientHash - Client response string
     * @returns {boolean}
     */
    verifyMD5Hash(salt, storedMd5Hash, clientHash) {
        if (typeof storedMd5Hash !== 'string' || !storedMd5Hash.startsWith('md5') || typeof clientHash !== 'string') {
            return false;
        }
        const inner = storedMd5Hash.slice(3);
        const outer = 'md5' + crypto
            .createHash('md5')
            .update(Buffer.concat([Buffer.from(inner, 'utf8'), salt]))
            .digest('hex');

        const expected = Buffer.from(outer, 'utf8');
        const received = Buffer.from(clientHash, 'utf8');
        if (expected.length !== received.length) {
            return false;
        }
        return crypto.timingSafeEqual(expected, received);
    }

    /**
     * Verifies a client's MD5 password response against expected static credentials.
     * Uses constant-time comparison to prevent timing side-channel attacks.
     * @param {Buffer} salt - The 4-byte salt sent in the challenge
     * @param {string} username - The username from the client's StartupMessage
     * @param {string} clientHash - The hash string received from the client
     * @returns {boolean} True if the client hash matches
     */
    verifyMD5Response(salt, username, clientHash) {
        if (!this.user || !this.password || username !== this.user) return false;

        const inner = crypto
            .createHash('md5')
            .update(this.password + username)
            .digest('hex');

        return this.verifyMD5Hash(salt, `md5${inner}`, clientHash);
    }

    /**
     * Resolves the authentication action for a startup username and optional persisted role descriptor.
     * @param {string} username - Startup username
     * @param {Object|null} [roleRecord=null] - Role record from `DatabaseManager.getRole(username)`
     * @returns {{ action: 'trust'|'md5'|'scram-sha-256'|'deny', verifier?: Object|null, md5Hash?: string|null, code?: string, message?: string }}
     */
    resolveAuthStrategy(username, roleRecord = null) {
        if (roleRecord && roleRecord.canLogin === false) {
            return {
                action: 'deny',
                code: '28000',
                message: `role "${username}" is not permitted to log in`
            };
        }

        if (this.method === 'trust') {
            return { action: 'trust' };
        }

        if (this.method === 'md5') {
            // SQL roles created with CREATE/ALTER ROLE carry SCRAM-SHA-256 verifiers that cannot
            // be downgraded to MD5; allow SCRAM for them even when PG_USER/PG_PASSWORD sets md5.
            const scramVerifier = parseScramVerifier(roleRecord?.passwordHash);
            if (scramVerifier) {
                return { action: 'scram-sha-256', verifier: scramVerifier };
            }
            const md5Hash = (typeof roleRecord?.passwordHash === 'string' && roleRecord.passwordHash.startsWith('md5'))
                ? roleRecord.passwordHash
                : null;
            return { action: 'md5', md5Hash };
        }

        if (this.method === 'scram-sha-256') {
            const roleVerifier = parseScramVerifier(roleRecord?.passwordHash);
            const staticVerifier = (!roleVerifier && this.user && username === this.user && this._staticScramHash)
                ? parseScramVerifier(this._staticScramHash)
                : null;
            return {
                action: 'scram-sha-256',
                verifier: roleVerifier || staticVerifier || null
            };
        }

        // 'auto' mode: enforce SCRAM/MD5 whenever the role (or static env config) carries credentials,
        // reject unknown roles via dummy SCRAM challenge to prevent trust bypass and enumeration,
        // and keep existing passwordless local roles accessible.
        if (roleRecord?.passwordHash) {
            const scramVerifier = parseScramVerifier(roleRecord.passwordHash);
            if (scramVerifier) {
                return { action: 'scram-sha-256', verifier: scramVerifier };
            }
            if (roleRecord.passwordHash.startsWith('md5')) {
                return { action: 'md5', md5Hash: roleRecord.passwordHash };
            }
        }

        if (this.user && this.password) {
            return { action: 'md5', md5Hash: null };
        }

        if (!roleRecord) {
            return { action: 'scram-sha-256', verifier: null };
        }

        return { action: 'trust' };
    }
}
