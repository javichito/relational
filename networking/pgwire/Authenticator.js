import crypto from 'crypto';

/**
 * Handles PostgreSQL MD5 password authentication for pgwire connections.
 * Implements the AuthenticationMD5Password challenge/response flow per
 * the PostgreSQL wire protocol specification.
 */
export class Authenticator {
    /**
     * @param {string} user - The expected username
     * @param {string} password - The expected password (plaintext)
     */
    constructor(user, password) {
        this.user = user;
        this.password = password;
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
     * Verifies a client's MD5 password response against expected credentials.
     * Uses constant-time comparison to prevent timing side-channel attacks.
     *
     * PostgreSQL MD5 algorithm:
     *   inner = md5(password + username) → hex
     *   expected = "md5" + md5(inner + salt_bytes) → hex
     *
     * @param {Buffer} salt - The 4-byte salt sent in the challenge
     * @param {string} username - The username from the client's StartupMessage
     * @param {string} clientHash - The hash string received from the client
     * @returns {boolean} True if the client hash matches
     */
    verifyMD5Response(salt, username, clientHash) {
        if (username !== this.user) return false;

        const inner = crypto
            .createHash('md5')
            .update(this.password + username)
            .digest('hex');

        const outer = 'md5' + crypto
            .createHash('md5')
            .update(Buffer.concat([Buffer.from(inner, 'utf8'), salt]))
            .digest('hex');

        const expected = Buffer.from(outer, 'utf8');
        const received = Buffer.from(clientHash, 'utf8');

        if (expected.length !== received.length) return false;

        return crypto.timingSafeEqual(expected, received);
    }
}
