import ValidationError from './errors/ValidationError.js';

/**
 * Tracks active backend sessions and their execution state for `pg_stat_activity`
 * and Prometheus connection/state gauges.
 */
export class SessionRegistry {
    constructor() {
        /** @type {Map<number, { pid: number, session: Object, clientAddr: string|null, clientPort: number|null, backendStart: Date, xactStart: Date|null, queryStart: Date|null, stateChange: Date, state: string, query: string, waitEventType: string|null, waitEvent: string|null, backendType: string, onTerminate: Function|null }>} */
        this.sessions = new Map();
        /** @type {Map<string, Set<Object>>} */
        this.listenersByChannel = new Map();
        /** @type {((session: Object) => void)|null} */
        this._defaultTerminator = null;
    }

    /**
     * Registers a fallback session cleanup handler invoked by `terminateSession` when a session
     * has no transport-specific `onTerminate` hook (e.g., in-process test sessions).
     * @param {(session: Object) => void} fn - Cleanup function
     */
    setDefaultTerminator(fn) {
        this._defaultTerminator = typeof fn === 'function' ? fn : null;
    }

    /**
     * Terminates the registered backend `pid` via its transport handler or default cleanup hook.
     * @param {number} pid - Target backend identifier
     * @returns {boolean} True when a live backend was found and terminated
     */
    terminateSession(pid) {
        const entry = this.sessions.get(pid);
        if (!entry) {
            return false;
        }
        if (typeof entry.onTerminate === 'function') {
            entry.onTerminate();
        } else if (this._defaultTerminator) {
            this._defaultTerminator(entry.session);
        } else {
            this.unregisterSession(pid);
        }
        return true;
    }

    /**
     * Registers a connected session under `pid` and attaches activity tracking state.
     * @param {number} pid - Backend process/connection identifier
     * @param {Object} details - Connection metadata
     * @param {Object} details.session - Session state object
     * @param {string|null} [details.clientAddr=null] - Remote IP address
     * @param {number|null} [details.clientPort=null] - Remote TCP port
     * @param {string} [details.backendType='client backend'] - Backend classification
     * @returns {Object} Created activity record
     */
    registerSession(pid, {
        session,
        clientAddr = null,
        clientPort = null,
        backendType = 'client backend',
        onTerminate = null
    }) {
        const now = new Date(session?._env?.clock.now() ?? Date.now());
        const entry = {
            pid,
            session,
            clientAddr,
            clientPort,
            backendStart: now,
            xactStart: null,
            queryStart: null,
            stateChange: now,
            state: 'idle',
            query: '',
            waitEventType: null,
            waitEvent: null,
            backendType,
            onTerminate
        };
        if (session && typeof session === 'object') {
            session.backendPid = pid;
            session._activity = entry;
        }
        this.sessions.set(pid, entry);
        return entry;
    }

    /**
     * Looks up the live activity record for backend `pid`, or null if not registered.
     * @param {number} pid - Backend process/connection identifier
     * @returns {Object|null}
     */
    getSessionEntry(pid) {
        if (pid === null || pid === undefined) {
            return null;
        }
        return this.sessions.get(pid) ?? null;
    }

    /**
     * Removes a disconnected session from the live registry.
     * @param {number|null|undefined} pid - Backend identifier
     */
    unregisterSession(pid) {
        if (pid === null || pid === undefined) {
            return;
        }
        const existing = this.sessions.get(pid);
        if (existing?.session) {
            this.unsubscribeAll(existing.session);
            if (existing.session._activity === existing) {
                existing.session._activity = null;
            }
        }
        this.sessions.delete(pid);
    }

    /**
     * Marks a session as actively executing `queryText`.
     * @param {Object|null|undefined} session - Session state object
     * @param {string} queryText - Executing SQL text (or AST fallback)
     */
    markQueryStart(session, queryText) {
        const entry = session?._activity;
        if (!entry) {
            return;
        }
        const now = new Date(session?._env?.clock.now() ?? Date.now());
        entry.state = 'active';
        entry.query = typeof queryText === 'string' ? queryText : String(queryText || '');
        entry.queryStart = now;
        entry.stateChange = now;
        entry.waitEventType = null;
        entry.waitEvent = null;
    }

    /**
     * Transitions a session out of `'active'` after query completion, preserving its open-transaction state if any.
     * @param {Object|null|undefined} session - Session state object
     */
    markQueryEnd(session) {
        const entry = session?._activity;
        if (!entry) {
            return;
        }
        const now = new Date(session?._env?.clock.now() ?? Date.now());
        if (session.transaction) {
            entry.state = session.transaction.failed ? 'idle in transaction (aborted)' : 'idle in transaction';
        } else {
            entry.state = 'idle';
            entry.xactStart = null;
        }
        entry.stateChange = now;
        entry.waitEventType = null;
        entry.waitEvent = null;
    }

    /**
     * Records transaction start timestamp on the session activity record.
     * @param {Object|null|undefined} session - Session state object
     */
    markTransactionStart(session) {
        const entry = session?._activity;
        if (!entry) {
            return;
        }
        if (!entry.xactStart) {
            entry.xactStart = new Date(session?._env?.clock.now() ?? Date.now());
        }
    }

    /**
     * Clears transaction start timestamp when a transaction commits or rolls back.
     * @param {Object|null|undefined} session - Session state object
     */
    markTransactionEnd(session) {
        const entry = session?._activity;
        if (!entry) {
            return;
        }
        entry.xactStart = null;
    }

    /**
     * Finds the backend `pid` currently owning transaction `txId`, or null when uncommitted/internal.
     * @param {number} txId - Transaction identifier
     * @returns {number|null}
     */
    findPidByTxId(txId) {
        if (txId === null || txId === undefined) {
            return null;
        }
        for (const [pid, entry] of this.sessions.entries()) {
            if (entry.session?.transaction?.txId === txId) {
                return pid;
            }
        }
        return null;
    }

    /**
     * Returns a point-in-time snapshot of all registered backend sessions for `pg_stat_activity`.
     * @returns {Array<Object>}
     */
    listSessions() {
        const result = [];
        for (const entry of this.sessions.values()) {
            const sess = entry.session;
            const gucs = sess?.gucs;
            const appName = gucs?.getOrNull ? (gucs.getOrNull('application_name') || '') : '';
            const usename = sess?.currentRole || sess?.user || 'postgres';
            result.push({
                pid: entry.pid,
                datname: sess?.currentDatabase || 'relational',
                usename,
                applicationName: appName,
                clientAddr: entry.clientAddr,
                clientPort: entry.clientPort,
                backendStart: entry.backendStart,
                xactStart: sess?.transaction ? (entry.xactStart || entry.queryStart) : null,
                queryStart: entry.queryStart,
                stateChange: entry.stateChange,
                state: entry.state,
                query: entry.query,
                waitEventType: entry.waitEventType,
                waitEvent: entry.waitEvent,
                backendType: entry.backendType,
                txId: sess?.transaction?.txId ?? null,
                advisorySessionId: sess?._advisorySessionId ?? null
            });
        }
        return result;
    }

    /**
     * Returns the count of currently connected sessions.
     * @returns {number}
     */
    getActiveCount() {
        return this.sessions.size;
    }

    /**
     * Returns session counts aggregated by `state` (`active`, `idle`, `idle in transaction`, etc.).
     * @returns {Object.<string, number>}
     */
    getStateCounts() {
        const counts = {
            active: 0,
            idle: 0,
            'idle in transaction': 0,
            'idle in transaction (aborted)': 0
        };
        for (const entry of this.sessions.values()) {
            const s = entry.state || 'idle';
            counts[s] = (counts[s] || 0) + 1;
        }
        return counts;
    }

    /**
     * Subscribes `session` to `channel` notifications within its current database.
     * @param {Object|null|undefined} session - Listening client session
     * @param {string} channel - Channel name
     */
    subscribeChannel(session, channel) {
        if (!session || !channel) return;
        const ch = String(channel);
        if (!(session.listeningChannels instanceof Set)) {
            session.listeningChannels = new Set();
        }
        session.listeningChannels.add(ch);
        let subs = this.listenersByChannel.get(ch);
        if (!subs) {
            subs = new Set();
            this.listenersByChannel.set(ch, subs);
        }
        subs.add(session);
    }

    /**
     * Unsubscribes `session` from a single `channel`.
     * @param {Object|null|undefined} session - Client session
     * @param {string} channel - Channel name
     */
    unsubscribeChannel(session, channel) {
        if (!session || !channel) return;
        const ch = String(channel);
        session.listeningChannels?.delete(ch);
        const subs = this.listenersByChannel.get(ch);
        if (subs) {
            subs.delete(session);
            if (subs.size === 0) {
                this.listenersByChannel.delete(ch);
            }
        }
    }

    /**
     * Unsubscribes `session` from all `LISTEN` channels (`UNLISTEN *` / `DISCARD ALL` / disconnect).
     * @param {Object|null|undefined} session - Client session
     */
    unsubscribeAll(session) {
        if (!session) return;
        if (session.listeningChannels instanceof Set) {
            for (const ch of session.listeningChannels) {
                const subs = this.listenersByChannel.get(ch);
                if (subs) {
                    subs.delete(session);
                    if (subs.size === 0) {
                        this.listenersByChannel.delete(ch);
                    }
                }
            }
            session.listeningChannels.clear();
        }
    }

    /**
     * Delivers a committed notification to every session subscribed to `channel` in `dbName`.
     * @param {number} senderPid - Backend PID of the notifying session
     * @param {string} channel - Channel name
     * @param {string} [payload=''] - Notification payload
     * @param {string} [dbName='relational'] - Database scope
     */
    publishNotification(senderPid, channel, payload = '', dbName = 'relational') {
        const subs = this.listenersByChannel.get(String(channel));
        if (!subs || subs.size === 0) return;
        const targetDb = dbName || 'relational';
        const textPayload = payload === null || payload === undefined ? '' : String(payload);
        for (const listenerSession of [...subs]) {
            const listenerDb = listenerSession.currentDatabase || 'relational';
            if (listenerDb !== targetDb) continue;
            if (typeof listenerSession._onNotification === 'function') {
                try {
                    listenerSession._onNotification({
                        pid: senderPid,
                        channel: String(channel),
                        payload: textPayload
                    });
                } catch {
                    // Ignore broken listener transports so remaining subscribers still receive the event
                }
            }
        }
    }

    /**
     * Queues a notification on `session.transaction` (deduplicated in FIFO order for `COMMIT`)
     * or publishes it immediately when running in autocommit mode.
     * @param {Object|null} session - Active client session
     * @param {string} channel - Notification channel name
     * @param {string|null|undefined} payload - Optional payload text
     * @param {string} [dbName='relational'] - Database name
     */
    queueOrPublishNotification(session, channel, payload = '', dbName = 'relational') {
        const cleanChannel = channel === null || channel === undefined ? '' : String(channel).trim();
        if (!cleanChannel) {
            throw new ValidationError('channel name cannot be empty', '22023');
        }
        const textPayload = payload === null || payload === undefined ? '' : String(payload);
        const tx = session?.transaction || null;
        if (tx) {
            if (!Array.isArray(tx.pendingNotifications)) {
                tx.pendingNotifications = [];
            }
            const alreadyQueued = tx.pendingNotifications.some(
                n => n.channel === cleanChannel && n.payload === textPayload
            );
            if (!alreadyQueued) {
                tx.pendingNotifications.push({ channel: cleanChannel, payload: textPayload });
            }
            return;
        }
        const senderPid = session?.backendPid ?? session?._activity?.pid ?? process.pid;
        this.publishNotification(senderPid, cleanChannel, textPayload, dbName);
    }

    /**
     * Clears all tracked sessions (primarily for unit test isolation).
     */
    clear() {
        this.sessions.clear();
        this.listenersByChannel.clear();
    }
}

const defaultSessionRegistry = new SessionRegistry();

/**
 * Returns the shared process-wide SessionRegistry singleton.
 * @returns {SessionRegistry}
 */
export function getSessionRegistry() {
    return defaultSessionRegistry;
}
