import ValidationError from './errors/ValidationError.js';

/**
 * Creates a PostgreSQL query_canceled (57014) error for statement_timeout expiration.
 * @returns {ValidationError}
 */
export function createStatementTimeoutError() {
    return new ValidationError('canceling statement due to statement timeout', '57014');
}

/**
 * Creates a PostgreSQL query_canceled (57014) error for explicit client/session cancellation.
 * @returns {ValidationError}
 */
export function createUserCancelError() {
    return new ValidationError('canceling statement due to user request', '57014');
}

/**
 * Cooperatively checks whether the active query on `session` has been canceled or exceeded
 * its `statement_timeout` deadline, throwing SQLSTATE 57014 if so.
 * @param {Object|null|undefined} session - Active client session
 */
export function checkCancellation(session) {
    if (!session) {
        return;
    }

    const controller = session.activeQueryController;
    if (controller?.signal?.aborted) {
        throw controller.signal.reason || createUserCancelError();
    }

    if (session.activeQueryDeadline > 0 && Date.now() >= session.activeQueryDeadline) {
        const err = createStatementTimeoutError();
        if (controller && !controller.signal.aborted) {
            controller.abort(err);
        }
        throw err;
    }
}

export const EVENT_LOOP_YIELD_INTERVAL = 2048;

/**
 * Cooperatively checks query cancellation / `statement_timeout` and periodically yields
 * control back to the Node.js event loop (`setImmediate`) every `EVENT_LOOP_YIELD_INTERVAL`
 * iterations so CPU-bound loops never starve socket I/O, timers, or PgWire `CancelRequest` frames.
 * When `counter` is omitted, yields unconditionally before re-checking cancellation.
 * @param {Object|null|undefined} session - Active client session
 * @param {number} [counter] - Monotonic loop iteration counter
 * @returns {Promise<void>}
 */
export async function checkCancellationAndYield(session, counter) {
    checkCancellation(session);
    if (counter === undefined || (counter > 0 && (counter & (EVENT_LOOP_YIELD_INTERVAL - 1)) === 0)) {
        await new Promise((resolve) => setImmediate(resolve));
        checkCancellation(session);
    }
}
