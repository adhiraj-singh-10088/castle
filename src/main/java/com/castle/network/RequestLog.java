package com.castle.network;

import com.castle.protocol.Header;

import java.util.concurrent.locks.ReentrantLock;

/**
 * Structured request logging: one line per request, one per connection event.
 *
 * <p>Format — {@code key=value} fields, greppable and diffable:
 * <pre>
 *   conn=1 opened peer=127.0.0.1:51234
 *   conn=1 api=Metadata v=8 corr=1 client="adminclient-1" reqBytes=52 respBytes=380 durMs=1
 *   conn=1 api=Produce v=3 corr=2 client="p" reqBytes=64 respBytes=0 durMs=0 note=no response: api_key 0 not spoken
 *   conn=1 closed reason=client
 * </pre>
 *
 * <p>The one-line-per-request rule is the row's "structured request logging": the old
 * server printed five lines per request (frame, hexdump, header, response), which is
 * unreadable under load and un-correlatable afterwards. The raw hex dump belongs to a
 * wire investigation, not to steady state — {@link Server} prints it only when the
 * {@code castle.hexdump} system property is set.
 *
 * <p><b>Why one lock.</b> 50 connection threads log concurrently. {@code System.out} is
 * a {@code PrintStream} whose methods are {@code synchronized}; a virtual thread blocked
 * on a monitor pins its carrier thread, and under test runners stdout is itself a
 * forwarding stream that takes another lock. Enough simultaneous log calls can starve
 * the carrier pool. A {@link ReentrantLock} is virtual-thread friendly (the waiter
 * unmounts), so serialising the whole line on it keeps writes atomic without pinning
 * anything.
 */
final class RequestLog {

    /** Wire debugging is opt-in: {@code -Dcastle.hexdump=true} prints each frame's bytes. */
    static final boolean HEXDUMP = Boolean.getBoolean("castle.hexdump");

    private static final ReentrantLock LOG_LOCK = new ReentrantLock();

    private RequestLog() {
    }

    private static void line(String text) {
        LOG_LOCK.lock();
        try {
            System.out.println(text);
        } finally {
            LOG_LOCK.unlock();
        }
    }

    static void opened(long connectionId, String peer) {
        line("conn=%d opened peer=%s".formatted(connectionId, peer));
    }

    static void closed(long connectionId, String reason) {
        line("conn=%d closed reason=%s".formatted(connectionId, reason));
    }

    /**
     * One line per request. {@code note} carries the exception path (rejection, shutdown);
     * pass {@code null} when the request was answered normally.
     */
    static void request(long connectionId, Header header, int requestBytes, int responseBytes,
                        long startNanos, String note) {
        String text = "conn=%d api=%s v=%d corr=%d client=%s reqBytes=%d respBytes=%d durMs=%d"
                .formatted(connectionId, Header.apiName(header.apiKey()), header.apiVersion(),
                        header.correlationId(), header.clientId() == null ? "null" : "\"" + header.clientId() + "\"",
                        requestBytes, responseBytes,
                        (System.nanoTime() - startNanos) / 1_000_000);
        if (note != null) {
            text += " note=" + note;
        }
        line(text);
    }
}
