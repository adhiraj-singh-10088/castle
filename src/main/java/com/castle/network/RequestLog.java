package com.castle.network;

import com.castle.protocol.Header;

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
 */
final class RequestLog {

    /** Wire debugging is opt-in: {@code -Dcastle.hexdump=true} prints each frame's bytes. */
    static final boolean HEXDUMP = Boolean.getBoolean("castle.hexdump");

    private RequestLog() {
    }

    static void opened(long connectionId, String peer) {
        System.out.printf("conn=%d opened peer=%s%n", connectionId, peer);
    }

    static void closed(long connectionId, String reason) {
        System.out.printf("conn=%d closed reason=%s%n", connectionId, reason);
    }

    /**
     * One line per request. {@code note} carries the exception path (rejection, shutdown);
     * pass {@code null} when the request was answered normally.
     */
    static void request(long connectionId, Header header, int requestBytes, int responseBytes,
                        long startNanos, String note) {
        String line = "conn=%d api=%s v=%d corr=%d client=%s reqBytes=%d respBytes=%d durMs=%d"
                .formatted(connectionId, Header.apiName(header.apiKey()), header.apiVersion(),
                        header.correlationId(), header.clientId() == null ? "null" : "\"" + header.clientId() + "\"",
                        requestBytes, responseBytes,
                        (System.nanoTime() - startNanos) / 1_000_000);
        if (note != null) {
            line += " note=" + note;
        }
        System.out.println(line);
    }
}
