package com.castle.protocol;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Kafka request header, version 1 — the four fields every request carries.
 *
 * <pre>
 *   api_key        int16     which API this is (0 = Produce, 3 = Metadata, 18 = ApiVersions …)
 *   api_version    int16     which version of that API the client is speaking
 *   correlation_id int32     the client's request id; the response must echo it back
 *   client_id      string    int16 length then UTF-8 bytes; -1 means null
 * </pre>
 *
 * <p>That is 8 bytes of fixed width plus the client id, so a request header is never less than
 * 10 bytes and the first 20 bytes of a frame always contain all four fields.
 *
 * @param apiKey        API key, e.g. 18 for ApiVersions
 * @param apiVersion    version of that API
 * @param correlationId client-chosen id, echoed in the response
 * @param clientId      client-supplied name, or {@code null} when the length was -1
 */
public record Header(short apiKey, short apiVersion, int correlationId, String clientId) {

    /**
     * Decodes a request header from the start of {@code frame}.
     *
     * <p>TODO — this is yours to write. Read the four fields above in order. Two details that
     * matter:
     * <ul>
     *   <li>{@link ByteBuffer} is big-endian by default, which is exactly what Kafka uses.
     *       Do not flip it.</li>
     *   <li>A length of {@code -1} means a null client id — not an empty string.</li>
     * </ul>
     * Leave the buffer's position just after the client id; the body starts there.
     */
    public static Header parse(ByteBuffer frame) {
        throw new UnsupportedOperationException("TODO: read api_key, api_version, correlation_id, client_id");
    }

    /** Human-readable form for the log line. */
    public String describe() {
        return "api_key=%d(%s) api_version=%d correlation_id=%d client_id=%s"
                .formatted(apiKey, apiName(apiKey), apiVersion, correlationId,
                        clientId == null ? "null" : "\"" + clientId + "\"");
    }

    /** Enough of the API keys to recognise what your broker is being asked. */
    public static String apiName(short apiKey) {
        return switch (apiKey) {
            case 0 -> "Produce";
            case 1 -> "Fetch";
            case 2 -> "ListOffsets";
            case 3 -> "Metadata";
            case 8 -> "OffsetCommit";
            case 9 -> "OffsetFetch";
            case 10 -> "FindCoordinator";
            case 11 -> "JoinGroup";
            case 12 -> "Heartbeat";
            case 13 -> "LeaveGroup";
            case 14 -> "SyncGroup";
            case 18 -> "ApiVersions";
            case 19 -> "CreateTopics";
            case 22 -> "InitProducerId";
            default -> "unknown";
        };
    }

    /** Convenience for tests. */
    static Header decode(byte[] frame) {
        return parse(ByteBuffer.wrap(frame));
    }

    static byte[] utf8(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
