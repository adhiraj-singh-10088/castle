package com.castle.broker;

import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;
import com.castle.protocol.SupportedApis;

/**
 * API key 18 — the first request a client sends, and the one that decides the dialect.
 *
 * <p>Modern clients open with ApiVersions at a flexible version (v4) that castle does not
 * speak. The reply is not "close the connection": it is a <b>v0-format body</b> carrying error
 * 35 (UNSUPPORTED_VERSION) plus the api_keys list. The client reads the list, sees the max
 * version for ApiVersions is 2, and retries at v2 on the same connection.
 *
 * <p>Response body (ApiVersionsResponse):
 * <pre>
 *   error_code      int16
 *   api_keys        array of { api_key int16, min_version int16, max_version int16 }
 *   throttle_time_ms int32    (v1+ only, at the end)
 * </pre>
 */
public final class ApiVersionsHandler {

    /** Highest version castle speaks: 2 — the last non-flexible one. */
    public static final short MAX_VERSION = 2;

    private ApiVersionsHandler() {
    }

    public static byte[] handle(short requestVersion) {
        ByteWriter w = new ByteWriter();
        if (requestVersion < 0 || requestVersion > MAX_VERSION) {
            // The handshake fallback, from KafkaApis.handleApiVersionsRequest: an ApiVersions
            // version the broker does not speak gets UNSUPPORTED_VERSION in a v0-format body
            // (no throttle field — the client reads this body at v0 rules) plus the api list,
            // so the client can retry down. ApiVersions is the one API that never closes the
            // connection on a bad version: the client cannot negotiate until it gets this.
            w.int16(ErrorCode.UNSUPPORTED_VERSION.wire());
            writeApiList(w);
            return w.toByteArray();
        }
        w.int16(ErrorCode.NONE.wire());
        writeApiList(w);
        Responses.throttleTime(w, requestVersion, 1);
        return w.toByteArray();
    }

    private static void writeApiList(ByteWriter w) {
        w.int32(SupportedApis.ALL.size());
        for (SupportedApis.Api api : SupportedApis.ALL) {
            w.int16(api.key()).int16(api.minVersion()).int16(api.maxVersion());
        }
    }
}
