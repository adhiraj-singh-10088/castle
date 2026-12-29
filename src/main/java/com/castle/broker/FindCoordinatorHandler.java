package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;

/**
 * API key 10 — which broker coordinates this group (or transactional id).
 *
 * <p>Request v0–2: {@code key} (string) and, from v1, {@code key_type} (int8:
 * 0 = group, 1 = transaction). Response v0: error_code, node_id, host, port.
 * v1–2 add throttle_time_ms at the front and error_message after the error code.
 *
 * <p>One broker, so every group key maps to this node. Transactional lookups answer
 * NOT_COORDINATOR (16): transactions are out of scope and castle has no transaction
 * coordinator, the same answer the reference broker gave our InitProducerId probe
 * for a transactional id. An unknown key_type is INVALID_REQUEST (42), as pinned on
 * Kafka 3.9 (9093 probe, 28 Dec). Success carries Kafka's literal {@code "NONE"}
 * error message (the Errors.NONE message) — pinned from the same probe, v1 and v2.
 */
public final class FindCoordinatorHandler {

    private FindCoordinatorHandler() {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        r.string();                                            // key (group id or transactional id)
        int keyType = version >= 1 ? r.int8() : 0;             // v0 is always a group lookup

        ErrorCode error;
        String message;
        if (keyType == 0) {
            error = ErrorCode.NONE;
            message = "NONE";                                   // Errors.NONE.message(), as Kafka sends it
        } else if (keyType == 1) {
            error = ErrorCode.NOT_COORDINATOR;
            message = "This is not the correct coordinator.";
        } else {
            error = ErrorCode.INVALID_REQUEST;
            message = "This most likely occurs because of a request being malformed by the client "
                    + "library or the message was sent to an incompatible broker. See the broker logs "
                    + "for more details.";
        }
        boolean found = error == ErrorCode.NONE;

        ByteWriter w = new ByteWriter(64);
        Responses.throttleTime(w, version, 1);
        w.int16(error.wire());
        if (version >= 1) {
            w.string(message);
        }
        w.int32(found ? state.nodeId() : -1);
        w.string(found ? state.host() : "");
        w.int32(found ? state.port() : -1);
        return w.toByteArray();
    }
}
