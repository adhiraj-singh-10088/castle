package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;

/**
 * API key 22 — hand out producer ids so an idempotent producer can start.
 *
 * <p>Since Kafka 3.0 the Java producer defaults {@code enable.idempotence=true} and
 * sends InitProducerId right after the Metadata exchange. The response is fatal to
 * the producer if it is an error or an unsupported version, so this small handler is
 * the difference between "the console producer works" and "the demo dies on connect"
 * (PLAN.md's negotiation trap).
 *
 * <p>Request, v0 and v1 (identical — v2 is the first flexible version, not advertised):
 * transactional_id (nullable string), transaction_timeout_ms (int32).
 *
 * <p>Response, v0–1: throttle_time_ms (int32), error_code (int16), producer_id
 * (int64), producer_epoch (int16). Pinned against reference Kafka 3.9 on 9093: a
 * fresh producer id per request, epoch 0, error 0 for a null transactional id; a
 * non-null transactional id gets NOT_COORDINATOR (16) — castle has no transaction
 * coordinator, transactions are out of scope, and that is what the reference broker
 * answers in its default single-node config.
 */
public final class InitProducerIdHandler {

    private InitProducerIdHandler() {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        String transactionalId = r.string();
        r.int32();                                     // transaction_timeout_ms — only meaningful for txns

        ByteWriter w = new ByteWriter(32);
        Responses.throttleTime(w, version, 0);
        if (transactionalId != null) {
            w.int16(ErrorCode.NOT_COORDINATOR.wire());
            w.int64(-1);                               // producer_id: none
            w.int16(-1);                               // producer_epoch: none
        } else {
            w.int16(ErrorCode.NONE.wire());
            w.int64(state.nextProducerId());
            w.int16(0);                                // a fresh producer id starts at epoch 0
        }
        return w.toByteArray();
    }
}
