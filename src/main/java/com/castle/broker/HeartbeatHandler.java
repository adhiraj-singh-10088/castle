package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;

/**
 * API key 12 — a group member's liveness signal. The heartbeat carries the group, the
 * member's generation and its member id (plus the static group.instance.id from v3)
 * and gets back a single error code: NONE while the member is fine, 27 REBALANCE_IN_PROGRESS
 * when the group is preparing a rebalance (the consumer then rejoins), 22 ILLEGAL_GENERATION
 * on a stale generation, 25 UNKNOWN_MEMBER_ID for an unknown or expired member, 82
 * FENCED_INSTANCE_ID for a static id mapped to someone else, 24 for an empty group id.
 *
 * <p>Request v0–3 (schema order):
 * <pre>
 *   group_id           string
 *   generation_id      int32
 *   member_id          string
 *   group_instance_id  string   (v3+, nullable — static membership)
 * </pre>
 *
 * <p>Response v0–3: throttle_time_ms (v1+), error_code int16.
 *
 * <p>Every accepted heartbeat refreshes the member's session deadline — including the
 * 27 answer during PREPARING_REBALANCE and the NONE during COMPLETING_REBALANCE, since
 * consumers may heartbeat between JoinGroup and SyncGroup (pinned against Kafka 3.9 on
 * 9093, 29 Dec). See {@link GroupCoordinator#heartbeat} for the state machine.
 */
public final class HeartbeatHandler {

    private HeartbeatHandler() {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        String groupId = r.string();
        int generationId = r.int32();
        String rawMemberId = r.string();
        String memberId = rawMemberId == null ? "" : rawMemberId;
        String groupInstanceId = version >= 3 ? r.string() : null;

        ErrorCode error = state.groups().heartbeat(groupId, generationId, memberId, groupInstanceId);

        ByteWriter w = new ByteWriter(16);
        Responses.throttleTime(w, version, 1);
        w.int16(error.wire());
        return w.toByteArray();
    }
}
