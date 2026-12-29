package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.ResponseBody;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * API key 14 — the group members receive the assignment the client-side leader
 * computed. Castle never decodes the assignment blob: it stores the bytes the
 * leader sent for each member and hands each member its own back unchanged.
 *
 * <p>Request v0–3 (schema order):
 * <pre>
 *   group_id          string
 *   generation_id     int32
 *   member_id         string
 *   group_instance_id string  (v3+, nullable)
 *   assignments[]     { member_id string, assignment bytes }
 * </pre>
 *
 * <p>Response v0–3: throttle_time_ms (v1+), error_code int16, assignment bytes
 * (int32 length; length 0 on errors — pinned on 9093). In COMPLETING_REBALANCE the
 * leader's request carries the whole map and is answered at once; a follower's
 * request waits for the leader and is answered through {@link SyncGroupReply.Delayed}.
 * Errors are Kafka's: 25 unknown member (group absent or member unknown — checked
 * before the generation, as pinned on 9093), 22 illegal generation, 27 rebalance in
 * progress, 24 invalid group id, 82 fenced instance id for a mismatched static id.
 */
public final class SyncGroupHandler {

    private SyncGroupHandler() {
    }

    public static SyncGroupReply handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        String groupId = r.string();
        int generationId = r.int32();
        String memberId = nonNull(r.string());
        String groupInstanceId = version >= 3 ? r.string() : null;
        int assignmentCount = r.arrayCount();
        Map<String, byte[]> assignments = new LinkedHashMap<>();
        boolean malformed = assignmentCount < -1;
        for (int i = 0; i < assignmentCount && !malformed; i++) {
            String id = nonNull(r.string());
            int length = r.int32();
            if (length < -1 || length > r.remaining()) {
                malformed = true;
                break;
            }
            assignments.put(id, length < 0 ? new byte[0] : r.bytes(length));
        }
        if (malformed) {
            return new SyncGroupReply.Answer(encode(version, GroupCoordinator.SyncResult.error(ErrorCode.INVALID_REQUEST)));
        }

        GroupCoordinator.SyncRequest request = new GroupCoordinator.SyncRequest(groupId,
                generationId, memberId, groupInstanceId, assignments);
        GroupCoordinator.SyncOutcome outcome = state.groups().sync(request);
        if (outcome instanceof GroupCoordinator.SyncOutcome.Answer answer) {
            return new SyncGroupReply.Answer(encode(version, answer.result()));
        }
        GroupCoordinator.PendingSync pending = ((GroupCoordinator.SyncOutcome.Delayed) outcome).pending();
        DelayedResponse delayed = new DelayedResponse(pending.timeoutMs(),
                pending::isComplete,
                () -> encode(version, pending.result()),
                () -> encode(version, pending.timeoutResult()));
        pending.attach(delayed);
        return new SyncGroupReply.Delayed(delayed);
    }

    private static String nonNull(String value) {
        return value == null ? "" : value;
    }

    private static ResponseBody encode(short version, GroupCoordinator.SyncResult result) {
        ByteWriter w = new ByteWriter(64);
        Responses.throttleTime(w, version, 1);
        w.int16(result.error().wire());
        byte[] assignment = result.assignment();
        w.int32(assignment.length).raw(assignment);
        return ResponseBody.of(w.toByteArray());
    }
}
