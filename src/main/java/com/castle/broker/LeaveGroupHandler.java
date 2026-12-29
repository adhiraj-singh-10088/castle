package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 13 — a member leaves its group (consumer close, or administrative removal).
 * Removing a member from a STABLE group starts a rebalance; the last member leaving
 * empties the group.
 *
 * <p>Request v0–3 (schema order):
 * <pre>
 *   group_id   string
 *   member_id  string          (v0–2 only — single-member form)
 *   members[]  { member_id string, group_instance_id string (nullable) }   (v3+)
 * </pre>
 *
 * <p>Response v0–3:
 * <pre>
 *   throttle_time_ms  int32   (v1+)
 *   error_code        int16
 *   members[]         { member_id string, group_instance_id string (nullable),
 *                       error_code int16 }   (v3+)
 * </pre>
 *
 * <p>v4 is the first flexible version and v5 adds the per-member Reason field; castle
 * advertises 0–3 so the batch identity form is non-flexible. v0–2 responses cannot
 * carry per-member errors, so Kafka's response constructor flattens the single
 * member's error to the top level — an unknown member is 25 at the top level in
 * v0–2 and 0 + members[0].error=25 in v3 (pinned on 9093, 29 Dec). An empty group id
 * is top-level 24 with an empty members array.
 */
public final class LeaveGroupHandler {

    private LeaveGroupHandler() {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        String groupId = r.string();
        List<GroupCoordinator.LeaveMember> members = new ArrayList<>();
        if (version <= 2) {
            String raw = r.string();
            members.add(new GroupCoordinator.LeaveMember(raw == null ? "" : raw, null));
        } else {
            int count = r.arrayCount();
            if (count < -1) {
                return encodeError(version, ErrorCode.INVALID_REQUEST);
            }
            for (int i = 0; i < count; i++) {
                String raw = r.string();
                String instanceId = r.string();
                members.add(new GroupCoordinator.LeaveMember(raw == null ? "" : raw, instanceId));
            }
        }
        GroupCoordinator.LeaveResult result = state.groups().leave(groupId, members);
        return encode(version, result);
    }

    private static byte[] encode(short version, GroupCoordinator.LeaveResult result) {
        ByteWriter w = new ByteWriter(96);
        Responses.throttleTime(w, version, 1);
        if (version >= 3) {
            w.int16(result.error().wire());
            w.int32(result.members().size());
            for (GroupCoordinator.LeaveMemberResult member : result.members()) {
                w.string(member.memberId());
                w.string(member.groupInstanceId());
                w.int16(member.error().wire());
            }
        } else {
            ErrorCode error = result.error();
            if (error == ErrorCode.NONE) {
                error = result.members().isEmpty()
                        ? ErrorCode.NONE
                        : result.members().get(0).error();
            }
            w.int16(error.wire());
        }
        return w.toByteArray();
    }

    private static byte[] encodeError(short version, ErrorCode error) {
        ByteWriter w = new ByteWriter(32);
        Responses.throttleTime(w, version, 1);
        w.int16(error.wire());
        if (version >= 3) {
            w.int32(0);
        }
        return w.toByteArray();
    }
}
