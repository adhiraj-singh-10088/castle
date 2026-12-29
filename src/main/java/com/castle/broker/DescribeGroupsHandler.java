package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 15 — the admin/CLI read side of the group coordinator
 * ({@code kafka-consumer-groups.sh --describe}): group state, protocol type and
 * selected assignor, and every member with its client id/host and — while STABLE —
 * the subscription metadata and the assignment blob the leader computed.
 *
 * <p>Request v0–4 (schema order):
 * <pre>
 *   groups[]                       []string
 *   include_authorized_operations  bool     (v3+)
 * </pre>
 *
 * <p>Response v0–4:
 * <pre>
 *   throttle_time_ms int32       (v1+)
 *   groups[] {
 *     error_code   int16
 *     group_id     string
 *     group_state  string          "Stable" / "CompletingRebalance" / "PreparingRebalance"
 *                                  / "Empty" for a known group, "Dead" for an unknown one
 *     protocol_type   string       ("consumer")
 *     protocol_data   string       (the selected assignor name while STABLE, else "")
 *     members[] {
 *       member_id            string
 *       group_instance_id    string   (v4+, nullable)
 *       client_id            string   (the JoinGroup request header's client id)
 *       client_host          string   (the peer address, e.g. "/127.0.0.1")
 *       member_metadata      bytes    (selected protocol's subscription metadata; "" not STABLE)
 *       member_assignment    bytes    (stored assignment; "" not STABLE)
 *     }
 *     authorized_operations int32   (v3+)
 *   }
 * </pre>
 *
 * <p>The response shapes are pinned against Kafka 3.9 on 9093 (29 Dec): unknown group
 * → error 0 with state "Dead" and empty strings; non-stable states carry empty
 * member_metadata/member_assignment; state names are Kafka's enum names. For v3+
 * authorized_operations, castle sends INT32_MIN ("not requested / unknown"), the same
 * no-ACL convention as Metadata's authorized-operations fields — the real broker
 * returned 328 only because its default authorizer permits every operation.
 */
public final class DescribeGroupsHandler {

    private DescribeGroupsHandler() {
    }

    public static byte[] handle(short version, ByteBuffer body, BrokerState state) {
        ByteReader r = new ByteReader(body);
        int count = r.arrayCount();
        if (count < -1) {
            return encodeMalformed(version);
        }
        List<String> groupIds = new ArrayList<>(Math.max(count, 0));
        for (int i = 0; i < count; i++) {
            String groupId = r.string();
            groupIds.add(groupId == null ? "" : groupId);
        }
        if (version >= 3) {
            r.bool();                                           // include_authorized_operations
        }
        List<GroupCoordinator.GroupDescription> descriptions = new ArrayList<>(groupIds.size());
        for (String groupId : groupIds) {
            descriptions.add(state.groups().describe(groupId));
        }
        return encode(version, descriptions);
    }

    private static byte[] encode(short version, List<GroupCoordinator.GroupDescription> descriptions) {
        ByteWriter w = new ByteWriter(256);
        Responses.throttleTime(w, version, 1);
        w.int32(descriptions.size());
        for (GroupCoordinator.GroupDescription group : descriptions) {
            w.int16(group.error().wire());
            w.string(group.groupId());
            w.string(group.state());
            w.string(group.protocolType());
            w.string(group.protocolData());
            w.int32(group.members().size());
            for (GroupCoordinator.DescribedMember member : group.members()) {
                w.string(member.memberId());
                if (version >= 4) {
                    w.string(member.groupInstanceId());
                }
                w.string(member.clientId());
                w.string(member.clientHost());
                w.int32(member.metadata().length).raw(member.metadata());
                w.int32(member.assignment().length).raw(member.assignment());
            }
            if (version >= 3) {
                w.int32(Integer.MIN_VALUE);
            }
        }
        return w.toByteArray();
    }

    private static byte[] encodeMalformed(short version) {
        ByteWriter w = new ByteWriter(32);
        Responses.throttleTime(w, version, 1);
        w.int32(1);
        w.int16(ErrorCode.INVALID_REQUEST.wire());
        w.string("");
        w.string("");
        w.string("");
        w.string("");
        w.int32(0);
        if (version >= 3) {
            w.int32(Integer.MIN_VALUE);
        }
        return w.toByteArray();
    }
}
