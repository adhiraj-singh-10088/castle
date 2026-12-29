package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ErrorCode;
import com.castle.protocol.ResponseBody;
import com.castle.protocol.Responses;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;

/**
 * API key 11 — a consumer joins a group; the coordinator runs the classic
 * membership state machine and answers with a member id, generation, leader and
 * (for the leader) the other members' subscription metadata.
 *
 * <p>Request v0–5 (schema order):
 * <pre>
 *   group_id              string
 *   session_timeout_ms    int32
 *   rebalance_timeout_ms  int32     (v1+; defaulted to session_timeout when absent or ≤0)
 *   member_id             string    "" = unknown member (first join)
 *   group_instance_id     string    (v5+, nullable — static membership)
 *   protocol_type         string    ("consumer")
 *   protocols[]           { name string, metadata bytes }
 * </pre>
 *
 * <p>Response v0–5:
 * <pre>
 *   throttle_time_ms  int32       (v2+)
 *   error_code        int16
 *   generation_id     int32       (-1 on errors and MEMBER_ID_REQUIRED)
 *   protocol_name     string      (the selected assignor; "" on errors)
 *   leader            string      (the leader's member id; "" on errors)
 *   member_id         string      (the member id assigned to this client)
 *   members[]         { member_id string, group_instance_id string (v5+, nullable),
 *                       metadata bytes }   — empty for followers, the whole group for the leader
 * </pre>
 *
 * <p>v4+ uses KIP-394's two-request handshake: an empty member id on a dynamic join
 * gets MEMBER_ID_REQUIRED (79) plus a generated id, and the client rejoins with it.
 * The response shapes (79 fields, error shapes for 23/24/25/26) are pinned against
 * Kafka 3.9 on 9093 (raw probes, 28 Dec). The state machine lives in
 * {@link GroupCoordinator}; a join that must wait for other members returns
 * {@link JoinGroupReply.Delayed} instead of bytes.
 */
public final class JoinGroupHandler {

    private JoinGroupHandler() {
    }

    /** Unit-test overload: no connection metadata (client id/host stay empty). */
    public static JoinGroupReply handle(short version, ByteBuffer body, BrokerState state) {
        return handle(version, body, state, "", "");
    }

    public static JoinGroupReply handle(short version, ByteBuffer body, BrokerState state,
            String clientId, String clientHost) {
        ByteReader r = new ByteReader(body);
        String groupId = r.string();
        int sessionTimeoutMs = r.int32();
        int rebalanceTimeoutMs = version >= 1 ? r.int32() : sessionTimeoutMs;
        if (rebalanceTimeoutMs <= 0) {
            rebalanceTimeoutMs = sessionTimeoutMs;
        }
        String memberId = nonNull(r.string());
        String groupInstanceId = version >= 5 ? r.string() : null;
        String protocolType = r.string();
        int protocolCount = r.arrayCount();

        List<GroupCoordinator.Protocol> protocols = new ArrayList<>(Math.max(protocolCount, 0));
        boolean malformed = protocolCount < -1;
        for (int i = 0; i < protocolCount && !malformed; i++) {
            String name = r.string();
            int length = r.int32();
            if (length < 0 || length > r.remaining()) {
                malformed = true;
                break;
            }
            protocols.add(new GroupCoordinator.Protocol(name, r.bytes(length)));
        }
        if (malformed) {
            return new JoinGroupReply.Answer(encode(version, GroupCoordinator.JoinResult.error(memberId, ErrorCode.INVALID_REQUEST)));
        }

        GroupCoordinator.JoinRequest request = new GroupCoordinator.JoinRequest(groupId,
                sessionTimeoutMs, rebalanceTimeoutMs, memberId, groupInstanceId, protocolType,
                protocols, version >= 4, clientId, clientHost);
        GroupCoordinator.JoinOutcome outcome = state.groups().join(request);
        if (outcome instanceof GroupCoordinator.JoinOutcome.Answer answer) {
            return new JoinGroupReply.Answer(encode(version, answer.result()));
        }
        GroupCoordinator.PendingJoin pending = ((GroupCoordinator.JoinOutcome.Delayed) outcome).pending();
        DelayedResponse delayed = new DelayedResponse(pending.timeoutMs(),
                pending::isComplete,
                () -> encode(version, pending.result()),
                () -> encode(version, pending.timeoutResult()));
        pending.attach(delayed);
        return new JoinGroupReply.Delayed(delayed);
    }

    private static String nonNull(String value) {
        return value == null ? "" : value;
    }

    private static ResponseBody encode(short version, GroupCoordinator.JoinResult result) {
        ByteWriter w = new ByteWriter(128);
        Responses.throttleTime(w, version, 2);
        w.int16(result.error().wire());
        w.int32(result.generationId());
        w.string(result.protocolName());
        w.string(result.leaderId());
        w.string(result.memberId());
        w.int32(result.members().size());
        for (GroupCoordinator.JoinMember member : result.members()) {
            w.string(member.memberId());
            if (version >= 5) {
                w.string(member.groupInstanceId());
            }
            w.int32(member.metadata().length).raw(member.metadata());
        }
        return ResponseBody.of(w.toByteArray());
    }
}
