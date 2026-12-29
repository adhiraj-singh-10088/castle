package com.castle.broker;

import com.castle.protocol.ByteReader;
import com.castle.protocol.ByteWriter;
import com.castle.protocol.ResponseBody;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/**
 * Shared wire builders/parsers for the Week 5 group-handler unit tests (Heartbeat,
 * LeaveGroup, DescribeGroups, session expiry). Builds request bodies field by field in
 * schema order with {@link ByteWriter} and parses responses with {@link ByteReader},
 * always ending with {@code remaining() == 0}.
 */
final class GroupTestSupport {

    private GroupTestSupport() {
    }

    /** Test responses are bytes-only bodies; unwrap the checked IOException. */
    static byte[] body(ResponseBody response) {
        try {
            return response.toByteArray();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    record Proto(String name, byte[] metadata) {
    }

    static Proto proto(String name, String metadata) {
        return new Proto(name, metadata.getBytes(StandardCharsets.UTF_8));
    }

    static List<Proto> defaultProtocols() {
        return List.of(proto("range", "range-meta"));
    }

    static ByteBuffer joinRequest(short version, String groupId, int sessionTimeoutMs,
            int rebalanceTimeoutMs, String memberId, String groupInstanceId,
            String protocolType, List<Proto> protocols) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        w.int32(sessionTimeoutMs);
        if (version >= 1) {
            w.int32(rebalanceTimeoutMs);
        }
        w.string(memberId);
        if (version >= 5) {
            w.string(groupInstanceId);
        }
        w.string(protocolType);
        w.int32(protocols.size());
        for (Proto protocol : protocols) {
            w.string(protocol.name());
            w.int32(protocol.metadata().length).raw(protocol.metadata());
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    record MemberResp(String memberId, String groupInstanceId, byte[] metadata) {
    }

    record JoinResp(int error, int generationId, String protocolName, String leader,
                    String memberId, List<MemberResp> members) {
    }

    static JoinResp parseJoin(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 2) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int error = r.int16();
        int generationId = r.int32();
        String protocolName = r.string();
        String leader = r.string();
        String memberId = r.string();
        int count = r.arrayCount();
        List<MemberResp> members = new ArrayList<>(Math.max(count, 0));
        for (int i = 0; i < count; i++) {
            String id = r.string();
            String instanceId = version >= 5 ? r.string() : null;
            int length = r.int32();
            byte[] metadata = r.bytes(length);
            members.add(new MemberResp(id, instanceId, metadata));
        }
        assertEquals(0, r.remaining());
        return new JoinResp(error, generationId, protocolName, leader, memberId, members);
    }

    static JoinGroupReply joinReply(BrokerState state, short version, ByteBuffer body) {
        return JoinGroupHandler.handle(version, body, state);
    }

    static JoinResp join(BrokerState state, short version, String groupId, String memberId,
            List<Proto> protocols) {
        JoinGroupReply reply = JoinGroupHandler.handle(version,
                joinRequest(version, groupId, 30000, 10000, memberId, null, "consumer", protocols),
                state);
        return parseJoin(version, body(((JoinGroupReply.Answer) reply).body()));
    }

    static JoinResp joinWithClient(BrokerState state, String groupId, String memberId,
            String groupInstanceId, List<Proto> protocols, String clientId, String clientHost) {
        JoinGroupReply reply = JoinGroupHandler.handle((short) 5,
                joinRequest((short) 5, groupId, 30000, 10000, memberId, groupInstanceId, "consumer",
                        protocols), state, clientId, clientHost);
        return parseJoin((short) 5, body(((JoinGroupReply.Answer) reply).body()));
    }

    /** v5 KIP-394 round trip: empty id → 79 + generated id, rejoin → generation 1 member. */
    static String establish(BrokerState state, String groupId) {
        JoinResp required = join(state, (short) 5, groupId, "", defaultProtocols());
        assertEquals(79, required.error());
        JoinResp joined = join(state, (short) 5, groupId, required.memberId(), defaultProtocols());
        assertEquals(0, joined.error());
        return required.memberId();
    }

    static ByteBuffer syncRequest(short version, String groupId, int generationId, String memberId,
            String groupInstanceId, Map<String, byte[]> assignments) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        w.int32(generationId);
        w.string(memberId);
        if (version >= 3) {
            w.string(groupInstanceId);
        }
        w.int32(assignments.size());
        for (Map.Entry<String, byte[]> entry : assignments.entrySet()) {
            w.string(entry.getKey());
            w.int32(entry.getValue().length).raw(entry.getValue());
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    record SyncResp(int error, byte[] assignment) {
    }

    static SyncResp parseSync(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 1) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int error = r.int16();
        int length = r.int32();
        byte[] assignment = r.bytes(Math.max(length, 0));
        assertEquals(0, r.remaining());
        return new SyncResp(error, assignment);
    }

    static byte[] syncBytes(BrokerState state, String groupId, int generationId, String memberId,
            Map<String, byte[]> assignments) {
        SyncGroupReply reply = SyncGroupHandler.handle((short) 3,
                syncRequest((short) 3, groupId, generationId, memberId, null, assignments), state);
        assertInstanceOf(SyncGroupReply.Answer.class, reply);
        byte[] body = body(((SyncGroupReply.Answer) reply).body());
        assertEquals(0, parseSync((short) 3, body).error());
        return body;
    }

    static ByteBuffer heartbeatRequest(short version, String groupId, int generationId,
            String memberId, String groupInstanceId) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        w.int32(generationId);
        w.string(memberId);
        if (version >= 3) {
            w.string(groupInstanceId);
        }
        return ByteBuffer.wrap(w.toByteArray());
    }

    static byte[] heartbeatBytes(BrokerState state, short version, String groupId, int generationId,
            String memberId, String groupInstanceId) {
        return HeartbeatHandler.handle(version,
                heartbeatRequest(version, groupId, generationId, memberId, groupInstanceId), state);
    }

    static int heartbeat(BrokerState state, short version, String groupId, int generationId,
            String memberId, String groupInstanceId) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(
                heartbeatBytes(state, version, groupId, generationId, memberId, groupInstanceId)));
        if (version >= 1) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int error = r.int16();
        assertEquals(0, r.remaining());
        return error;
    }

    record LeaveMemberInput(String memberId, String groupInstanceId) {
    }

    record LeaveMemberResp(String memberId, String groupInstanceId, int error) {
    }

    record LeaveResp(int error, List<LeaveMemberResp> members) {
    }

    static byte[] leaveBytes(BrokerState state, short version, String groupId,
            List<LeaveMemberInput> members) {
        ByteWriter w = new ByteWriter();
        w.string(groupId);
        if (version <= 2) {
            w.string(members.get(0).memberId());
        } else {
            w.int32(members.size());
            for (LeaveMemberInput member : members) {
                w.string(member.memberId());
                w.string(member.groupInstanceId());
            }
        }
        return LeaveGroupHandler.handle(version, ByteBuffer.wrap(w.toByteArray()), state);
    }

    static LeaveResp parseLeave(short version, byte[] body) {
        ByteReader r = new ByteReader(ByteBuffer.wrap(body));
        if (version >= 1) {
            assertEquals(0, r.int32());          // throttle_time_ms
        }
        int error = r.int16();
        List<LeaveMemberResp> members = new ArrayList<>();
        if (version >= 3) {
            int count = r.arrayCount();
            for (int i = 0; i < count; i++) {
                String memberId = r.string();
                String instanceId = r.string();
                int memberError = r.int16();
                members.add(new LeaveMemberResp(memberId, instanceId, memberError));
            }
        }
        assertEquals(0, r.remaining());
        return new LeaveResp(error, members);
    }

    static LeaveResp leave(BrokerState state, short version, String groupId,
            List<LeaveMemberInput> members) {
        return parseLeave(version, leaveBytes(state, version, groupId, members));
    }
}
