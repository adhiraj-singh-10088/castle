package com.castle.broker;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static com.castle.broker.OffsetTestSupport.FetchResp;
import static com.castle.broker.OffsetTestSupport.TopicOffsets;
import static com.castle.broker.OffsetTestSupport.commitOne;
import static com.castle.broker.OffsetTestSupport.fetch;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * OffsetFetch v1–5: the version guards (throttle from v3, top-level error from v2,
 * leader epoch from v5), the uncommitted-partition shape (-1 offset, -1 epoch, ""
 * metadata, error 0), null topics = only committed partitions, and the unknown/empty
 * group answers. Shapes pinned on reference Kafka 3.9 (9093, 30 Dec).
 *
 * <p>Run with: {@code mvn -q -Dtest=OffsetFetchHandlerTest test}
 */
class OffsetFetchHandlerTest {

    @TempDir
    Path tmp;

    private BrokerState state;

    @BeforeEach
    void setUp() throws Exception {
        state = BrokerState.singleBroker("127.0.0.1", 0, tmp);
        state.topics().create("demo", 2);
        state.topics().create("other", 1);
    }

    @AfterEach
    void tearDown() throws IOException {
        state.close();
    }

    private static Map<String, List<Integer>> topics(Object... nameAndLists) {
        Map<String, List<Integer>> map = new LinkedHashMap<>();
        for (int i = 0; i < nameAndLists.length; i += 2) {
            @SuppressWarnings("unchecked")
            List<Integer> list = (List<Integer>) nameAndLists[i + 1];
            map.put((String) nameAndLists[i], list);
        }
        return map;
    }

    @Test
    @DisplayName("v1 has no throttle, no top-level error and no leader epoch")
    void v1Shape() {
        assertEquals(0, commitOne(state, (short) 5, "g", -1, "", null, "demo", 0, 50, 4, "meta"));
        FetchResp resp = fetch(state, (short) 1, "g", Map.of("demo", List.of(0, 1)));
        assertNull(resp.topError());
        assertEquals(1, resp.topics().size());
        TopicOffsets topic = resp.topics().get(0);
        assertEquals("demo", topic.name());
        assertEquals(2, topic.partitions().size());
        assertEquals(0, topic.partitions().get(0).index());
        assertEquals(50, topic.partitions().get(0).offset());
        assertNull(topic.partitions().get(0).leaderEpoch());
        assertEquals("meta", topic.partitions().get(0).metadata());
        assertEquals(0, topic.partitions().get(0).error());
        // uncommitted partition: -1 offset, "" metadata, error 0
        assertEquals(1, topic.partitions().get(1).index());
        assertEquals(-1, topic.partitions().get(1).offset());
        assertEquals("", topic.partitions().get(1).metadata());
        assertEquals(0, topic.partitions().get(1).error());
    }

    @Test
    @DisplayName("v2–5 add top-level error (v2), throttle (v3) and leader epoch (v5) at the schema positions")
    void v2ToV5Shapes() {
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 50, 4, "meta"));
        for (short version = 2; version <= 5; version++) {
            FetchResp resp = fetch(state, version, "g", Map.of("demo", List.of(0, 1)));
            assertEquals(0, resp.topError(), "top error v" + version);
            if (version == 5) {
                assertEquals(4, resp.topics().get(0).partitions().get(0).leaderEpoch());
                assertEquals(-1, resp.topics().get(0).partitions().get(1).leaderEpoch());
            } else {
                assertNull(resp.topics().get(0).partitions().get(0).leaderEpoch(), "no epoch v" + version);
            }
            assertEquals(50, resp.topics().get(0).partitions().get(0).offset(), "offset v" + version);
        }
    }

    @Test
    @DisplayName("null topics returns only the partitions the group has committed, grouped by topic")
    void nullTopicsReturnsCommittedOnly() {
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 0, 10, 2, "a"));
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 1, 11, -1, ""));
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "other", 0, 20, -1, "c"));
        FetchResp resp = fetch(state, (short) 5, "g", null);
        assertEquals(2, resp.topics().size());
        assertEquals("demo", resp.topics().get(0).name());
        assertEquals(2, resp.topics().get(0).partitions().size());
        assertEquals(10, resp.topics().get(0).partitions().get(0).offset());
        assertEquals(2, resp.topics().get(0).partitions().get(0).leaderEpoch());
        assertEquals(11, resp.topics().get(0).partitions().get(1).offset());
        assertEquals("other", resp.topics().get(1).name());
        assertEquals(20, resp.topics().get(1).partitions().get(0).offset());
    }

    @Test
    @DisplayName("an unknown group: null topics is empty, explicit topics echo -1/-1/\"\"/0 — top-level error 0")
    void unknownGroupShapes() {
        FetchResp all = fetch(state, (short) 5, "nobody", null);
        assertTrue(all.topics().isEmpty());
        assertEquals(0, all.topError());
        FetchResp explicit = fetch(state, (short) 5, "nobody", Map.of("demo", List.of(0)));
        assertEquals(1, explicit.topics().size());
        assertEquals(-1, explicit.topics().get(0).partitions().get(0).offset());
        assertEquals(-1, explicit.topics().get(0).partitions().get(0).leaderEpoch());
        assertEquals("", explicit.topics().get(0).partitions().get(0).metadata());
        assertEquals(0, explicit.topics().get(0).partitions().get(0).error());
        assertEquals(0, explicit.topError());
    }

    @Test
    @DisplayName("the empty group id is an ordinary key: commits under \"\" are fetched back")
    void emptyGroupIdIsAKey() {
        assertEquals(0, commitOne(state, (short) 7, "", -1, "", null, "demo", 0, 3, -1, "empty"));
        FetchResp all = fetch(state, (short) 5, "", null);
        assertEquals(1, all.topics().size());
        assertEquals(3, all.topics().get(0).partitions().get(0).offset());
        assertEquals("empty", all.topics().get(0).partitions().get(0).metadata());
    }

    @Test
    @DisplayName("topic existence is never validated: an explicit unknown topic is echoed as uncommitted")
    void unknownTopicIsEchoed() {
        FetchResp resp = fetch(state, (short) 5, "g", Map.of("ghost", List.of(0, 7)));
        assertEquals(1, resp.topics().size());
        assertEquals("ghost", resp.topics().get(0).name());
        assertEquals(2, resp.topics().get(0).partitions().size());
        assertEquals(-1, resp.topics().get(0).partitions().get(0).offset());
        assertEquals(7, resp.topics().get(0).partitions().get(1).index());
        assertEquals(-1, resp.topics().get(0).partitions().get(1).offset());
    }

    @Test
    @DisplayName("request topic and partition order is preserved across multiple topics")
    void requestOrderIsPreserved() {
        assertEquals(0, commitOne(state, (short) 7, "g", -1, "", null, "demo", 1, 5, -1, ""));
        FetchResp resp = fetch(state, (short) 5, "g", topics("other", List.of(0), "demo", List.of(1, 0)));
        assertEquals(2, resp.topics().size());
        assertEquals("other", resp.topics().get(0).name());
        assertEquals("demo", resp.topics().get(1).name());
        assertEquals(1, resp.topics().get(1).partitions().get(0).index());
        assertEquals(5, resp.topics().get(1).partitions().get(0).offset());
        assertEquals(0, resp.topics().get(1).partitions().get(1).index());
        assertEquals(-1, resp.topics().get(1).partitions().get(1).offset());
    }

    @Test
    @DisplayName("v1 with a null topics array is not a legal request: answers an empty topics array")
    void v1NullTopicsAnswersEmpty() {
        FetchResp resp = fetch(state, (short) 1, "g", null);
        assertTrue(resp.topics().isEmpty());
        assertNull(resp.topError());
    }
}
