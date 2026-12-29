package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The official KafkaConsumer against castle's group path: FindCoordinator v2 →
 * JoinGroup v5 (MEMBER_ID_REQUIRED then the real join) → SyncGroup v3. One consumer
 * subscribes to a 2-partition topic; the RangeAssignor runs client-side on the
 * metadata the leader received, and the assignment that reaches the consumer through
 * SyncGroup is the one the leader computed (both partitions).
 *
 * <p>The consumer's next step after assignment is OffsetFetch (key 9), which is
 * Week 6 — the connection closes there and the consumer may retry, so the test waits
 * on the rebalance callback and tolerates errors after it. No records are consumed
 * here; ConsumerIT already proves the fetch path with assign().
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class ConsumerGroupIT {

    private static final String TOPIC = "it-group-subscribe";
    private static final int PARTITIONS = 2;

    private InProcessCastle castle;
    private AdminClient admin;

    @BeforeEach
    void startBroker() throws Exception {
        castle = InProcessCastle.start();
        Properties props = new Properties();
        props.put("bootstrap.servers", castle.bootstrap());
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");
        admin = AdminClient.create(props);
        admin.createTopics(List.of(new NewTopic(TOPIC, PARTITIONS, (short) 1))).all().get();
    }

    @AfterEach
    void stopBroker() throws Exception {
        if (admin != null) {
            admin.close();
        }
        if (castle != null) {
            castle.close();
        }
    }

    @Test
    @DisplayName("subscribe: FindCoordinator v2 → JoinGroup v5 (79 then join) → SyncGroup v3 delivers both partitions")
    void officialConsumerJoinsAndGetsItsAssignment() throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", castle.bootstrap());
        props.put("group.id", "it-consumer-group");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        // Long enough that the heartbeat thread never fires during this test; the
        // heartbeat path has its own IT in ConsumerHeartbeatIT.
        props.put("session.timeout.ms", "120000");
        props.put("heartbeat.interval.ms", "60000");
        props.put("max.poll.interval.ms", "300000");

        CountDownLatch assigned = new CountDownLatch(1);
        AtomicReference<Set<TopicPartition>> assignment = new AtomicReference<>();
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        try {
            consumer.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    assignment.set(new HashSet<>(partitions));
                    assigned.countDown();
                }
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (assigned.getCount() > 0 && System.nanoTime() < deadline) {
                try {
                    consumer.poll(Duration.ofMillis(200));
                } catch (RuntimeException afterAssignment) {
                    // OffsetFetch (key 9) is Week 6: the coordinator connection closes
                    // after the assignment has already been delivered to the listener.
                    if (assigned.getCount() == 0) {
                        break;
                    }
                }
            }
            assertTrue(assigned.await(1, TimeUnit.SECONDS), "consumer was never assigned partitions");
            Set<TopicPartition> partitions = assignment.get();
            assertEquals(Set.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1)), partitions);
            assertFalse(consumer.groupMetadata().memberId().isEmpty(), "consumer got no member id");
            assertTrue(consumer.groupMetadata().generationId() >= 1, "consumer got no generation");
        } finally {
            consumer.close(Duration.ofMillis(300));
        }
    }
}
