package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.ConsumerGroupState;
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
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * W5 Sat 9 Jan done-when through the official client — "member survives one timeout;
 * expiry detected; describe shows members, generation, assignment" (Checkpoint 5
 * shape):
 *
 * <ul>
 *   <li>one official KafkaConsumer subscribes to a 2-partition topic, gets both
 *       partitions, and polls across TWO session timeouts (heartbeat.interval 1000 ms,
 *       session.timeout 6000 ms, 12 s of polling): member id, generation and assignment
 *       stay identical and no rebalance callback fires — the Heartbeat v3 traffic keeps
 *       it alive;</li>
 *   <li>AdminClient.describeConsumerGroups (DescribeGroups key 15) reports STABLE, one
 *       member, its client id/host, the range assignor and both partitions;</li>
 *   <li>closing the consumer sends LeaveGroup v3; the group becomes Empty with zero
 *       members.</li>
 * </ul>
 *
 * <p>OffsetFetch (key 9) is Week 6, so polls may throw a retriable disconnect after
 * SyncGroup; the loop retries.
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class ConsumerHeartbeatIT {

    private static final String TOPIC = "it-heartbeat-topic";
    private static final String GROUP = "it-heartbeat-group";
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

    private ConsumerGroupDescription describe() throws Exception {
        return admin.describeConsumerGroups(List.of(GROUP)).all().get(15, TimeUnit.SECONDS).get(GROUP);
    }

    @Test
    @DisplayName("consumer survives two session timeouts, describe shows it STABLE with its assignment, close empties the group")
    void survivesTimeoutsDescribesThenLeaves() throws Exception {
        Set<TopicPartition> bothPartitions = Set.of(new TopicPartition(TOPIC, 0),
                new TopicPartition(TOPIC, 1));
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, castle.bootstrap());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP);
        props.put(ConsumerConfig.CLIENT_ID_CONFIG, "it-heartbeat-consumer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "300000");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");

        CountDownLatch assigned = new CountDownLatch(1);
        AtomicReference<Set<TopicPartition>> assignment = new AtomicReference<>();
        AtomicInteger assignedEvents = new AtomicInteger();
        AtomicInteger revokedEvents = new AtomicInteger();
        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        try {
            consumer.subscribe(List.of(TOPIC), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    revokedEvents.incrementAndGet();
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    assignment.set(new HashSet<>(partitions));
                    assignedEvents.incrementAndGet();
                    assigned.countDown();
                }
            });
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
            while (assigned.getCount() > 0 && System.nanoTime() < deadline) {
                try {
                    consumer.poll(Duration.ofMillis(200));
                } catch (RuntimeException offsetFetchDisconnect) {
                    Thread.sleep(50);
                }
            }
            assertTrue(assigned.getCount() == 0, "consumer was never assigned");
            assertEquals(bothPartitions, assignment.get(), "the single consumer owns both partitions");
            String memberId = consumer.groupMetadata().memberId();
            int generation = consumer.groupMetadata().generationId();
            assertTrue(generation >= 1, "generation " + generation);
            assertEquals(1, assignedEvents.get());
            assertEquals(0, revokedEvents.get());

            // 12 seconds of polling = two full 6000 ms session timeouts. Heartbeat v3
            // traffic every second must keep the member alive: no eviction, no rejoin.
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(12);
            while (System.nanoTime() < until) {
                try {
                    consumer.poll(Duration.ofMillis(200));
                } catch (RuntimeException offsetFetchDisconnect) {
                    Thread.sleep(200);
                }
            }
            assertEquals(memberId, consumer.groupMetadata().memberId(), "member id changed after 2 timeouts");
            assertEquals(generation, consumer.groupMetadata().generationId(), "generation changed after 2 timeouts");
            assertEquals(1, assignedEvents.get(), "a rebalance fired: the member did not survive its timeouts");
            assertEquals(0, revokedEvents.get(), "partitions were revoked during the idle polling window");

            // DescribeGroups through the official AdminClient — the CLI describe path.
            ConsumerGroupDescription described = describe();
            assertEquals(ConsumerGroupState.STABLE, described.state());
            assertEquals("range", described.partitionAssignor());
            assertEquals(1, described.members().size());
            var member = described.members().iterator().next();
            assertEquals(memberId, member.consumerId());
            assertEquals("it-heartbeat-consumer", member.clientId());
            assertEquals("/127.0.0.1", member.host());
            assertEquals(bothPartitions, member.assignment().topicPartitions(),
                    "describe shows the member's assignment");
            assertTrue(member.groupInstanceId().isEmpty(), "dynamic member has no group_instance_id");

            // Graceful close → LeaveGroup v3 → Empty with no members.
            consumer.close(Duration.ofSeconds(5));
            long emptyDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            ConsumerGroupDescription after = describe();
            while (after.members().size() > 0 && System.nanoTime() < emptyDeadline) {
                Thread.sleep(100);
                after = describe();
            }
            assertEquals(0, after.members().size(), "the group still lists a member after LeaveGroup");
            assertEquals(ConsumerGroupState.EMPTY, after.state(), "state after the last member left: " + after.state());
        } finally {
            try {
                consumer.close(Duration.ZERO);
            } catch (RuntimeException ignored) {
                // already closed
            }
        }
    }
}
