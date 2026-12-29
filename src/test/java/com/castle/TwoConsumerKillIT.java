package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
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
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * W5 Sun 10 Jan — two official KafkaConsumers, four partitions, kill one: the
 * reassignment observed and no partition ever double-assigned.
 *
 * <p>Two scenarios:
 * <ul>
 *   <li><b>graceful close</b>: consumer B closes — LeaveGroup v3 — and the survivor A
 *       rejoins one generation later with all four partitions;</li>
 *   <li><b>kill -9</b>: consumer B runs in a child JVM ({@link
 *       com.castle.harness.KillableConsumer}) and is SIGKILLed — no LeaveGroup. B's
 *       session expires after 6000 ms; A's next Heartbeat gets
 *       REBALANCE_IN_PROGRESS (27), A rejoins, and the surviving consumer takes all
 *       four partitions.</li>
 * </ul>
 * Both assert the stable split first: two consumers, two partitions each, disjoint,
 * union = all four — and that the reassigned set is only handed over after the other
 * consumer has left/died. DescribeGroups is verified through the official AdminClient
 * (which is the {@code kafka-consumer-groups.sh --describe} read path).
 *
 * <p>OffsetFetch (key 9) arrives in Week 6, so every poll may throw a retriable
 * disconnect after SyncGroup; the poll loops retry, and the heartbeat thread keeps the
 * membership alive.
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class TwoConsumerKillIT {

    private static final String TOPIC = "it-two-consumers";
    private static final int PARTITIONS = 4;
    private static final String GROUP = "it-two-consumers-group";

    private InProcessCastle castle;
    private AdminClient admin;

    @TempDir
    Path tmp;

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

    private static Set<TopicPartition> allPartitions() {
        Set<TopicPartition> all = new HashSet<>();
        for (int i = 0; i < PARTITIONS; i++) {
            all.add(new TopicPartition(TOPIC, i));
        }
        return all;
    }

    private static Set<TopicPartition> parseAssignment(String text) {
        Set<TopicPartition> set = new HashSet<>();
        if (text == null || text.isBlank()) {
            return set;
        }
        for (String token : text.split(",")) {
            String[] parts = token.split(":");
            set.add(new TopicPartition(parts[0], Integer.parseInt(parts[1])));
        }
        return set;
    }

    private static boolean isStableSplit(Set<TopicPartition> a, Set<TopicPartition> b) {
        return a.size() == 2 && b.size() == 2
                && java.util.Collections.disjoint(a, b)
                && union(a, b).equals(allPartitions());
    }

    private static Set<TopicPartition> union(Set<TopicPartition> a, Set<TopicPartition> b) {
        Set<TopicPartition> u = new HashSet<>(a);
        u.addAll(b);
        return u;
    }

    private static void waitUntil(BooleanSupplier condition, long timeoutMs, String failureMessage)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(50);
        }
        assertTrue(condition.getAsBoolean(), failureMessage);
    }

    private ConsumerGroupDescription describe(String group) throws Exception {
        return admin.describeConsumerGroups(List.of(group)).all().get(15, TimeUnit.SECONDS).get(group);
    }

    private static void assertDescribeHasSplit(String group, ConsumerGroupDescription desc,
            Set<TopicPartition> expectedA, Set<TopicPartition> expectedB, String step) {
        assertEquals(ConsumerGroupState.STABLE, desc.state(), step + ": state");
        assertEquals(2, desc.members().size(), step + ": two members");
        Set<TopicPartition> union = new HashSet<>();
        for (MemberDescription member : desc.members()) {
            Set<TopicPartition> assigned = member.assignment().topicPartitions();
            union.addAll(assigned);
            assertTrue(assigned.equals(expectedA) || assigned.equals(expectedB),
                    step + ": unknown member assignment " + assigned);
        }
        assertEquals(allPartitions(), union, step + ": members together cover all four partitions");
    }

    @Test
    @DisplayName("leave one of two consumers: survivor rejoins a generation later with all four partitions")
    void gracefulLeaveReassignsAllPartitions() throws Exception {
        PollingConsumer a = new PollingConsumer(castle.bootstrap(), GROUP, TOPIC, "consumer-a");
        try {
            assertTrue(a.assigned.await(20, TimeUnit.SECONDS), "A was never assigned");
            assertEquals(allPartitions(), a.latest(), "a lone consumer owns all four partitions");

            PollingConsumer b = new PollingConsumer(castle.bootstrap(), GROUP, TOPIC, "consumer-b");
            try {
                waitUntil(() -> isStableSplit(a.latest(), b.latest()), 20_000,
                        "never reached a 2/2 split: a=" + a.latest() + " b=" + b.latest() + "\n"
                                + a.transcript() + "\n" + b.transcript());
                Set<TopicPartition> splitA = a.latest();
                Set<TopicPartition> splitB = b.latest();
                assertTrue(java.util.Collections.disjoint(splitA, splitB), "initial split disjoint");
                int generationBefore = a.generation();
                assertDescribeHasSplit(GROUP, describe(GROUP), splitA, splitB, "after the split");

                // B closes gracefully → LeaveGroup v3 → the group rebalances; A polls on.
                b.stop();
                assertEquals(splitB, b.latest(), "B never gets a new assignment while leaving");

                waitUntil(() -> a.latest().equals(allPartitions()), 20_000,
                        "A never took all four partitions after B left; A latest=" + a.latest()
                                + "\n" + a.transcript());
                assertTrue(a.generation() > generationBefore,
                        "the reassignment is a new generation: " + a.generation() + " vs " + generationBefore);
                // Only now — after B has closed and left the group — does A hold B's old partitions.
                ConsumerGroupDescription after = describe(GROUP);
                assertEquals(ConsumerGroupState.STABLE, after.state());
                assertEquals(1, after.members().size());
                assertEquals(allPartitions(),
                        after.members().iterator().next().assignment().topicPartitions(),
                        "the survivor's DescribeGroups assignment is all four partitions");
            } finally {
                b.stop();
            }
        } finally {
            a.stop();
        }
    }

    @Test
    @DisplayName("kill -9 one of two consumers: session expiry reassigns its partitions to the survivor")
    void killedConsumerExpiresAndSurvivorTakesAllPartitions() throws Exception {
        PollingConsumer a = new PollingConsumer(castle.bootstrap(), GROUP, TOPIC, "consumer-a");
        Process child = null;
        Path childOutput = tmp.resolve("child.out");
        Path assignmentFile = tmp.resolve("child-assignment.txt");
        try {
            assertTrue(a.assigned.await(20, TimeUnit.SECONDS), "A was never assigned");
            assertEquals(allPartitions(), a.latest(), "a lone consumer owns all four partitions");

            child = new ProcessBuilder(resolveJava(),
                    "-cp", System.getProperty("java.class.path"),
                    "com.castle.harness.KillableConsumer",
                    castle.bootstrap(), GROUP, TOPIC, assignmentFile.toString())
                    .redirectErrorStream(true)
                    .redirectOutput(ProcessBuilder.Redirect.to(childOutput.toFile()))
                    .start();
            final Process childProcess = child;

            waitUntil(() -> {
                if (!Files.exists(assignmentFile)) {
                    return false;
                }
                try {
                    return isStableSplit(a.latest(), parseAssignment(Files.readString(assignmentFile)));
                } catch (IOException notWrittenYet) {
                    return false;
                }
            }, 20_000, "never reached a 2/2 split with the child consumer; A latest=" + a.latest()
                    + " child assignment=" + readQuietly(assignmentFile)
                    + "\nchild output:\n" + readQuietly(childOutput)
                    + "\n" + a.transcript());

            Set<TopicPartition> splitA = a.latest();
            Set<TopicPartition> splitB = parseAssignment(Files.readString(assignmentFile));
            assertTrue(java.util.Collections.disjoint(splitA, splitB), "initial split disjoint");
            int generationBefore = a.generation();
            assertDescribeHasSplit(GROUP, describe(GROUP), splitA, splitB, "before the kill");

            // SIGKILL: the child sends no LeaveGroup. Its session expires after 6000 ms.
            childProcess.destroyForcibly();
            assertTrue(childProcess.waitFor(10, TimeUnit.SECONDS), "child did not die");
            assertNotEquals(0, childProcess.exitValue(), "a SIGKILLed process must not exit cleanly");

            waitUntil(() -> a.latest().equals(allPartitions()), 25_000,
                    "A never took all four partitions after the kill; A latest=" + a.latest()
                            + "\n" + a.transcript());
            assertTrue(a.generation() > generationBefore, "reassignment bumps the generation");
            ConsumerGroupDescription after = describe(GROUP);
            assertEquals(ConsumerGroupState.STABLE, after.state());
            assertEquals(1, after.members().size(), "only the survivor remains");
            assertEquals(allPartitions(),
                    after.members().iterator().next().assignment().topicPartitions());
        } finally {
            if (child != null && child.isAlive()) {
                child.destroyForcibly();
                child.waitFor(5, TimeUnit.SECONDS);
            }
            a.stop();
        }
    }

    private static String resolveJava() {
        Path java = Path.of(System.getProperty("java.home")).resolve("bin").resolve("java");
        assertTrue(Files.exists(java), "no java launcher at " + java);
        return java.toString();
    }

    private static String readQuietly(Path path) {
        try {
            return Files.exists(path) ? Files.readString(path) : "<missing>";
        } catch (IOException e) {
            return "<unreadable>";
        }
    }

    /** An official KafkaConsumer polled on a virtual thread, tolerating OffsetFetch's Week-6 disconnect. */
    private static final class PollingConsumer {

        private final KafkaConsumer<String, String> consumer;
        private final AtomicReference<Set<TopicPartition>> latest = new AtomicReference<>(Set.of());
        private final AtomicInteger generation = new AtomicInteger(-1);
        private final CountDownLatch assigned = new CountDownLatch(1);
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final String name;
        private final List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final Thread thread;

        PollingConsumer(String bootstrap, String group, String topic, String name) {
            this.name = name;
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            props.put(ConsumerConfig.CLIENT_ID_CONFIG, name);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
            props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000");
            props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "300000");
            props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
            props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");

            KafkaConsumer<String, String> kc = new KafkaConsumer<>(props);
            this.consumer = kc;
            kc.subscribe(List.of(topic), new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    events.add("revoked " + sorted(partitions));
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    Set<TopicPartition> set = new HashSet<>(partitions);
                    latest.set(set);
                    generation.set(kc.groupMetadata().generationId());
                    events.add("assigned " + sorted(partitions) + " gen=" + kc.groupMetadata().generationId());
                    assigned.countDown();
                }
            });
            this.thread = Thread.ofVirtual().name(name).start(this::loop);
        }

        private static String sorted(Collection<TopicPartition> partitions) {
            return partitions.stream()
                    .sorted(Comparator.comparingInt(TopicPartition::partition))
                    .map(tp -> tp.partition())
                    .collect(Collectors.toList()).toString();
        }

        private void loop() {
            while (running.get()) {
                try {
                    consumer.poll(Duration.ofMillis(200));
                } catch (RuntimeException ignored) {
                    // OffsetFetch (key 9) is Week 6: the connection closes after SyncGroup.
                    try {
                        Thread.sleep(50);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        break;
                    }
                }
            }
            try {
                consumer.close(Duration.ofSeconds(3));
            } catch (RuntimeException ignored) {
                // closing after disconnect churn may throw; the LeaveGroup already went out
            }
            events.add("closed");
        }

        Set<TopicPartition> latest() {
            return latest.get();
        }

        int generation() {
            return generation.get();
        }

        String transcript() {
            return name + " events: " + events;
        }

        void stop() {
            running.set(false);
            try {
                thread.join(15_000);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
