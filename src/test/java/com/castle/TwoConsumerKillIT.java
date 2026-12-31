package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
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
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * W5 Sun 10 Jan — two official KafkaConsumers, four partitions, kill one: the
 * reassignment observed and no partition ever double-assigned. Hardened in W6 Sat 16 Jan:
 * the kill-to-reassignment time is asserted to finish in under 3× the session timeout,
 * and a third scenario proves the survivor resumes the dead member's partitions from its
 * committed offsets (Checkpoint 6: share partitions, survive a kill, resume committed).
 *
 * <p>Three scenarios:
 * <ul>
 *   <li><b>graceful close</b>: consumer B closes — LeaveGroup v3 — and the survivor A
 *       rejoins one generation later with all four partitions;</li>
 *   <li><b>kill -9</b>: consumer B runs in a child JVM ({@link
 *       com.castle.harness.KillableConsumer}) and is SIGKILLed — no LeaveGroup. B's
 *       session expires after 6000 ms; A's next Heartbeat gets
 *       REBALANCE_IN_PROGRESS (27), A rejoins, and the surviving consumer takes all
 *       four partitions — measured against the 3× session-timeout budget;</li>
 *   <li><b>kill -9 with committed offsets</b>: both members consume and commit
 *       (0–9 then 10–19 on every partition); B is killed; A takes over B's partitions
 *       at B's committed offset 20 and never replays the records B had committed.</li>
 * </ul>
 * Both kill scenarios assert the stable split first: two consumers, two partitions each,
 * disjoint, union = all four — and that the reassigned set is only handed over after the
 * other consumer has left/died. DescribeGroups is verified through the official
 * AdminClient (which is the {@code kafka-consumer-groups.sh --describe} read path).
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class TwoConsumerKillIT {

    private static final String TOPIC = "it-two-consumers";
    private static final int PARTITIONS = 4;
    private static final String GROUP = "it-two-consumers-group";
    /** The consumers' session.timeout.ms in both processes (PollingConsumer and KillableConsumer). */
    private static final int SESSION_TIMEOUT_MS = 6000;
    /** The Done-when of the W6 Sat 16 Jan harden row: rebalance under 3× session timeout. */
    private static final long REBALANCE_BUDGET_MS = 3L * SESSION_TIMEOUT_MS;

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

            child = startChild(assignmentFile, childOutput);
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

            // SIGKILL: the child sends no LeaveGroup. Its session expires after SESSION_TIMEOUT_MS.
            long killedAt = System.nanoTime();
            childProcess.destroyForcibly();
            assertTrue(childProcess.waitFor(10, TimeUnit.SECONDS), "child did not die");
            assertNotEquals(0, childProcess.exitValue(), "a SIGKILLed process must not exit cleanly");

            waitUntil(() -> a.latest().equals(allPartitions()), 25_000,
                    "A never took all four partitions after the kill; A latest=" + a.latest()
                            + "\n" + a.transcript());
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - killedAt);
            System.out.println("kill-to-reassignment: " + elapsedMs + " ms (3x session timeout budget: "
                    + REBALANCE_BUDGET_MS + " ms)");
            assertRebalanceWithinBudget(elapsedMs, "kill -9 test");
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

    @Test
    @DisplayName("kill -9 one of two consumers: the survivor resumes the dead member's partitions from its committed offsets")
    void killedConsumerResumesFromCommittedOffsets() throws Exception {
        final int beforeKill = 10;
        final int afterKill = 5;
        final int resumedAt = beforeKill + 10;          // 20 — both members commit here before the kill
        final int finalOffset = resumedAt + afterKill;  // 25 — A commits here after resuming
        produceRange(0, beforeKill);

        PollingConsumer a = new PollingConsumer(castle.bootstrap(), GROUP, TOPIC, "consumer-a", true);
        Process child = null;
        Path childOutput = tmp.resolve("child-resume.out");
        Path assignmentFile = tmp.resolve("child-resume-assignment.txt");
        try {
            // A alone owns all four partitions, reads 0..9 on each and commits 10 on each.
            assertTrue(a.assigned.await(20, TimeUnit.SECONDS), "A was never assigned");
            assertEquals(allPartitions(), a.latest(), "a lone consumer owns all four partitions");
            waitUntil(() -> allPartitionsCommittedAt(beforeKill), 20_000,
                    "A never committed offset 10 on all four partitions: " + committedOffsetsQuietly());

            child = startChild(assignmentFile, childOutput);
            final Process childProcess = child;
            waitUntil(() -> isStableSplit(a.latest(), readAssignment(assignmentFile)), 20_000,
                    "never reached a 2/2 split with the child consumer; A latest=" + a.latest()
                            + " child assignment=" + readQuietly(assignmentFile)
                            + "\nchild output:\n" + readQuietly(childOutput)
                            + "\n" + a.transcript());
            Set<TopicPartition> splitA = a.latest();
            Set<TopicPartition> splitB = readAssignment(assignmentFile);
            assertTrue(java.util.Collections.disjoint(splitA, splitB), "initial split disjoint");
            assertDescribeHasSplit(GROUP, describe(GROUP), splitA, splitB, "after the split");

            // Each member reads 10..19 on its two partitions and commits 20 on them.
            produceRange(beforeKill, resumedAt);
            waitUntil(() -> allPartitionsCommittedAt(resumedAt), 20_000,
                    "the group never committed offset 20 on all four partitions: "
                            + committedOffsetsQuietly());

            // B dies mid-stream; its committed offsets (20) are durable in the offsets log.
            long killedAt = System.nanoTime();
            childProcess.destroyForcibly();
            assertTrue(childProcess.waitFor(10, TimeUnit.SECONDS), "child did not die");
            waitUntil(() -> a.latest().equals(allPartitions()), 25_000,
                    "A never took over the dead member's partitions; A latest=" + a.latest()
                            + "\n" + a.transcript() + "\nchild output:\n" + readQuietly(childOutput));
            long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - killedAt);
            System.out.println("kill-to-reassignment (resume scenario): " + elapsedMs
                    + " ms (3x session timeout budget: " + REBALANCE_BUDGET_MS + " ms)");
            assertRebalanceWithinBudget(elapsedMs, "kill/resume test");

            // Fresh records past the committed offset: A must read 20..24 on every
            // partition — and on B's old partitions must never replay 0..19.
            produceRange(resumedAt, finalOffset);
            waitUntil(() -> a.receivedOnAllPartitions(resumedAt, finalOffset), 20_000,
                    "A never read the post-takeover records on all partitions: " + a.offsetsSummary());
            for (TopicPartition dead : splitB) {
                Set<Long> got = a.offsets(dead.partition());
                for (long offset = resumedAt; offset < finalOffset; offset++) {
                    assertTrue(got.contains(offset),
                            "missing resumed offset " + offset + " on " + dead + ": " + got);
                }
                // A consumed 0..9 on every partition before the split, so those are expected
                // in its history; the dead member's committed range 10..19 must never come
                // back. Without the committed-offset resume, A would replay 0..19 again.
                for (long offset = beforeKill; offset < resumedAt; offset++) {
                    assertFalse(got.contains(offset),
                            "A replayed offset " + offset + " that the dead member had already committed on "
                                    + dead + ": " + got);
                }
            }
            waitUntil(() -> allPartitionsCommittedAt(finalOffset), 20_000,
                    "A never committed past the resumed offsets: " + committedOffsetsQuietly());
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

    private Process startChild(Path assignmentFile, Path output) throws IOException {
        return new ProcessBuilder(resolveJava(),
                "-cp", System.getProperty("java.class.path"),
                "com.castle.harness.KillableConsumer",
                castle.bootstrap(), GROUP, TOPIC, assignmentFile.toString())
                .redirectErrorStream(true)
                .redirectOutput(ProcessBuilder.Redirect.to(output.toFile()))
                .start();
    }

    private static Set<TopicPartition> readAssignment(Path file) {
        if (!Files.exists(file)) {
            return Set.of();
        }
        try {
            return parseAssignment(Files.readString(file));
        } catch (IOException | RuntimeException notYet) {
            return Set.of();
        }
    }

    /** Produces {@code p<partition>-v<offset>} for offsets {@code from..to-1} on every partition. */
    private void produceRange(int from, int to) {
        Properties props = new Properties();
        props.put("bootstrap.servers", castle.bootstrap());
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int partition = 0; partition < PARTITIONS; partition++) {
                for (int offset = from; offset < to; offset++) {
                    producer.send(new ProducerRecord<>(TOPIC, partition,
                            "p" + partition + "-k" + offset, "p" + partition + "-v" + offset));
                }
            }
            producer.flush();
        }
    }

    /** The group's committed offsets through the official AdminClient (OffsetFetch). */
    private Map<TopicPartition, Long> committedOffsets() throws Exception {
        Map<TopicPartition, OffsetAndMetadata> committed = admin
                .listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                .get(10, TimeUnit.SECONDS);
        Map<TopicPartition, Long> offsets = new HashMap<>();
        for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
            offsets.put(entry.getKey(), entry.getValue().offset());
        }
        return offsets;
    }

    private boolean allPartitionsCommittedAt(long expectedOffset) {
        try {
            Map<TopicPartition, Long> committed = committedOffsets();
            for (TopicPartition tp : allPartitions()) {
                Long offset = committed.get(tp);
                if (offset == null || offset.longValue() != expectedOffset) {
                    return false;
                }
            }
            return true;
        } catch (Exception notYet) {
            return false;
        }
    }

    private String committedOffsetsQuietly() {
        try {
            return committedOffsets().toString();
        } catch (Exception unavailable) {
            return "<unavailable: " + unavailable + ">";
        }
    }

    /** The harden row's Done-when: a rebalance completes in under 3× the session timeout. */
    private static void assertRebalanceWithinBudget(long elapsedMs, String step) {
        assertTrue(elapsedMs < REBALANCE_BUDGET_MS,
                step + ": rebalance took " + elapsedMs + " ms — must finish under 3x session timeout ("
                        + REBALANCE_BUDGET_MS + " ms)");
    }

    /** An official KafkaConsumer polled on a virtual thread; optionally commits each non-empty poll. */
    private static final class PollingConsumer {

        private final KafkaConsumer<String, String> consumer;
        private final AtomicReference<Set<TopicPartition>> latest = new AtomicReference<>(Set.of());
        private final AtomicInteger generation = new AtomicInteger(-1);
        private final CountDownLatch assigned = new CountDownLatch(1);
        private final AtomicBoolean running = new AtomicBoolean(true);
        private final String name;
        private final List<String> events = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final Thread thread;
        private final boolean commitOffsets;
        private final Map<Integer, Set<Long>> received = new ConcurrentHashMap<>();

        PollingConsumer(String bootstrap, String group, String topic, String name) {
            this(bootstrap, group, topic, name, false);
        }

        PollingConsumer(String bootstrap, String group, String topic, String name, boolean commitOffsets) {
            this.name = name;
            this.commitOffsets = commitOffsets;
            Properties props = new Properties();
            props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
            props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
            props.put(ConsumerConfig.CLIENT_ID_CONFIG, name);
            props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
            props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
            props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
            props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, Integer.toString(SESSION_TIMEOUT_MS));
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
                    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                    for (ConsumerRecord<String, String> record : records) {
                        received.computeIfAbsent(record.partition(), partition ->
                                ConcurrentHashMap.<Long>newKeySet()).add(record.offset());
                    }
                    if (commitOffsets && !records.isEmpty()) {
                        consumer.commitSync();
                    }
                } catch (RuntimeException retriable) {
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
                // closing after a connection error may throw; the LeaveGroup has gone out when it can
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

        Set<Long> offsets(int partition) {
            return received.getOrDefault(partition, Set.of());
        }

        boolean receivedOnAllPartitions(long fromOffset, long toOffset) {
            for (int partition = 0; partition < PARTITIONS; partition++) {
                Set<Long> got = offsets(partition);
                for (long offset = fromOffset; offset < toOffset; offset++) {
                    if (!got.contains(offset)) {
                        return false;
                    }
                }
            }
            return true;
        }

        String offsetsSummary() {
            return "received offsets per partition: " + received;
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
