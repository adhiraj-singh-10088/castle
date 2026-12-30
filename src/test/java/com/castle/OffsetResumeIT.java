package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Week 6's done-when through the official clients: a consumer resumes where it stopped
 * across a broker restart.
 *
 * <p>First broker: produce 60 records, one KafkaConsumer in group {@code it-resume-group}
 * reads the first 25 (auto.offset.reset=earliest, auto-commit off), {@code commitSync}s
 * 25 — the OffsetCommit goes to the {@code __consumer_offsets}-style log and is fsynced
 * — and closes. The broker is then closed and a new one started over the same log
 * directory. AdminClient.listConsumerGroupOffsets (OffsetFetch v5) still answers 25
 * before anyone joins, and a fresh consumer in the same group reads offsets 25..59:
 * the committed offset survived the restart, so the consumer neither replays 0..24 nor
 * skips ahead.
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class OffsetResumeIT {

    private static final String TOPIC = "it-offset-resume";
    private static final String GROUP = "it-resume-group";
    private static final int PRODUCED = 60;
    private static final int FIRST_HALF = 25;

    @Test
    @DisplayName("committed offset survives a broker restart: the group resumes at 25, not 0")
    void consumerResumesFromCommittedOffsetAcrossBrokerRestart() throws Exception {
        Path logDir = Files.createTempDirectory("castle-resume-it-");
        try {
            try (InProcessCastle first = InProcessCastle.start(logDir)) {
                createTopic(first.bootstrap());
                produce(first.bootstrap(), PRODUCED);
                List<ConsumerRecord<String, String>> consumed = read(first.bootstrap(), FIRST_HALF);
                assertEquals(FIRST_HALF, consumed.size());
                assertEquals(0L, consumed.get(0).offset());
                assertEquals(FIRST_HALF - 1, consumed.get(consumed.size() - 1).offset());
                assertEquals(25, committedOffset(first.bootstrap()));
            }

            // New broker process state over the same log directory.
            try (InProcessCastle second = InProcessCastle.start(logDir)) {
                assertEquals(25, committedOffset(second.bootstrap()),
                        "OffsetFetch must answer from the replayed offsets log before any member joins");

                List<ConsumerRecord<String, String>> resumed = read(second.bootstrap(),
                        PRODUCED - FIRST_HALF);
                assertEquals(PRODUCED - FIRST_HALF, resumed.size());
                for (int i = 0; i < resumed.size(); i++) {
                    ConsumerRecord<String, String> record = resumed.get(i);
                    assertEquals(FIRST_HALF + i, record.offset(), "resumed offset " + i);
                    assertEquals("value-" + (FIRST_HALF + i), record.value(), "resumed value " + i);
                }
            }
        } finally {
            InProcessCastle.deleteRecursively(logDir);
        }
    }

    private static void createTopic(String bootstrap) throws Exception {
        try (AdminClient admin = AdminClient.create(adminProps(bootstrap))) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get();
        }
    }

    private static void produce(String bootstrap, int count) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>(TOPIC, 0, "key-" + i, "value-" + i));
            }
            producer.flush();
        }
    }

    private static KafkaConsumer<String, String> consumer(String bootstrap) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("group.id", GROUP);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");
        props.put("session.timeout.ms", "120000");
        props.put("heartbeat.interval.ms", "60000");
        props.put("max.poll.interval.ms", "300000");
        return new KafkaConsumer<>(props);
    }

    /** Subscribes and returns the first {@code expected} records the group receives. */
    private static List<ConsumerRecord<String, String>> read(String bootstrap, int expected) {
        List<ConsumerRecord<String, String>> records = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = consumer(bootstrap)) {
            consumer.subscribe(List.of(TOPIC));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (records.size() < expected && System.nanoTime() < deadline) {
                consumer.poll(Duration.ofMillis(200)).forEach(records::add);
            }
            assertTrue(records.size() >= expected, "expected " + expected + " records, got " + records.size());
            // One poll may deliver a whole batch; the caller asked for the first `expected` records.
            records = new ArrayList<>(records.subList(0, expected));
            if (expected == FIRST_HALF) {
                // Commit exactly the records that were polled: the next group member resumes here.
                TopicPartition tp = new TopicPartition(TOPIC, 0);
                consumer.commitSync(Map.of(tp, new OffsetAndMetadata(FIRST_HALF)));
                assertEquals(FIRST_HALF, consumer.committed(Set.of(tp)).get(tp).offset());
            } else {
                // The resumed consumer got exactly what was left; nothing beyond LEO exists.
                TopicPartition tp = new TopicPartition(TOPIC, 0);
                assertTrue(consumer.committed(Set.of(tp)).get(tp).offset() == FIRST_HALF,
                        "resumed group's committed offset should still be " + FIRST_HALF);
            }
            consumer.close(Duration.ofMillis(500));
        }
        return records;
    }

    /** The group's committed offset for partition 0 via AdminClient (OffsetFetch v5). */
    private static long committedOffset(String bootstrap) throws Exception {
        try (AdminClient admin = AdminClient.create(adminProps(bootstrap))) {
            Map<TopicPartition, OffsetAndMetadata> offsets =
                    admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata().get();
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            OffsetAndMetadata committed = offsets.get(tp);
            assertTrue(committed != null && committed.offset() >= 0,
                    "no committed offset in " + offsets);
            return committed.offset();
        }
    }

    private static Properties adminProps(String bootstrap) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");
        return props;
    }
}
