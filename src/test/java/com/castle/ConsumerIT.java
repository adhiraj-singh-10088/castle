package com.castle;

import com.castle.harness.InProcessCastle;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The official KafkaConsumer against castle — the fetch row's oracle. The consumer
 * uses assign() (no consumer group: the coordinator is Week 5), so the requests on
 * the wire are ApiVersions, Metadata, ListOffsets (seek paths) and Fetch v11
 * (sessionless, session_id 0). Records come back through the zero-copy path.
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class ConsumerIT {

    private static final String TOPIC = "it-consume";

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
        admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1))).all().get();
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
    @DisplayName("assign + seek(0): the official consumer reads 200 records in order through Fetch v11")
    void consumerReadsEveryRecordFromZero() throws Exception {
        produce(200, "");
        try (KafkaConsumer<String, String> consumer = consumer(props())) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seek(tp, 0);
            List<ConsumerRecord<String, String>> records = read(consumer, 200);
            assertOrdered(records, 200, "");
        }
    }

    @Test
    @DisplayName("seekToBeginning uses ListOffsets earliest: everything from offset 0 arrives")
    void seekToBeginningUsesListOffsetsEarliest() throws Exception {
        produce(100, "");
        try (KafkaConsumer<String, String> consumer = consumer(props())) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seekToBeginning(List.of(tp));
            assertOrdered(read(consumer, 100), 100, "");
        }
    }

    @Test
    @DisplayName("seekToEnd uses ListOffsets latest: existing records are skipped, later ones arrive")
    void seekToEndUsesListOffsetsLatest() throws Exception {
        produce(100, "old-");
        try (KafkaConsumer<String, String> consumer = consumer(props())) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seekToEnd(List.of(tp));
            ConsumerRecords<String, String> before = consumer.poll(Duration.ofMillis(300));
            assertTrue(before.isEmpty(), "starting at latest must skip the 100 existing records");

            produce(5, "new-");
            List<ConsumerRecord<String, String>> after = read(consumer, 5);
            for (int i = 0; i < 5; i++) {
                ConsumerRecord<String, String> record = after.get(i);
                assertEquals(100L + i, record.offset(), "offset of new record " + i);
                assertEquals("key-" + i, record.key(), "key of new record " + i);
                assertEquals("new-" + i, record.value(), "value of new record " + i);
            }
        }
    }

    @Test
    @DisplayName("a tiny max.partition.fetch.bytes pages through 100 records without losing order")
    void smallPartitionFetchPagesThroughAllRecords() throws Exception {
        produce(100, "");
        Properties props = props();
        props.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, "120");
        try (KafkaConsumer<String, String> consumer = consumer(props)) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seek(tp, 0);
            assertOrdered(read(consumer, 100), 100, "");
        }
    }

    // ---- helpers ---------------------------------------------------------------------

    private void produce(int count, String valuePrefix) throws Exception {
        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(producerProps())) {
            List<Future<?>> futures = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                futures.add(producer.send(new ProducerRecord<>(TOPIC, "key-" + i, valuePrefix + i)));
            }
            for (Future<?> future : futures) {
                future.get(30, TimeUnit.SECONDS);
            }
        }
    }

    private Properties producerProps() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, castle.bootstrap());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "15000");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "10000");
        return props;
    }

    private Properties props() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, castle.bootstrap());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        return props;
    }

    private static KafkaConsumer<String, String> consumer(Properties props) {
        return new KafkaConsumer<>(props);
    }

    private static List<ConsumerRecord<String, String>> read(KafkaConsumer<String, String> consumer, int expected) {
        List<ConsumerRecord<String, String>> all = new ArrayList<>(expected);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (all.size() < expected && System.nanoTime() < deadline) {
            ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(250));
            for (ConsumerRecord<String, String> record : batch) {
                all.add(record);
            }
        }
        assertEquals(expected, all.size(), "expected " + expected + " records from castle");
        return all;
    }

    private static void assertOrdered(List<ConsumerRecord<String, String>> records, int count, String prefix) {
        for (int i = 0; i < count; i++) {
            ConsumerRecord<String, String> record = records.get(i);
            assertEquals(i, record.offset(), "offset of record " + i);
            assertEquals("key-" + i, record.key(), "key of record " + i);
            assertEquals(prefix + i, record.value(), "value of record " + i);
        }
    }
}
