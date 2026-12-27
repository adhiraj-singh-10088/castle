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
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Checkpoint 4's end-to-end test: the official KafkaProducer writes 100,000 records
 * into castle and the official KafkaConsumer reads all of them back, in order.
 *
 * <p>No new protocol is exercised here — every request on the wire is already covered
 * by the ProducerIT, ConsumerIT and handler tests. What this test adds is scale: a
 * hundred thousand records make the producer split into many batches and the consumer
 * page through several fetch responses, so the offset bookkeeping, batch boundaries
 * and fetch paging are proven together rather than one record at a time. One
 * partition is deliberate: total order across 100,000 offsets is the claim.
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class EndToEnd100kIT {

    private static final String TOPIC = "it-100k";
    private static final int COUNT = 100_000;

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
    @DisplayName("100,000 records end to end: the official producer writes them, the official consumer reads every offset in order")
    void hundredThousandRecordsProduceThenConsumeInOrder() throws Exception {
        AtomicInteger acknowledged = new AtomicInteger();
        AtomicReference<Throwable> firstFailure = new AtomicReference<>();
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            for (int i = 0; i < COUNT; i++) {
                producer.send(new ProducerRecord<>(TOPIC, "key-" + i, "value-" + i), (metadata, failure) -> {
                    if (failure != null) {
                        firstFailure.compareAndSet(null, failure);
                    } else {
                        acknowledged.incrementAndGet();
                    }
                });
            }
            producer.flush();
        }
        assertNull(firstFailure.get(), "a producer send failed: " + firstFailure.get());
        assertEquals(COUNT, acknowledged.get(), "every send callback acknowledged");
        assertEquals(COUNT, castle.state().logs().getOrCreate(TOPIC, 0).nextOffset(),
                "log end offset after 100,000 acknowledged records");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps())) {
            TopicPartition tp = new TopicPartition(TOPIC, 0);
            consumer.assign(List.of(tp));
            consumer.seek(tp, 0);

            int expected = 0;
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
            while (expected < COUNT && System.nanoTime() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                for (ConsumerRecord<String, String> record : batch) {
                    assertEquals(expected, record.offset(), "offset at position " + expected);
                    assertEquals("key-" + expected, record.key(), "key at offset " + expected);
                    assertEquals("value-" + expected, record.value(), "value at offset " + expected);
                    expected++;
                }
            }
            assertEquals(COUNT, expected, "every one of the 100,000 records arrived");
            assertTrue(consumer.poll(Duration.ofMillis(200)).isEmpty(),
                    "the log ends at offset 100,000 — no record after the last expected one");
        }
    }

    // ---- helpers ---------------------------------------------------------------------

    private Properties producerProps() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, castle.bootstrap());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "60000");
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, "30000");
        return props;
    }

    private Properties consumerProps() {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, castle.bootstrap());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
        return props;
    }
}
