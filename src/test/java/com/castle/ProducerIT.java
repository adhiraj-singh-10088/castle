package com.castle;

import com.castle.harness.InProcessCastle;
import com.castle.record.DefaultRecord;
import com.castle.record.RecordBatch;
import com.castle.storage.PartitionLog;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.function.IntFunction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The official KafkaProducer against castle: the unmodified client library
 * negotiates ApiVersions, sends its InitProducerId (idempotence is on by default
 * since Kafka 3.0), and produces through Produce v8 — acks=1, acks=all (the delayed
 * durability path) and acks=0 (no response on the wire).
 *
 * <p>Every test then reads the partition log back through castle's own storage
 * layer and decodes the records, so "the producer said offset N" and "the bytes on
 * disk say offset N with this key and value" are both checked.
 *
 * <p>The broker comes from {@link InProcessCastle} with a throwaway log directory.
 * Run with: {@code mvn verify}.
 */
class ProducerIT {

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
        admin.createTopics(List.of(new NewTopic("it-produce", 1, (short) 1))).all().get();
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
    @DisplayName("the default (idempotent) producer writes 1,000 records; the log holds offsets 0..999 in order")
    void idempotentProducerWritesOneThousandRecords() throws Exception {
        int count = 1000;
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            List<Future<RecordMetadata>> sends = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                sends.add(producer.send(new ProducerRecord<>("it-produce", "key-" + i, "value-" + i)));
            }
            for (int i = 0; i < count; i++) {
                RecordMetadata metadata = sends.get(i).get(30, TimeUnit.SECONDS);
                assertEquals(0, metadata.partition());
                assertEquals(i, metadata.offset(), "record " + i + " offset");
            }
        }
        // The producer is closed; exactly one producer id was issued, so the
        // InitProducerId exchange happened: idempotence really was on.
        assertEquals(1L, castle.state().nextProducerId(), "InitProducerId issued one id — idempotence was on");
        verifyStored("it-produce", count, i -> "value-" + i, i -> "key-" + i);
    }

    @Test
    @DisplayName("an acks=all producer gets answers through the delayed durability path")
    void acksAllProducerCompletes() throws Exception {
        int count = 200;
        Properties props = producerProps();
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            List<Future<RecordMetadata>> sends = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                sends.add(producer.send(new ProducerRecord<>("it-produce", "key-" + i, "value-" + i)));
            }
            for (int i = 0; i < count; i++) {
                assertEquals(i, sends.get(i).get(30, TimeUnit.SECONDS).offset());
            }
        }
        verifyStored("it-produce", count, i -> "value-" + i, i -> "key-" + i);
    }

    @Test
    @DisplayName("an acks=0 producer gets no responses and castle still stores every record")
    void acksZeroProducerSendsWithoutResponses() throws Exception {
        int count = 100;
        Properties props = producerProps();
        props.put(ProducerConfig.ACKS_CONFIG, "0");
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < count; i++) {
                producer.send(new ProducerRecord<>("it-produce", "key-" + i, "value-" + i));
            }
            producer.flush();
        }
        // acks=0 has no acknowledgement to wait for — poll the broker's log until it caught up.
        PartitionLog log = castle.state().logs().getOrCreate("it-produce", 0);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (log.nextOffset() < count && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        verifyStored("it-produce", count, i -> "value-" + i, i -> "key-" + i);
    }

    @Test
    @DisplayName("the producer auto-creates an unknown topic through Metadata, then produces to it")
    void producerAutoCreatesTopicThroughMetadata() throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps())) {
            RecordMetadata metadata = producer.send(new ProducerRecord<>("auto-topic", "only-value"))
                    .get(30, TimeUnit.SECONDS);
            assertEquals(0, metadata.partition());
            assertEquals(0, metadata.offset());
        }
        verifyStored("auto-topic", 1, i -> "only-value", i -> null);
    }

    // ---- helpers ---------------------------------------------------------------------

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

    /**
     * Reads the partition log back through castle's storage layer and asserts every
     * offset 0..count-1 decodes to the record the producer said it wrote.
     */
    private void verifyStored(String topic, int count, IntFunction<String> valueOf, IntFunction<String> keyOf)
            throws Exception {
        PartitionLog log = castle.state().logs().getOrCreate(topic, 0);
        assertEquals(count, log.nextOffset(), "log end offset for " + topic);
        for (long offset = 0; offset < count; offset++) {
            RecordBatch batch = log.read(offset);
            assertTrue(batch.verifyCrc(), "batch at offset " + offset + " must still verify");
            final long wanted = offset;
            DefaultRecord record = batch.records().stream()
                    .filter(r -> r.offset() == wanted)
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("no record at offset " + wanted));
            assertEquals(valueOf.apply((int) offset), record.valueAsString(), "value at offset " + offset);
            String expectedKey = keyOf.apply((int) offset);
            if (expectedKey == null) {
                assertNull(record.keyAsString(), "key at offset " + offset);
            } else {
                assertEquals(expectedKey, record.keyAsString(), "key at offset " + offset);
            }
        }
    }
}
