package com.castle;

import com.castle.broker.BrokerState;
import com.castle.config.ClusterConfig;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Week 7's multi-broker row through the official clients: three brokers start from one
 * config file, Metadata names every broker with each partition's leader and replicas,
 * a client bootstrapped to a follower discovers the leader, produces, and the follower's
 * log catches up byte for byte.
 *
 * <p>The cluster is the real {@link Cluster} process model (each broker its own state,
 * port, log directory and fetcher thread); the static config assigns
 * {@code repl-it-0} to [1,2] and {@code repl-it-1} to [1,2,3] with broker 1 leading
 * both, so brokers 2 and 3 are followers.
 *
 * <p>Run with: {@code mvn verify} (failsafe).
 */
class ReplicationIT {

    private static final String TOPIC = "repl-it";
    private static final int PER_PARTITION = 100;

    @TempDir
    Path tmp;

    private static int freePort() throws IOException {
        try (ServerSocket probe = new ServerSocket(0)) {
            return probe.getLocalPort();
        }
    }

    private static Properties adminProps(String bootstrap) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");
        return props;
    }

    private static Properties producerProps(String bootstrap) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        props.put("request.timeout.ms", "10000");
        props.put("delivery.timeout.ms", "20000");
        return props;
    }

    private static Properties consumerProps(String bootstrap) {
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("enable.auto.commit", "false");
        props.put("request.timeout.ms", "5000");
        props.put("default.api.timeout.ms", "10000");
        return props;
    }

    private static List<Integer> ids(List<Node> nodes) {
        List<Integer> ids = new ArrayList<>();
        for (Node node : nodes) {
            ids.add(node.id());
        }
        return ids;
    }

    private static long nextOffset(BrokerState state, int partition) throws IOException {
        return state.logs().getOrCreate(TOPIC, partition).nextOffset();
    }

    private static byte[] logBytes(BrokerState state, int partition) throws IOException {
        return Files.readAllBytes(state.logs().getOrCreate(TOPIC, partition).dir()
                .resolve("00000000000000000000.log"));
    }

    private static void waitUntil(BooleanSupplier condition, long timeoutMs, String what) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeoutMs);
        while (System.nanoTime() < deadline) {
            if (condition.getAsBoolean()) {
                return;
            }
            Thread.sleep(25);
        }
        assertTrue(condition.getAsBoolean(), what + " did not happen within " + timeoutMs + " ms");
    }

    @Test
    @DisplayName("three brokers from one config: Metadata names leader and replicas, a follower-bootstrapped producer succeeds, followers catch up byte for byte")
    void threeBrokerClusterReplicates() throws Exception {
        int p1 = freePort();
        int p2 = freePort();
        int p3 = freePort();
        String properties = """
                cluster.id=castle-repl-it
                log.dirs=%s
                controller=1
                broker.1=127.0.0.1:%d
                broker.2=127.0.0.1:%d
                broker.3=127.0.0.1:%d
                topic.repl-it.partitions=2
                topic.repl-it.replicas.0=1,2
                topic.repl-it.replicas.1=1,2,3
                """.formatted(tmp, p1, p2, p3);
        ClusterConfig config = ClusterConfig.parse(
                new ByteArrayInputStream(properties.getBytes(StandardCharsets.UTF_8)));

        try (Cluster cluster = Cluster.start(config)) {
            // A client that bootstraps only to broker 2 — a follower for both partitions.
            String followerBootstrap = "127.0.0.1:" + cluster.port(2);

            // 1. Metadata names all three brokers, broker 1 leading both partitions, and the replica lists.
            try (AdminClient admin = AdminClient.create(adminProps(followerBootstrap))) {
                TopicDescription description = admin.describeTopics(List.of(TOPIC))
                        .topicNameValues().get(TOPIC).get(10, TimeUnit.SECONDS);
                assertEquals(2, description.partitions().size());
                TopicPartitionInfo zero = description.partitions().stream()
                        .filter(partition -> partition.partition() == 0).findFirst().orElseThrow();
                assertEquals(1, zero.leader().id(), "broker 1 leads repl-it-0 — answered by follower broker 2");
                assertEquals(List.of(1, 2), ids(zero.replicas()));
                assertEquals(List.of(1, 2), ids(zero.isr()));
                TopicPartitionInfo one = description.partitions().stream()
                        .filter(partition -> partition.partition() == 1).findFirst().orElseThrow();
                assertEquals(1, one.leader().id());
                assertEquals(List.of(1, 2, 3), ids(one.replicas()));
                assertEquals(List.of(1, 2, 3), ids(one.isr()));
            }

            // 2. Produce through the follower bootstrap: the official producer must follow
            //    Metadata to the leader (broker 1) for every record.
            try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerProps(followerBootstrap))) {
                for (int i = 0; i < PER_PARTITION; i++) {
                    producer.send(new ProducerRecord<>(TOPIC, 0, "k-" + i, "p0-" + i));
                    producer.send(new ProducerRecord<>(TOPIC, 1, "k-" + i, "p1-" + i));
                }
                producer.flush();
            }

            BrokerState leader = cluster.state(1);
            BrokerState broker2 = cluster.state(2);
            BrokerState broker3 = cluster.state(3);
            assertEquals(PER_PARTITION, nextOffset(leader, 0));
            assertEquals(PER_PARTITION, nextOffset(leader, 1));

            // 3. The followers fetch from the leader: their log end offsets catch up, and
            //    their stored bytes are identical to the leader's.
            waitUntil(() -> {
                try {
                    return nextOffset(broker2, 0) == PER_PARTITION && nextOffset(broker2, 1) == PER_PARTITION
                            && nextOffset(broker3, 1) == PER_PARTITION;
                } catch (IOException e) {
                    return false;
                }
            }, 15_000, "followers catch up to offset " + PER_PARTITION);

            assertArrayEquals(logBytes(leader, 0), logBytes(broker2, 0),
                    "broker 2's replica of repl-it-0 is byte-for-byte the leader's");
            assertArrayEquals(logBytes(leader, 1), logBytes(broker2, 1),
                    "broker 2's replica of repl-it-1 is byte-for-byte the leader's");
            assertArrayEquals(logBytes(leader, 1), logBytes(broker3, 1),
                    "broker 3's replica of repl-it-1 is byte-for-byte the leader's");

            // 4. The official consumer reads both partitions back from the leader.
            try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps(followerBootstrap))) {
                List<TopicPartition> partitions = List.of(new TopicPartition(TOPIC, 0), new TopicPartition(TOPIC, 1));
                consumer.assign(partitions);
                consumer.seekToBeginning(partitions);

                List<ConsumerRecord<String, String>> records = new ArrayList<>();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
                while (records.size() < 2 * PER_PARTITION && System.nanoTime() < deadline) {
                    for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                        records.add(record);
                    }
                }
                assertEquals(2 * PER_PARTITION, records.size());
                for (ConsumerRecord<String, String> record : records) {
                    assertEquals("p" + record.partition() + "-" + record.offset(), record.value(),
                            "value matches partition and offset");
                }
            }
        }
    }
}
