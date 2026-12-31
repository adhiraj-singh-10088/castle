package com.castle.harness;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.time.Duration;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.Properties;
import java.util.stream.Collectors;

/**
 * The victim of the two-consumer kill test: a separate JVM running the official
 * KafkaConsumer in the same group as the parent test's consumer, polling until it is
 * SIGKILLed and committing each non-empty poll so its progress is durable before death.
 * On every assignment it writes the sorted "topic:partition" set to
 * {@code assignmentFile} (atomically) — the parent reads the split from there. Test
 * scope only; it is the group-path equivalent of {@code storage.CrashWriter}.
 *
 * <p>Args: bootstrap, groupId, topic, assignmentFile.
 */
public final class KillableConsumer {

    public static void main(String[] args) throws Exception {
        String bootstrap = args[0];
        String groupId = args[1];
        String topic = args[2];
        Path assignmentFile = Path.of(args[3]);

        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, "6000");
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, "1000");
        props.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, "300000");
        props.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, "5000");
        props.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "10000");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        consumer.subscribe(List.of(topic), new ConsumerRebalanceListener() {
            @Override
            public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            }

            @Override
            public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                String text = partitions.stream()
                        .sorted(Comparator.comparingInt(TopicPartition::partition))
                        .map(tp -> tp.topic() + ":" + tp.partition())
                        .collect(Collectors.joining(","));
                try {
                    Path tmp = assignmentFile.resolveSibling(assignmentFile.getFileName() + ".tmp");
                    Files.writeString(tmp, text);
                    Files.move(tmp, assignmentFile,
                            StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
                } catch (Exception e) {
                    // Best effort — the parent only reads the last complete file.
                }
            }
        });

        // Poll until SIGKILLed. Each non-empty poll is committed synchronously, so the
        // killed consumer's progress is durable in the offsets log and the surviving
        // group member resumes from it (Checkpoint 6: survive a kill, resume committed).
        // Retriable client errors (e.g. a rebalance race) are retried; the heartbeat
        // thread keeps membership alive.
        while (true) {
            try {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                if (!records.isEmpty()) {
                    consumer.commitSync();
                }
            } catch (RuntimeException retriable) {
                try {
                    Thread.sleep(50);
                } catch (InterruptedException e) {
                    return;
                }
            }
        }
    }

    private KillableConsumer() {
        throw new IllegalStateException("main() only");
    }
}
