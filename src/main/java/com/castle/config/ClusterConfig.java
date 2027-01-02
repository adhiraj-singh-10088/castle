package com.castle.config;

import com.castle.broker.BrokerState;
import com.castle.broker.ClusterTopology;
import com.castle.broker.TopicCatalog;
import com.castle.storage.PartitionLogs;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * castle's {@code cluster.properties} — the static multi-broker cluster: which brokers
 * exist (id → host:port), which node is the controller, and which topic partitions live
 * on which replicas.
 *
 * <pre>
 *   cluster.id=castle-local-0001
 *   log.dirs=cluster-data                  root; broker N's logs go to &lt;log.dirs&gt;/broker-N
 *   num.partitions=1                       partitions for topics created without one
 *   controller=1
 *   broker.1=127.0.0.1:9092
 *   broker.2=127.0.0.1:9094
 *   broker.3=127.0.0.1:9095
 *   topic.castle-repl-demo.partitions=2
 *   topic.castle-repl-demo.replicas.0=1,2  # first id is the leader; the rest are followers
 *   topic.castle-repl-demo.replicas.1=2,3
 * </pre>
 *
 * <p>No controller and no automatic leader election (PLAN.md's Week 7 scope decision):
 * this file IS the assignment. Every broker reads the same file, so all of them answer
 * Metadata with the same brokers, leader and replica lists without a metadata log.
 *
 * <p>Rules the parser enforces, because a static assignment that disagrees with itself
 * would make brokers disagree: broker ids are non-negative and unique, a replica list
 * names only brokers in the file, has no duplicates and is non-empty, a
 * {@code topic.&lt;name&gt;.replicas.&lt;p&gt;} entry names a partition the topic declared, and the
 * controller is a broker in the file (default: the lowest broker id). A declared topic
 * partition with no {@code replicas.&lt;p&gt;} line defaults to the controller alone — the
 * same single-replica default used for topics the file does not mention.
 */
public record ClusterConfig(String clusterId, Path logRoot, int numPartitions, int controllerId,
        List<Broker> brokers, Map<String, TopicSpec> topics) {

    public static final String DEFAULT_CLUSTER_ID = "castle-local-0001";
    public static final String DEFAULT_LOG_ROOT = "cluster-data";
    public static final int DEFAULT_NUM_PARTITIONS = 1;

    /** One broker: node id, host and the port it listens on. */
    public record Broker(int id, String host, int port) {
    }

    /**
     * A statically declared topic: its partition count and, per partition, the replica
     * list with the leader first. Partitions without an entry default to the controller.
     */
    public record TopicSpec(String name, int partitions, Map<Integer, List<Integer>> replicas) {

        public TopicSpec {
            replicas = Map.copyOf(replicas);
        }

        /** The declared replica list for this partition, or null when the file did not name one. */
        public List<Integer> replicas(int partition) {
            return replicas.get(partition);
        }
    }

    /** Reads a cluster properties file; throws on I/O or config failure. */
    public static ClusterConfig fromFile(Path path) throws IOException {
        try (InputStream in = Files.newInputStream(path)) {
            return parse(in);
        }
    }

    /** Parses cluster properties from a stream (also the test seam). */
    public static ClusterConfig parse(InputStream in) throws IOException {
        String raw = new String(in.readAllBytes(), StandardCharsets.UTF_8);

        String clusterId = DEFAULT_CLUSTER_ID;
        Path logRoot = Path.of(DEFAULT_LOG_ROOT);
        int numPartitions = DEFAULT_NUM_PARTITIONS;
        Integer controller = null;
        Map<Integer, Broker> brokers = new TreeMap<>();
        Map<String, Integer> topicPartitions = new LinkedHashMap<>();
        Map<String, Map<Integer, List<Integer>>> topicReplicas = new LinkedHashMap<>();

        int lineNumber = 0;
        for (String line : raw.split("\n", -1)) {
            lineNumber++;
            String trimmed = line.strip();
            if (trimmed.isEmpty() || trimmed.startsWith("#") || trimmed.startsWith("!")) {
                continue;
            }
            int eq = trimmed.indexOf('=');
            if (eq <= 0) {
                throw new IOException(lineError(lineNumber, trimmed, "expected key=value"));
            }
            String key = trimmed.substring(0, eq).strip();
            String value = trimmed.substring(eq + 1).strip();

            if (key.equals("cluster.id")) {
                clusterId = value;
            } else if (key.equals("log.dirs")) {
                logRoot = Path.of(value);
            } else if (key.equals("num.partitions")) {
                numPartitions = parsePositiveInt(key, value, lineNumber);
            } else if (key.equals("controller")) {
                controller = parseNonNegativeInt(key, value, lineNumber);
            } else if (key.startsWith("broker.")) {
                Broker broker = parseBroker(key, value, lineNumber);
                if (brokers.put(broker.id(), broker) != null) {
                    throw new IOException(lineError(lineNumber, trimmed, "duplicate broker id " + broker.id()));
                }
            } else if (key.startsWith("topic.")) {
                parseTopicKey(key, value, lineNumber, topicPartitions, topicReplicas);
            } else {
                System.out.printf("config: ignoring unknown key '%s'%n", key);
            }
        }

        if (brokers.isEmpty()) {
            throw new IOException("cluster config declares no brokers — add broker.<id>=<host>:<port> lines");
        }
        int controllerId = controller == null ? brokers.keySet().iterator().next() : controller;
        if (!brokers.containsKey(controllerId)) {
            throw new IOException("controller " + controllerId + " is not one of the declared brokers "
                    + brokers.keySet());
        }

        for (String name : topicReplicas.keySet()) {
            if (!topicPartitions.containsKey(name)) {
                throw new IOException("topic " + name + " has replica assignments but no topic." + name
                        + ".partitions line");
            }
        }

        List<Broker> brokerList = new ArrayList<>(brokers.values());
        Map<String, TopicSpec> topics = new LinkedHashMap<>();
        for (Map.Entry<String, Integer> entry : topicPartitions.entrySet()) {
            String name = entry.getKey();
            int partitions = entry.getValue();
            Map<Integer, List<Integer>> replicas = topicReplicas.getOrDefault(name, Map.of());
            for (Map.Entry<Integer, List<Integer>> assignment : replicas.entrySet()) {
                int partition = assignment.getKey();
                if (partition < 0 || partition >= partitions) {
                    throw new IOException("topic " + name + ": replicas." + partition
                            + " is outside the declared " + partitions + " partition(s)");
                }
                List<Integer> ids = assignment.getValue();
                if (ids.isEmpty()) {
                    throw new IOException("topic " + name + " partition " + partition + ": empty replica list");
                }
                if (new HashSet<>(ids).size() != ids.size()) {
                    throw new IOException("topic " + name + " partition " + partition
                            + ": duplicate broker id in replica list " + ids);
                }
                for (int id : ids) {
                    if (!brokers.containsKey(id)) {
                        throw new IOException("topic " + name + " partition " + partition
                                + ": replica " + id + " is not a declared broker");
                    }
                }
            }
            topics.put(name, new TopicSpec(name, partitions, replicas));
        }
        return new ClusterConfig(clusterId, logRoot, numPartitions, controllerId, List.copyOf(brokerList),
                Map.copyOf(topics));
    }

    private static Broker parseBroker(String key, String value, int lineNumber) throws IOException {
        String idText = key.substring("broker.".length());
        int id;
        try {
            id = Integer.parseInt(idText);
        } catch (NumberFormatException notAnId) {
            throw new IOException("config line " + lineNumber + ": broker key must be broker.<id>, got '" + key + "'");
        }
        if (id < 0) {
            throw new IOException("config line " + lineNumber + ": broker id must be non-negative, got " + id);
        }
        int colon = value.lastIndexOf(':');
        if (colon <= 0 || colon == value.length() - 1) {
            throw new IOException("config line " + lineNumber + ": broker." + id + " must be <host>:<port>, got '"
                    + value + "'");
        }
        String host = value.substring(0, colon);
        int port;
        try {
            port = Integer.parseInt(value.substring(colon + 1));
        } catch (NumberFormatException notAPort) {
            throw new IOException("config line " + lineNumber + ": broker." + id + " port is not a number: '"
                    + value.substring(colon + 1) + "'");
        }
        if (port < 1 || port > 65535) {
            throw new IOException("config line " + lineNumber + ": broker." + id + " port " + port
                    + " is outside 1..65535");
        }
        return new Broker(id, host, port);
    }

    private static void parseTopicKey(String key, String value, int lineNumber,
            Map<String, Integer> partitions, Map<String, Map<Integer, List<Integer>>> replicas) throws IOException {
        if (key.endsWith(".partitions")) {
            String name = key.substring("topic.".length(), key.length() - ".partitions".length());
            if (name.isEmpty()) {
                throw new IOException("config line " + lineNumber + ": topic key '" + key + "' has no topic name");
            }
            partitions.put(name, parsePositiveInt(key, value, lineNumber));
            return;
        }
        int marker = key.lastIndexOf(".replicas.");
        if (marker > "topic.".length()) {
            String name = key.substring("topic.".length(), marker);
            String partitionText = key.substring(marker + ".replicas.".length());
            int partition;
            try {
                partition = Integer.parseInt(partitionText);
            } catch (NumberFormatException notAPartition) {
                throw new IOException("config line " + lineNumber + ": replicas key must be topic.<name>.replicas.<n>, got '"
                        + key + "'");
            }
            if (partition < 0) {
                throw new IOException("config line " + lineNumber + ": partition index must be non-negative, got "
                        + partition);
            }
            List<Integer> ids = new ArrayList<>();
            for (String token : value.split(",", -1)) {
                String trimmed = token.strip();
                if (trimmed.isEmpty()) {
                    throw new IOException("config line " + lineNumber + ": empty broker id in replica list '"
                            + value + "'");
                }
                try {
                    ids.add(Integer.parseInt(trimmed));
                } catch (NumberFormatException notAnId) {
                    throw new IOException("config line " + lineNumber + ": replica '" + trimmed
                            + "' is not a broker id");
                }
            }
            replicas.computeIfAbsent(name, n -> new LinkedHashMap<>()).put(partition, List.copyOf(ids));
            return;
        }
        throw new IOException("config line " + lineNumber + ": unknown topic key '" + key
                + "' — expected topic.<name>.partitions or topic.<name>.replicas.<n>");
    }

    private static int parsePositiveInt(String key, String value, int lineNumber) throws IOException {
        int parsed = parseNonNegativeInt(key, value, lineNumber);
        if (parsed < 1) {
            throw new IOException("config line " + lineNumber + ": " + key + " must be positive, got " + parsed);
        }
        return parsed;
    }

    private static int parseNonNegativeInt(String key, String value, int lineNumber) throws IOException {
        try {
            int parsed = Integer.parseInt(value);
            if (parsed < 0) {
                throw new IOException("config line " + lineNumber + ": " + key + " must be non-negative, got " + parsed);
            }
            return parsed;
        } catch (NumberFormatException notANumber) {
            throw new IOException("config line " + lineNumber + ": " + key + " is not a number: '" + value + "'");
        }
    }

    private static String lineError(int lineNumber, String line, String problem) {
        return "config line " + lineNumber + ": " + problem + " — \"" + line + "\"";
    }

    /** The broker with this id, or null when the file does not declare it. */
    public Broker broker(int id) {
        for (Broker broker : brokers) {
            if (broker.id() == id) {
                return broker;
            }
        }
        return null;
    }

    /** {@code host:port} for every broker, in id order — what a client's bootstrap.servers takes. */
    public String bootstrap() {
        StringBuilder out = new StringBuilder();
        for (Broker broker : brokers) {
            if (out.length() > 0) {
                out.append(',');
            }
            out.append(broker.host()).append(':').append(broker.port());
        }
        return out.toString();
    }

    /**
     * The cluster view every broker reads from this file: all nodes, the controller,
     * the declared assignments, and the controller-only default for everything else.
     */
    public ClusterTopology topology() {
        List<ClusterTopology.Node> nodes = new ArrayList<>();
        for (Broker broker : brokers) {
            nodes.add(new ClusterTopology.Node(broker.id(), broker.host(), broker.port()));
        }
        Map<ClusterTopology.TopicPartition, ClusterTopology.Assignment> assignments = new HashMap<>();
        for (TopicSpec spec : topics.values()) {
            for (int partition = 0; partition < spec.partitions(); partition++) {
                List<Integer> replicas = spec.replicas(partition);
                if (replicas == null) {
                    replicas = List.of(controllerId);
                }
                assignments.put(new ClusterTopology.TopicPartition(spec.name(), partition),
                        new ClusterTopology.Assignment(replicas.get(0), replicas));
            }
        }
        return new ClusterTopology(nodes, controllerId, assignments, controllerId);
    }

    /**
     * Builds one broker's state: identity from its {@code broker.<id>} line, logs under
     * {@code <log.dirs>/broker-<id>}, the shared static topology, and the statically
     * declared topics seeded into its catalog (a topic already on disk keeps the
     * partition count its directories prove).
     */
    public BrokerState brokerState(int brokerId) throws IOException {
        Broker broker = broker(brokerId);
        if (broker == null) {
            throw new IOException("broker " + brokerId + " is not declared in the cluster config");
        }
        Path dir = logRoot.resolve("broker-" + brokerId);
        TopicCatalog catalog = TopicCatalog.rebuild(dir, numPartitions);
        for (TopicSpec spec : topics.values()) {
            if (catalog.get(spec.name()) == null) {
                catalog.create(spec.name(), spec.partitions());
            }
        }
        return new BrokerState(brokerId, broker.host(), broker.port(), clusterId, catalog,
                new PartitionLogs(dir), topology());
    }
}
