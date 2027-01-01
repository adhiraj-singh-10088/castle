# Dev setup — the reference broker

`castle` is verified against a real Kafka broker, not against itself. That broker lives **outside**
this repo (it is 122 MB) and runs on **9093**. castle runs on **9092**. Never swap them: 9092 is
what every Kafka client defaults to, and 9093 is what we capture bytes from.

## One-time install

```bash
mkdir -p ~/tools && cd ~/tools
curl -sSL -o kafka.tgz https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
tar xzf kafka.tgz && mv kafka_2.13-3.9.0 kafka-3.9.0 && rm kafka.tgz
```

`archive.apache.org` is the only host that still serves 3.9.0 — `downloads.apache.org` carries
current releases only, and it is slow (~230 KB/s), so expect a few minutes.

## Config — `~/tools/kafka-3.9.0/config/castle-9093.properties`

Single node, broker + controller in one process (KRaft, no ZooKeeper):

```properties
process.roles=broker,controller
node.id=1
controller.quorum.voters=1@127.0.0.1:9094

listeners=PLAINTEXT://127.0.0.1:9093,CONTROLLER://127.0.0.1:9094
advertised.listeners=PLAINTEXT://127.0.0.1:9093
controller.listener.names=CONTROLLER
listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
inter.broker.listener.name=PLAINTEXT

log.dirs=/home/adhiraj/tools/kafka-3.9.0/data
num.partitions=1
default.replication.factor=1
offsets.topic.replication.factor=1
transaction.state.log.replication.factor=1
transaction.state.log.min.isr=1
group.initial.rebalance.delay.ms=0
auto.create.topics.enable=true
```

## Start it

```bash
cd ~/tools/kafka-3.9.0
ID=$(bin/kafka-storage.sh random-uuid)          # first time only
bin/kafka-storage.sh format -t "$ID" -c config/castle-9093.properties
bin/kafka-server-start.sh config/castle-9093.properties > ~/tools/kafka-9093.log 2>&1 &
```

Wait for `Kafka Server started` in the log, then check:

```bash
bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9093 --list
```

## Stop it

```bash
~/tools/kafka-3.9.0/bin/kafka-server-stop.sh
```

## The smoke test — run this after any change to the oracle

```bash
export PATH=$HOME/tools/kafka-3.9.0/bin:$PATH
K=127.0.0.1:9093

kafka-topics.sh --bootstrap-server $K --create --topic castle-smoke --partitions 1 --replication-factor 1
seq 1 100 | sed 's/^/message-/' | kafka-console-producer.sh --bootstrap-server $K --topic castle-smoke
kafka-console-consumer.sh --bootstrap-server $K --topic castle-smoke --from-beginning --max-messages 100 | wc -l
```

## Dump the segment — the reference artifact

```bash
cd ~/tools/kafka-3.9.0
bin/kafka-dump-log.sh --files data/castle-smoke-0/00000000000000000000.log --print-data-log
```

Expected on a fresh 100-message topic: **one batch**, `count: 100`, `size: 1789`, `magic: 2`,
`crc: …`, `isvalid: true`. If you see 100 separate batches, the producer is flushing per record and
your batching intuition is wrong.

```bash
xxd -l 96 data/castle-smoke-0/00000000000000000000.log
```

The batch header is 61 bytes; records begin at 0x3d. Keep this file around — it is what the Week 3
parser is diffed against.

## Hands-on with castle

```bash
cd ~/GitHub/Projects/castle
mvn -q compile
java -cp target/classes com.castle.Broker          # listens on 9092
```

The README ([Quick start](../README.md)) has the five-minute end-to-end demo with the Kafka CLI tools; pass a config file path as the argument to `com.castle.Broker` to run with a non-default `server.properties`.

Send it a hand-built request frame:

```bash
python3 - <<'EOF'
import socket, struct
body  = struct.pack('>hhi', 18, 4, 1) + struct.pack('>h', 7) + b'nc-test'   # ApiVersions v4
frame = struct.pack('>i', len(body)) + body
s = socket.create_connection(('127.0.0.1', 9092), timeout=5)
s.sendall(frame)
EOF
```
