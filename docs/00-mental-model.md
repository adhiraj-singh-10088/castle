4 jobs of the Kafka Broker:

1. Storing messages - Brokers recieve data from the producers and store them in logs for the consumers to read.
2. Handling requests - Brokers manage communication with clients by accepting write requests from producers and read requests from consumers.
3. Replicating data - In the first paper, people building kafka said they'll work on adding fault tolerance in the future.
4. Balancing load - Currently they use physical load balancers to balance load between partitions in a topic.