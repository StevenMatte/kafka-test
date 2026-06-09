command to check topics

# list all topic
```bash
kafka-topics --list --bootstrap-server localhost:9092
```
result:
topics

# list config properties and values for the topic
```bash
kafka-topics --bootstrap-server localhost:9092 --describe --topic orders
```
result:
Topic: orders   TopicId: rliw_Lx-TUK8LaqGj6oDZQ PartitionCount: 1       ReplicationFactor: 1    Configs: 
        Topic: orders   Partition: 0    Leader: 1       Replicas: 1     Isr: 1  Elr:    LastKnownElr:

# Kafka console consumer ,  consume event from a topic. reads the data and output it  to standard output 
```bash
kafka-console-consumer --bootstrap-server localhost:9092  --topic orders --from-beginning
```
result:
{"order_id": "ORD-485", "item": "Pizza Pepperoni", "status": "MENUNGGU KONFIRMASI"}
{"order_id": "ORD-5473", "item": "Pizza Hawaiian", "status": "MENUNGGU KONFIRMASI"}


Kafka cli docs:
https://docs.confluent.io/kafka/operations-tools/kafka-tools.html        