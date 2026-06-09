from confluent_kafka import Producer
import uuid
import json
# bootstrap.server Provides the initial hosts that act as the starting point
# for a Kafka client to discover the full set of alive servers in the cluster.
producer_config = {
    'bootstrap.servers': 'localhost:9092'
}
producer = Producer(producer_config)

def delivery_report(err,msg):
    if err:
        print(f"Delivery Failed: {err}")
    else:
        print(f"Delivered: {msg.value().decode("utf-8")}")    


order = {
    "order_id": str(uuid.uuid4()),
    "user": "Joanne",
    "item": "Beef",
    "quantity": 4
}

value = json.dumps(order).encode("utf-8")
# Jika tidak ada topic, akan membuat topic dengan nama orders, dan jika ada akan masukan ke situ 
producer.produce(topic="orders", value=value, callback=delivery_report)
# Forces the event from producers before exit/crash
producer.flush()