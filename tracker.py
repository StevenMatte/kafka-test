from confluent_kafka import Consumer
import json
consumer_config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'my-group',
    'auto.offset.reset': 'earliest'
}
consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])

print("Consumer is running and listening to orders topic")

try:
    while True:
        msg = consumer.poll(1.0) # Asks broker for latest message and return them to consumer
        if msg is None:
            continue
        if msg.error():
            print(f"error: {msg.error()}")
            continue
        value = msg.value().decode("utf-8")
        order = json.loads(value)
        if value:
            print(f"Received order: {order['quantity']} x {order['item']} x {order['user']}")
except KeyboardInterrupt:
    print("interrupted.")
except Exception:
    print("Unexpected Exception.")
finally:
    consumer.close()






