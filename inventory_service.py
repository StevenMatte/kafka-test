from confluent_kafka import Consumer, Producer
import json

c_config = {'bootstrap.servers': 'localhost:9092', 'group.id': 'inv_group', 'auto.offset.reset': 'earliest'}
p_config = {'bootstrap.servers': 'localhost:9092'}

consumer = Consumer(c_config); producer = Producer(p_config)
consumer.subscribe(['orders']) # Dengar dari Order Service

STOK_PIZZA = 5 # Contoh stok cuma 5

print("📦 Inventory Service Ready...")
while True:
    msg = consumer.poll(1.0)
    if msg is None: continue
    if msg.error():
        print(f"Consumer error: {msg.error()}")
        continue

    try:
        raw_value = msg.value().decode('utf-8')

        if not raw_value:
            continue
            
        data = json.loads(raw_value)
        oid = data.get('order_id')
        
        if oid:
            print(f"📦 Checking Inventory for: {oid}")

            import time
            time.sleep(5)

            with open('db.json', 'r') as f:
                db_content = json.load(f)

            if oid in db_content:
                db_content[oid]['status'] = "STOCK_READY"
                print(f"Update {oid}")
            else:
                print(f" {oid} not found in db.json!")
                print(f"Isi DB saat ini: {list(db_content.keys())}") 

            with open('db.json', 'w') as f:
                json.dump(db_content, f, indent=4)

            data['status'] = "STOCK_READY"
            producer.produce('inventory_updates', json.dumps(data).encode('utf-8'))
            producer.flush()
            consumer.commit()
            print(f"✅ Stock Confirmed for {oid}")

    except json.JSONDecodeError:
        print(f"⚠️ Melewati pesan rusak (Bukan JSON): {msg.value()}")
    except Exception as e:
        print(f"⚠️ Terjadi error tidak terduga: {e}")
    
    producer.flush()
    print(f"Inventory update for {oid}: {data['status']}")