from confluent_kafka import Consumer, Producer
import json
import time
c_config = {'bootstrap.servers': 'localhost:9092', 'group.id': 'pay_group', 'auto.offset.reset': 'earliest'}
p_config = {'bootstrap.servers': 'localhost:9092'}

consumer = Consumer(c_config)
producer = Producer(p_config)

consumer.subscribe(['inventory_updates'])

print("💰 Payment Service Monitoring Orders...")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None: continue
        
        try:
            order_data = json.loads(msg.value().decode('utf-8'))
            oid = order_data.get('order_id')
            
            if oid:
                print(f"💰 Processing Payment for: {oid}")
                
                time.sleep(2)
                with open('db.json', 'r') as f:
                    db_content = json.load(f)

                if oid in db_content:
                    db_content[oid]['status'] = "PAID (Lunas)"
                    print(f"✍️ BERHASIL UPDATE DATA DI MEMORI: {oid}")
                else:
                    print(f"⚠️ PERINGATAN: Order ID {oid} tidak ditemukan di isi file db.json!")
                    print(f"Isi DB saat ini: {list(db_content.keys())}")

                with open('db.json', 'w') as f:
                    json.dump(db_content, f, indent=4)
                
                order_data['status'] = "PAID (Lunas)"
                
                producer.produce('payment_results', json.dumps(order_data).encode('utf-8'))
                producer.flush()
                consumer.commit()
                print(f"✅ Payment Success for {oid}")
        except Exception as e:
            print(f"⚠️ Gagal memproses data: {e}")

except KeyboardInterrupt:
    print("Stopping Payment Service...")
finally:
    consumer.close()