from flask import Flask, request, jsonify
from flask_cors import CORS
from confluent_kafka import Producer, Consumer
import json
import threading
import os

app = Flask(__name__)
CORS(app)

config = {'bootstrap.servers': 'localhost:9092'}
producer = Producer(config)

DB_FILE = 'db.json'

def load_db():
    if not os.path.exists(DB_FILE):
        return {}
    with open(DB_FILE, 'r') as f:
        try:
            return json.load(f)
        except:
            return {}

def save_db(data):
    with open(DB_FILE, 'w') as f:
        json.dump(data, f, indent=4)

def kafka_listener():
    c = Consumer({
        'bootstrap.servers': 'localhost:9092',
        'group.id': 'dashboard_group_v3',
        'auto.offset.reset': 'earliest'
    })
    c.subscribe(['orders', 'inventory_updates', 'payment_results'])

    print("Listening...")
    while True:
        msg = c.poll(1.0)
        if msg is None: continue
        if msg.error(): continue
        
        try:
            data = json.loads(msg.value().decode('utf-8'))
            oid = data.get('order_id')
            
            if oid:
                db = load_db()
                db[oid] = data
                save_db(db)
                print(f"💾 Sync Kafka ke JSON: {oid} -> {data.get('status')}")
        except Exception as e:
            print(f"Error update file: {e}")

threading.Thread(target=kafka_listener, daemon=True).start()
    
@app.route('/order', methods=['POST'])
def create_order():
    data = request.json
    order_id = data.get('id')
    
    payload = {
        "order_id": order_id,
        "item": data['item'],
        "status": "MENUNGGU KONFIRMASI"
    }
    
    producer.produce('orders', json.dumps(payload).encode('utf-8'))
    producer.flush()
    
    db = load_db()
    db[order_id] = payload
    save_db(db)
    
    return jsonify({"status": "Order Sent!", "id": order_id}), 202

@app.route('/list-orders', methods=['GET'])
def get_orders():
    data_dari_file = load_db()
    return jsonify(list(data_dari_file.values()))

if __name__ == '__main__':
    
    print("🚀 API Order Service berjalan di port 5000...")
    app.run(port=5000, debug=False, threaded=True)