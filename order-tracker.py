import json
from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker",
    "auto.offset.reset": "earliest"
    
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"])
print("🚚 Order Tracker is listening for new orders...")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"❌ Error: {msg.error()}")
            continue

        value = msg.value().decode("utf-8")
        order = json.loads(value)
        print(f"📦 New Order Received: {order['quantity']} x {order['product']} for {order['user']}")
except KeyboardInterrupt:
    print("🛑 Stopping Order Tracker...")
finally:
    consumer.close()