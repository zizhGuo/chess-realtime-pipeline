import os
from confluent_kafka import Consumer

brokers = os.environ.get("KAFKA_BROKERS","kafka:9092")
topic = "user-tags"
c = Consumer({
    "bootstrap.servers": brokers,
    "group.id": "demo-g",
    "auto.offset.reset": "earliest"
})
c.subscribe([topic])
print("Consuming from 'user-tags'...")
try:
    while True:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Error:", msg.error())
            continue
        print(msg.value().decode("utf-8"))
finally:
    c.close()
