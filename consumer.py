from confluent_kafka import Consumer
import json

conf = {
    'bootstrap.servers': 'localhost:9092',  
    'group.id': 'inspection-consumer-group',
    'auto.offset.reset': 'earliest'
}

consumer = Consumer(conf)
consumer.subscribe(['defect-events'])

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"Consumer error: {msg.error()}")
            continue

        payload = json.loads(msg.value().decode('utf-8'))
        print(f"Received from {msg.topic()} [partition {msg.partition()}] @ offset {msg.offset()}: {payload}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
