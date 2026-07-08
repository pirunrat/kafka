from confluent_kafka import Producer
import json
import time

conf = {
    'bootstrap.servers': 'localhost:9092',  
    'client.id': 'inspection-producer'
}

producer = Producer(conf)

def delivery_report(err, msg):
    """Callback fired once a message has been delivered or failed."""
    if err is not None:
        print(f"Delivery failed: {err}")
    else:
        print(f"Delivered to {msg.topic()} [partition {msg.partition()}] @ offset {msg.offset()}")

def send_defect_event(station_id: str, defect_type: str, confidence: float):
    payload = {
        "station_id": station_id,
        "defect_type": defect_type,
        "confidence": confidence,
        "timestamp": time.time()
    }
    producer.produce(
        topic='defect-events',
        key=station_id,                 
        value=json.dumps(payload).encode('utf-8'),
        callback=delivery_report
    )
    producer.poll(0)  


send_defect_event("line-1-cam-3", "scratch", 0.92)
send_defect_event("line-2-cam-1", "dent", 0.87)
send_defect_event("line-3-cam-5", "discoloration", 0.75)

producer.flush()  