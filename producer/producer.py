from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
import json, time, random
from datetime import datetime

# Retry connecting to Kafka
retries = 10
producer = None
for i in range(retries):
    try:
        producer = KafkaProducer(
            bootstrap_servers='kafka:9092',
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )
        print("✅ Connected to Kafka!")
        break
    except NoBrokersAvailable:
        print(f"⏳ Kafka not ready, retrying in 5s... ({i+1}/{retries})")
        time.sleep(5)

if producer is None:
    raise Exception("❌ Could not connect to Kafka after retries")

buildings = ["B1", "B2", "B3"]
while True:
    data = {
        "building_id": random.choice(buildings),
        "device_id": f"sensor_{random.randint(1,10)}",
        "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "temperature": round(random.uniform(18, 40), 2),
        "humidity": round(random.uniform(30, 90), 2),
        "pressure": round(random.uniform(950, 1050), 2),
        "air_quality": random.randint(50, 200)
    }
    producer.send("sensor-data", data)
    print("Sent:", data)
    time.sleep(2)