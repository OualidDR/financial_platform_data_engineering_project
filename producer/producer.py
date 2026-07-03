# producer/producer.py
from kafka import KafkaProducer
import json
import time
import random

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "NVDA"]

print("🚀 Producer started. Sending stock prices to Kafka...")
print("Press Ctrl+C to stop")

while True:
    data = {
        "symbol": random.choice(SYMBOLS),
        "price": round(random.uniform(100, 500), 2),
        "volume": random.randint(1000, 50000),
        "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
    }
    producer.send("stock_prices", value=data)
    print(f"✅ Sent: {data}")
    time.sleep(1)
