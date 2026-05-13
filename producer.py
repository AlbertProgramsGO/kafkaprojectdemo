from kafka import KafkaProducer
import json
import time
import random

BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC = 'demo-topic'

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

print(f"🚀 Producer запущен. Отправляем сообщения в топик '{TOPIC}'...")

for i in range(20):
    data = {
        "id": i,
        "timestamp": time.time(),
        "user_id": random.randint(1000, 9999),
        "action": random.choice(["click", "view", "purchase", "login"]),
        "value": round(random.uniform(10.5, 999.9), 2)
    }
    
    producer.send(TOPIC, value=data)
    print(f"✅ Отправлено: {data}")
    time.sleep(0.5)

producer.flush()
print("🏁 Producer завершил работу.")
