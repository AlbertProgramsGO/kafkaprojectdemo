from kafka import KafkaConsumer
import json

BOOTSTRAP_SERVERS = ['localhost:9092']
TOPIC = 'demo-topic'
GROUP_ID = 'demo-group'

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset='earliest',
    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
)

print(f"👂 Consumer запущен. Ожидаем сообщения из '{TOPIC}'...")

for message in consumer:
    data = message.value
    print(f"📥 Получено: {data}")
