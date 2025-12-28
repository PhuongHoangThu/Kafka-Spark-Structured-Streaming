import json
from kafka import KafkaProducer
import random
from datetime import datetime, timedelta
import time

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "event"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

users = ["u1", "u2", "u3", "u4", "u5"]
types = ["click", "view", "purchase", "like"]

while True:
    now = datetime.now()
    if random.random() < 0.3:
        event_time = now - timedelta(minutes=random.randint(0, 20))
        late = True
    else :
        event_time = now
        late = False
    event = {
    "eventTime": event_time.isoformat(),
    "userId": random.choice(users),
    "type": random.choice(types),
    "amount": round(random.uniform(1, 100), 2),
    "sessionId": f"s{random.randint(1,5)}"
    }
    print(f"Sending event (late={late}): {event}")
    producer.send(TOPIC, value = event)
    time.sleep(2)