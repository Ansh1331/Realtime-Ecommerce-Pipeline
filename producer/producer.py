import json, time, uuid, random, os
from datetime import datetime, timezone
from faker import Faker
from kafka import KafkaProducer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9094")  # host friendly default
TOPIC = os.getenv("TOPIC", "user-activity")

fake = Faker()
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    linger_ms=50,
    retries=3,
)

EVENT_TYPES = ["view", "click", "add_to_cart", "purchase"]
CATEGORIES = ["electronics", "books", "fashion", "beauty", "sports", "toys"]

def make_event():
    et = random.choices(EVENT_TYPES, weights=[55, 25, 15, 5])[0]
    price = round(random.uniform(7, 999), 2) if et in ("add_to_cart","purchase") else None
    return {
        "event_id": str(uuid.uuid4()),
        "user_id": f"u{random.randint(100,999)}",
        "event_type": et,
        "product_id": f"p{random.randint(1000,9999)}",
        "category": random.choice(CATEGORIES),
        "price": price,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "session_id": f"s{random.randint(10000,99999)}",
        "referrer": fake.uri(),
        "device": random.choice(["web","android","ios"]),
    }

if __name__ == "__main__":
    print(f"[producer] bootstrap={BOOTSTRAP} topic={TOPIC} (Ctrl+C to stop)")
    try:
        while True:
            batch = [make_event() for _ in range(random.randint(1,5))]
            for ev in batch:
                producer.send(TOPIC, ev)
            producer.flush()
            time.sleep(0.5)
    except KeyboardInterrupt:
        print("Stopped.")
