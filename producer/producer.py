# producer/producer.py

import json
import random
import time
import uuid
from datetime import datetime
from kafka import KafkaProducer

# Event types with weighted probabilities
EVENT_TYPES = ["page_view", "page_view", "page_view", "add_to_cart", "purchase"]
PRODUCTS = ["laptop", "headphones", "keyboard", "mouse", "monitor", "webcam"]
USER_IDS = [f"user_{i:04d}" for i in range(1, 201)]  # 200 simulated users

def create_event():
    """Generate a realistic e-commerce event."""
    event_type = random.choice(EVENT_TYPES)
    product = random.choice(PRODUCTS)

    event = {
        "event_id":   str(uuid.uuid4()),
        "event_type": event_type,
        "user_id":    random.choice(USER_IDS),
        "product":    product,
        "timestamp":  datetime.utcnow().isoformat(),
        "revenue":    round(random.uniform(10, 500), 2) if event_type == "purchase" else 0.0,
        "session_id": str(uuid.uuid4())[:8],
    }
    return event

def main():
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )

    print("Producer started. Publishing events to 'user-events' topic...")
    events_sent = 0

    try:
        while True:
            event = create_event()

            # Use user_id as the key — ensures all events from one user
            # go to the same Kafka partition (ordering guarantee)
            producer.send(
                topic="user-events",
                key=event["user_id"],
                value=event,
            )

            events_sent += 1
            if events_sent % 100 == 0:
                print(f"Sent {events_sent} events | Latest: {event['event_type']} by {event['user_id']}")

            # Simulate ~10 events per second
            time.sleep(0.1)

    except KeyboardInterrupt:
        print(f"\nStopped. Total events sent: {events_sent}")
        producer.flush()
        producer.close()

if __name__ == "__main__":
    main()