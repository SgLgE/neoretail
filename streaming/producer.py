"""Simulateur de clickstream web -> Kafka/Redpanda (topic clickstream.events.v1).

Chaque session enchaîne : page_view -> product_view -> (add_to_cart -> (checkout -> purchase)).
~0,5 % de messages malformés sont injectés pour tester la DLQ du consumer.

Usage : python producer.py --rate 20        # 20 événements / seconde
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = os.getenv("CLICKSTREAM_TOPIC", "clickstream.events.v1")
FUNNEL = [("page_view", 1.0), ("product_view", 0.7), ("add_to_cart", 0.3), ("checkout", 0.5), ("purchase", 0.7)]


def session_events(n_products: int = 500, n_customers: int = 5000):
    session_id = str(uuid.uuid4())
    customer_id = f"C{random.randint(1, n_customers):06d}" if random.random() < 0.45 else None
    device = random.choice(["mobile", "desktop", "tablet"])
    product_id = f"P{random.randint(1, n_products):05d}"
    for event_type, p in FUNNEL:
        if random.random() > p:
            break
        yield {
            "event_id": str(uuid.uuid4()),
            "event_type": event_type,
            "event_ts": datetime.now(timezone.utc).isoformat(),
            "session_id": session_id,
            "customer_id": customer_id,
            "product_id": product_id if event_type != "page_view" else None,
            "device": device,
            "page_url": f"/p/{product_id}" if event_type != "page_view" else "/",
            "schema_version": 1,
        }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rate", type=float, default=20.0, help="événements par seconde")
    ap.add_argument("--max-events", type=int, default=0, help="0 = infini")
    args = ap.parse_args()

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50, "enable.idempotence": True})
    sent = 0
    try:
        while not args.max_events or sent < args.max_events:
            for evt in session_events():
                key = evt["session_id"]  # même session -> même partition -> ordre garanti
                payload = json.dumps(evt) if random.random() > 0.005 else "{not-json"
                producer.produce(TOPIC, key=key, value=payload)
                sent += 1
                producer.poll(0)
                time.sleep(1 / args.rate)
            if sent % 500 < 5:
                print(f"{sent} événements envoyés")
    finally:
        producer.flush(10)


if __name__ == "__main__":
    main()
