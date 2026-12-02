"""Consumer clickstream : Kafka -> Bronze Delta (bronze/clickstream), en micro-batchs.

Fiabilité :
  - at-least-once : les offsets ne sont commités QU'APRÈS l'écriture Delta réussie
    (crash entre les deux = re-lecture ; le dédoublonnage par event_id est fait en Silver)
  - DLQ : messages invalides (JSON cassé, champs obligatoires absents, event_ts illisible, type d'événement
    inconnu) -> topic clickstream.events.dlq
  - pseudonymisation de customer_id avant écriture (même HMAC que le batch : jointures possibles)
  - lineage : partition / offset / timestamp Kafka conservés en Bronze (_kafka_*)
  - métriques Prometheus exposées sur :8000/metrics (lag, débit, erreurs, latence)

Latence : mesurée entre le timestamp Kafka du message (instant d'envoi) et l'écriture Delta. Les event_ts du
pack sont historiques (2025-2026) : les utiliser donnerait une "latence" de plusieurs mois.
"""
from __future__ import annotations

import json
import os
import re
import signal
import time
from datetime import UTC, datetime

import pandas as pd
from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram, start_http_server

from neoretail.lake import append
from neoretail.pseudo import pseudonymize_value

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = os.getenv("CLICKSTREAM_TOPIC", "clickstream.events.v1")
DLQ_TOPIC = os.getenv("CLICKSTREAM_DLQ_TOPIC", "clickstream.events.dlq")
GROUP = os.getenv("CONSUMER_GROUP", "neoretail-bronze-writer")
# Micro-batchs assez gros pour limiter les petits fichiers Delta lors du rejeu du pack (1 M d'événements)
BATCH_SIZE = int(os.getenv("BATCH_SIZE", "5000"))
BATCH_SECONDS = float(os.getenv("BATCH_SECONDS", "10"))
# Crash-only : après N échecs d'écriture consécutifs (stockage indisponible), le process s'arrête (code 1) SANS
# committer. Docker (restart: unless-stopped) le relance ; il reprend au dernier offset commité, tampon vidé.
MAX_WRITE_FAILURES = int(os.getenv("MAX_WRITE_FAILURES", "6"))
WRITE_RETRY_SECONDS = float(os.getenv("WRITE_RETRY_SECONDS", "5"))
REQUIRED = {"event_id", "event_type", "event_ts", "session_id"}
EVENT_TYPES = {"page_view", "search", "product_view", "add_to_cart", "checkout", "purchase"}
_ISO_TS = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")

MSG_OK = Counter("clickstream_messages_total", "Messages écrits en Bronze")
MSG_DLQ = Counter("clickstream_dlq_total", "Messages envoyés en DLQ")
WRITE_ERR = Counter("clickstream_write_errors_total", "Erreurs d'écriture Delta")
BATCH_LAT = Histogram("clickstream_batch_write_seconds", "Durée d'écriture d'un micro-batch")
E2E_LAT = Gauge("clickstream_end_to_end_latency_seconds", "Latence envoi Kafka -> écriture Bronze (max du batch)")
LAG = Gauge("clickstream_consumer_lag", "Lag total du consumer group")

running = True


def _stop(*_):
    global running
    running = False


def parse(raw: bytes) -> dict | None:
    try:
        evt = json.loads(raw)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return None
    if not isinstance(evt, dict) or not REQUIRED.issubset(evt):
        return None
    if not isinstance(evt["event_ts"], str) or not _ISO_TS.match(evt["event_ts"]):
        return None  # event_date (partition Bronze) dérivée de event_ts : doit être lisible
    if evt["event_type"] not in EVENT_TYPES:
        return None
    return evt


def to_bronze_df(events: list[dict]) -> pd.DataFrame:
    df = pd.DataFrame(events)
    df["customer_id_hash"] = df.pop("customer_id").map(pseudonymize_value)
    df["event_date"] = df["event_ts"].str[:10]
    df["_ingested_at"] = datetime.now(UTC).isoformat()
    df["_source"] = TOPIC
    return df.astype({c: "string" for c in df.columns})


def update_lag(consumer: Consumer):
    total = 0
    for tp in consumer.assignment():
        low, high = consumer.get_watermark_offsets(tp, timeout=2)
        committed = consumer.committed([TopicPartition(tp.topic, tp.partition)], timeout=2)[0].offset
        total += high - (committed if committed >= 0 else low)
    LAG.set(total)


def must_restart(consecutive_failures: int, limit: int = MAX_WRITE_FAILURES) -> bool:
    """Vrai quand il vaut mieux redémarrer que réessayer indéfiniment (limit <= 0 : jamais)."""
    return limit > 0 and consecutive_failures >= limit


def main():
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    start_http_server(int(os.getenv("METRICS_PORT", "8000")))

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": GROUP,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    dlq = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([TOPIC])

    buffer, deadline, failures = [], time.time() + BATCH_SECONDS, 0
    while running:
        msg = consumer.poll(1.0)
        if msg is not None:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"Kafka error: {msg.error()}")
            else:
                evt = parse(msg.value())
                if evt is None:
                    dlq.produce(DLQ_TOPIC, key=msg.key(), value=msg.value())
                    MSG_DLQ.inc()
                else:
                    _ts_type, ts_ms = msg.timestamp()
                    evt["_kafka_partition"] = msg.partition()
                    evt["_kafka_offset"] = msg.offset()
                    evt["_kafka_ts"] = datetime.fromtimestamp(ts_ms / 1000, UTC).isoformat() if ts_ms > 0 else None
                    buffer.append(evt)

        if buffer and (len(buffer) >= BATCH_SIZE or time.time() >= deadline):
            try:
                with BATCH_LAT.time():
                    append(to_bronze_df(buffer), zone="bronze", table="clickstream", partition_by=["event_date"])
                sent_at = [e["_kafka_ts"] for e in buffer if e.get("_kafka_ts")]
                if sent_at:
                    oldest = pd.to_datetime(min(sent_at), utc=True)
                    E2E_LAT.set((pd.Timestamp.now(tz="UTC") - oldest).total_seconds())
                dlq.flush(5)
                consumer.commit(asynchronous=False)  # commit APRÈS écriture => at-least-once
                MSG_OK.inc(len(buffer))
                print(f"batch de {len(buffer)} événements écrit en bronze/clickstream")
                buffer, failures = [], 0
            except Exception as exc:  # on ne commite pas : les messages seront relus
                WRITE_ERR.inc()
                failures += 1
                print(f"Échec écriture Delta ({failures}/{MAX_WRITE_FAILURES}), retry au prochain batch : {exc}")
                if must_restart(failures):
                    print("Stockage indisponible : arrêt du consumer (code 1) sans commit ; "
                          "Docker le relance et il reprendra au dernier offset commité.")
                    consumer.close()
                    raise SystemExit(1) from exc
                time.sleep(WRITE_RETRY_SECONDS)
            update_lag(consumer)
            deadline = time.time() + BATCH_SECONDS
        elif not buffer:
            deadline = time.time() + BATCH_SECONDS

    consumer.close()


if __name__ == "__main__":
    main()
