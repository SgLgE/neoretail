"""Rejeu du clickstream du pack (stream/clickstream.jsonl.gz) -> Kafka/Redpanda (topic clickstream.events.v1).

Remplace l'ancien simulateur : les événements envoyés sont ceux du pack, sans modification du contenu.
  - ordre : trié par event_ts (le fichier du pack est mélangé) -> flux réaliste, partitions Bronze par jour
    remplies dans l'ordre ;
  - clé de message = session_id (même session -> même partition -> ordre conservé) ;
  - débit contrôlé (--rate événements/s, 0 = maximum) ;
  - ~0,5 % de messages volontairement corrompus (--corrupt-rate) pour démontrer la DLQ du consumer ;
  - REPRISE : le rejeu est déterministe (tri + corruption tirée d'une graine fixe). Le message n° i est donc
    toujours le même : au démarrage, on reprend après le nombre de messages déjà présents dans le topic
    (somme des high watermarks). Un `make up` relancé ne renvoie pas tout le flux (pas de doublons massifs).
    Un éventuel doublon (crash entre envoi et accusé) est éliminé en Silver (dédoublonnage par event_id).

Usage : python replay_pack.py --rate 500 [--limit 10000] [--no-resume]
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import random
import signal
import time
from collections.abc import Iterator

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
TOPIC = os.getenv("CLICKSTREAM_TOPIC", "clickstream.events.v1")
PACK_DIR = os.getenv("PACK_DIR", "./data/pack/neoretail_bigdata_pack")
DEFAULT_FILE = os.path.join(PACK_DIR, "stream", "clickstream.jsonl.gz")
CORRUPTED_PAYLOAD = b"{not-json"
SEED = 42

running = True


def _stop(*_):
    global running
    running = False


def load_events(path: str) -> list[tuple[str, str, bytes]]:
    """Lit le fichier et renvoie [(event_ts, session_id, ligne JSON brute)], trié par event_ts puis event_id.

    La ligne d'origine est envoyée telle quelle (pas de re-sérialisation : fidélité à la source).
    """
    rows = []
    with gzip.open(path, "rb") as f:
        for raw in f:
            raw = raw.strip()
            if not raw:
                continue
            evt = json.loads(raw)
            rows.append((evt["event_ts"], evt["event_id"], evt["session_id"], raw))
    rows.sort(key=lambda r: (r[0], r[1]))
    return [(ts, session, raw) for ts, _eid, session, raw in rows]


def iter_messages(events: list[tuple[str, str, bytes]], start: int = 0, limit: int = 0,
                  corrupt_rate: float = 0.005, seed: int = SEED) -> Iterator[tuple[int, bytes, bytes]]:
    """Messages (index, clé, valeur) à partir de `start`. Déterministe : même index -> même message.

    Le tirage de corruption est fait pour TOUS les index (y compris ceux sautés) afin que la reprise
    produise exactement la suite qu'aurait produite un rejeu complet.
    """
    rng = random.Random(seed)
    sent = 0
    for i, (_ts, session_id, raw) in enumerate(events):
        corrupted = rng.random() < corrupt_rate
        if i < start:
            continue
        if limit and sent >= limit:
            return
        yield i, session_id.encode(), (CORRUPTED_PAYLOAD if corrupted else raw)
        sent += 1


def messages_already_in_topic(bootstrap: str, topic: str) -> int:
    """Nombre de messages déjà produits dans le topic (somme des high watermarks de ses partitions)."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": "neoretail-replay-offsets",
                         "enable.auto.commit": False})
    try:
        meta = consumer.list_topics(topic, timeout=10)
        partitions = meta.topics[topic].partitions if topic in meta.topics else {}
        return sum(consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1] for p in partitions)
    finally:
        consumer.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--file", default=DEFAULT_FILE)
    ap.add_argument("--rate", type=float, default=float(os.getenv("REPLAY_RATE", "500")),
                    help="événements par seconde (0 = au maximum)")
    ap.add_argument("--limit", type=int, default=0, help="nombre max d'événements à envoyer (0 = tout)")
    ap.add_argument("--corrupt-rate", type=float, default=0.005, help="part de messages corrompus (démo DLQ)")
    ap.add_argument("--no-resume", action="store_true",
                    help="repartir du début (ignore les messages déjà dans le topic)")
    args = ap.parse_args()

    from confluent_kafka import Producer

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)

    events = load_events(args.file)
    start = 0 if args.no_resume else messages_already_in_topic(BOOTSTRAP, TOPIC)
    print(f"{len(events)} événements dans {args.file} ; reprise à l'index {start} ; débit {args.rate or 'max'} évts/s")
    if start >= len(events):
        print("Rejeu déjà terminé : rien à envoyer.")
        return

    producer = Producer({"bootstrap.servers": BOOTSTRAP, "linger.ms": 50, "enable.idempotence": True,
                         "compression.type": "lz4"})
    t0, sent = time.monotonic(), 0
    try:
        for i, key, value in iter_messages(events, start=start, limit=args.limit, corrupt_rate=args.corrupt_rate):
            if not running:
                break
            while True:
                try:
                    producer.produce(TOPIC, key=key, value=value)  # timestamp Kafka = instant d'envoi
                    break
                except BufferError:  # file d'envoi pleine : on laisse partir les messages en attente
                    producer.poll(0.5)
            producer.poll(0)
            sent += 1
            if args.rate:  # régulation du débit (dérive corrigée sur la durée totale)
                ahead = sent / args.rate - (time.monotonic() - t0)
                if ahead > 0:
                    time.sleep(ahead)
            if sent % 10_000 == 0:
                print(f"{sent} événements envoyés (index {i}, {sent / (time.monotonic() - t0):.0f} évts/s)")
    finally:
        producer.flush(30)
    print(f"Fin du rejeu : {sent} événements envoyés en {time.monotonic() - t0:.0f} s")


if __name__ == "__main__":
    main()
