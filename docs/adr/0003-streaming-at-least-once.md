# ADR 0003 — Streaming : Redpanda, consumer Python at-least-once et dédoublonnage en Silver

- **Statut :** accepté (S0)
- **Décision :**
  - Redpanda, qui parle le protocole Kafka sans ZooKeeper et avec un seul binaire.
  - Consumer `confluent-kafka` en micro-batchs (500 messages ou 10 s).
  - Les offsets sont commités **après** l'écriture Delta.
  - Les messages invalides partent vers `clickstream.events.dlq`.
  - Le dédoublonnage par `event_id` est fait dans `stg_clickstream`.
- **Pourquoi pas exactly-once :** il faudrait des transactions Kafka et Delta coordonnées, ce qui est complexe. Le couple at-least-once + clé d'idempotence donne le même résultat observable, plus simplement.
- **Clé de partition :** `session_id`, pour garder l'ordre des événements d'une même session.
