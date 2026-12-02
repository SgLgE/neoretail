# SLO et alerting

| # | SLO | Cible | Mesure | Alerte |
|---|---|---|---|---|
| 1 | **Fraîcheur Gold (batch)** | Les données de J-1 sont disponibles à 06:00, 95 % des jours | SLA Airflow sur `quality_checks` ; `dbt source freshness` | SLA miss Airflow, `AirflowTaskFailures` |
| 2 | **Latence streaming** | Événement visible en Bronze en moins de 60 s (p95) | `clickstream_end_to_end_latency_seconds` (timestamp Kafka d'envoi → écriture Delta) | `ClickstreamLatencyHigh` |
| 3 | **Complétude** | ≥ 99 % des lignes de ventes et commandes arrivent en Gold | lignes de `silver.dq_quarantine` / total des lignes sources (ventes, commandes, retours) | résultat GE en échec |
| 4 | **Qualité** | 100 % des contrats Gold respectés | `quality/reports/quality_<ds>.json` | tâche `quality_checks` en échec |
| 5 | **Disponibilité du streaming** | Consumer actif 99 % du temps | `up{job="clickstream-consumer"}` | `ClickstreamConsumerDown` |
| 6 | **DLQ** | < 2 % des messages | `clickstream_dlq_total / clickstream_messages_total` | `ClickstreamDLQSpike` |

Les alertes sont définies dans `infra/prometheus/alerts.yml`. Le callback `on_failure_callback` d'Airflow écrit une ligne `ALERT ...` dans les logs, ce qui simule une notification (à brancher sur Slack ou le mail).

**À faire (S6) :** mesurer les valeurs réelles pendant les tests d'acceptation et les reporter ici.
