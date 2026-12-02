# SLO, mesure et alerting

## SLO

| # | SLO | Cible | SLI (Prometheus) | Alerte Grafana (sévérité) |
|---|---|---|---|---|
| 1 | **Fraîcheur Gold** | Données de J-1 disponibles à 06:00 ; dernier run complet il y a moins de 26 h | `slo:gold_freshness:hours` (poussé par la tâche `record_slo_metrics`, après qualité OK et publication) ; fraîcheur des contrats (`sla.freshness_column` ≥ ds, bloquante) | `GoldDataStale` (critical), `AirflowTaskFailed` (critical), `AirflowTaskRetrying` (warning) |
| 2 | **Latence streaming** | p95 < 60 s entre l'envoi Kafka et l'écriture Bronze | `slo:streaming_latency_seconds:p95_1h` / `_24h` | `ClickstreamLatencyHigh` (warning), `ClickstreamConsumerLagHigh` (warning), `ClickstreamDeltaWriteErrors` (critical) |
| 3 | **Complétude** | ≥ 99 % des ventes et commandes en Gold (bloquant) ; ≥ 95 % des retours (warn) | `neoretail_completeness_ratio{source,severity}` = 1 − quarantaine / lignes sources **du jour traité** (`_partition_date = ds`) ; `…_ratio_history` pour information | `CompletenessBelowTarget` (critical) |
| 4 | **Qualité** | 100 % des règles bloquantes des contrats Gold ; couverture > 80 % ; règles warn suivies | `neoretail_quality_success`, `neoretail_quality_gold_coverage`, `neoretail_quality_warnings` | `QualityBlockingRulesFailed` (critical) |
| 5 | **Disponibilité du streaming** | Consumer actif ≥ 99 % du temps | `slo:streaming_availability:ratio_{1h,24h,7d}`, budget d'erreur `…:error_budget_remaining_7d` | `ClickstreamConsumerDown` (critical) |
| 6 | **DLQ** | < 2 % des messages | `slo:dlq:ratio_{1h,24h}` | `ClickstreamDLQRatioHigh` (warning) |
| ML | **Forecast** | MAPE < 15 % et inférieure au naïf J-7 | `neoretail_forecast_mape{model}`, `neoretail_forecast_promoted` | `ForecastModelNotPromoted` (warning) |

## Chaîne de mesure et d'alerte (ADR 0007)

```
consumer :8000 ───────────────┐
Airflow ─StatsD─► statsd-exporter ─┤
quality_checks / record_slo_metrics / train ─► Pushgateway ─┼─► Prometheus (slo_rules.yml : SLI) ─► Grafana
                                                             │      dashboard « NeoRetail — SLO & alerting »
                                                             │      11 règles d'alerte ─► webhook ─► alert-sink (:8099)
```

- Les définitions se trouvent dans `infra/prometheus/slo_rules.yml` (SLI) et `infra/grafana/provisioning/alerting/` (règles, contact point et politique de notification).
- **Alerting simulé** : Grafana envoie ses notifications par webhook au service `alert-sink`.
  - Logs : `docker compose logs alert-sink`.
  - Historique : http://localhost:8099 ou `data/alerts/alerts.jsonl`.
  - En production, il suffit de remplacer le contact point par Slack ou PagerDuty.
- Airflow a aussi un `on_failure_callback` qui écrit une ligne `ALERT ...` dans les logs de la tâche.
- `make slo` (option `WINDOW=1h|24h|7d`) mesure chaque SLO via l'API Prometheus et écrit `reports/slo_<date>.md`. Le code retour vaut 1 si un SLO est violé.

## Mesures (Docker, pack complet, 2026-12-02, fenêtre 1 h)

| SLO | Cible | Mesuré | Statut |
|---|---|---|---|
| 1 · Fraîcheur Gold | < 26 h | 0,1 h | ✅ |
| 2 · Latence streaming p95 | < 60 s | 10,9 s (rejeu de 1 M d'évts à 2 000 évts/s) | ✅ |
| 3 · Complétude bloquante / retours | ≥ 99 % / ≥ 95 % | 100 % / 96,99 % | ✅ |
| 4 · Règles bloquantes / couverture | 100 % / > 80 % | OK / 100 % (13/13 tables Gold) | ✅ |
| 5 · Disponibilité consumer | ≥ 99 % | 96,3 % | ❌ |
| 6 · Part DLQ | < 2 % | 0,49 % (0,5 % de corruption injectée volontairement) | ✅ |
| ML · MAPE forecast | < 15 % | 4,79 % (naïf J-7 : 6,89 %) | ✅ |

Scénarios d'incident et de reprise pour la démo : `docs/incident_runbook.md`.

Le SLO 5 est violé volontairement : c'est le test de la chaîne d'alerte.
- Le consumer a été arrêté pendant 2 minutes.
- L'alerte `ClickstreamConsumerDown` a été notifiée **FIRING** au bout d'environ 2 min (1 min de `for`, plus l'évaluation et le regroupement).
- Après le redémarrage, l'alerte est passée **RESOLVED** en moins d'une minute.
- Le lag est revenu à 0 : aucune perte grâce à l'at-least-once.
- Une indisponibilité de 2 minutes sur 1 heure consomme plus que le budget d'erreur de 99 %, qui n'autorise que 36 s par heure. Sur 24 h, le même arrêt ne laisse le SLO qu'à 99,86 %.
