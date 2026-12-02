# Runbook : incidents simulés et reprise (démonstration L8, preuves d'exécution du dossier)

Deux incidents réalistes, chacun suivi d'une reprise. Chaque incident est **détecté** par une alerte Grafana notifiée, **diagnostiqué** avec les outils de la plateforme, puis **réparé** sans perte ni doublon en Gold.
Toutes les commandes ont été testées sur le pack complet dans Docker (2026-12-02). Les durées indiquées sont celles mesurées.

## Avant la démo (checklist)

```bash
caffeinate -i &                       # le Mac ne doit pas se mettre en veille (Docker gelé)
make ps                               # 15 services up (producer arrêté après le rejeu : normal)
make e2e-check                        # RÉSULTAT : OK
make slo WINDOW=1h                    # état des SLO de départ
```

Ouvrir les onglets suivants :
- Grafana http://localhost:3001 (accueil = dashboard « NeoRetail — SLO & alerting »).
- Grafana Alerting http://localhost:3001/alerting/list.
- alert-sink http://localhost:8099 (notifications reçues).
- Airflow http://localhost:8080.
- Data docs http://localhost:8082/quality/.
- Un terminal avec `docker compose logs -f alert-sink` : le seul `-f` autorisé, dans un terminal dédié.

---

## Incident A — Panne du consumer streaming pendant un pic de trafic (~4 min)

**Scénario.** Le consumer tombe. Pendant ce temps, le producteur renvoie en rafale 60 000 événements, comme lors d'une tempête de retries après une coupure réseau. Ces événements ont déjà été émis.
**Ce que la démo prouve :**
- La panne est détectée.
- Les messages ne sont pas perdus : ils attendent dans Kafka, et le consumer reprend au dernier offset commité.
- Les doublons sont absorbés : le consumer est at-least-once et Silver dédoublonne par `event_id`.

| Étape | Commande | Ce qu'on montre | Mesuré |
|---|---|---|---|
| 1. Panne | `make incident-stream` (option `N=60000`) | Le consumer est arrêté, 60 000 messages sont envoyés en 30 s. | — |
| 2. Détection | *(attendre)* | Grafana : `ClickstreamConsumerDown` **FIRING** (critical, SLO 5) dans alert-sink. Dashboard : la disponibilité chute et le budget d'erreur est consommé. | notification 1 min à 1 min 30 après l'arrêt (selon le cycle d'évaluation) |
| 3. Diagnostic | `docker compose ps consumer` · Redpanda console :8088, groupe de consumers | Consumer arrêté. Lag du groupe = 60 000. | — |
| 4. Reprise | `make recover-stream` | Le lag descend de 60 000 à 0 par micro-batchs de 5 000. | rattrapage en ~20 s |
| 5. Retour à la normale | *(attendre)* | `ClickstreamConsumerDown` **RESOLVED**. | ~1 min après le redémarrage |
| 6. Vérification | `make e2e-check` | Clickstream : `n event_id distincts, 59 688 doublon(s) at-least-once (dédoublonnés en Silver)`, Bronze + DLQ ≥ 1 000 000, RÉSULTAT OK. | — |

Points à commenter :
- Les **offsets sont commités après l'écriture Delta**. Un crash entre l'écriture et le commit rejoue donc le micro-batch : on a des doublons, mais jamais de perte. C'est l'ADR 0003.
- **Les doublons sont gérés en aval** : `stg_clickstream` garde un seul enregistrement par `event_id`. `dbt build -s stg_clickstream+` donne toujours 9 120 lignes dans `fct_web_funnel_daily`.
- **Bonus DLQ** : le rejeu initial avait corrompu 0,5 % des messages, partis en DLQ. Le renvoi propre en récupère 312, ce qui explique `Bronze + DLQ = 1 000 312`. C'est exactement un **rejeu de DLQ** une fois la source corrigée.

---

## Incident B — Livraison quotidienne corrompue (~3 min)

**Scénario.** Le fichier de ventes magasin du 31/08 arrive avec 30 % de lignes qui référencent un magasin `S9999`. Ce magasin est inconnu du référentiel, par exemple parce qu'il a été ouvert en caisse sans être déclaré.
**Ce que la démo prouve :**
- Les contrats bloquent la publication : **Metabase garde les données validées de la veille**.
- L'alerte part.
- Les lignes fautives sont isolées en quarantaine avec leur motif.
- La reprise est un simple rejeu idempotent du jour.

| Étape | Commande | Ce qu'on montre | Mesuré |
|---|---|---|---|
| 1. Incident | `make incident-batch` (options `DS=2026-08-31`, `RATIO=0.3`) | Partition Bronze du jour corrompue : 257 ventes sur 841. Ensuite `dbt_deps` OK, `dbt_build` OK, et **`quality_checks` KO** (état `up_for_retry`). `publish_gold_to_serving` n'est pas lancé. | ~30 s |
| 2. Détection | *(attendre)* | Grafana **FIRING** : `CompletenessBelowTarget` (critical, SLO 3), `QualityBlockingRulesFailed` (critical, SLO 4), `AirflowTaskRetrying` (warning). | ~40 s après l'échec |
| 3. Diagnostic | voir la liste sous le tableau | Rapport : `complétude pos_sales 69,40 % (min 99 %, 257 en quarantaine / 841 le 2026-08-31 ; historique 99,95 %)`. Quarantaine : `pos_sales unknown_store 257`. | — |
| 4. Reprise | `make recover-batch` (option `DS=2026-08-31`) | Le DAG complet est rejoué pour le jour, 16/16 tâches. L'ingestion **réécrit uniquement la partition du jour** (replaceWhere) depuis la source saine. | ~1 min 15 |
| 5. Retour à la normale | *(attendre)* | `CompletenessBelowTarget` et `QualityBlockingRulesFailed` **RESOLVED**. | ~30 s |
| 6. Vérification | `make e2e-check` | `pos_sales 500000 lignes (attendu 500000)` : aucun doublon après le rejeu. Quarantaine du jour vide (hors 5 retours connus). RÉSULTAT OK. | — |

Outils de diagnostic de l'étape 3 :
- L'UI Airflow : log de `quality_checks`.
- Le rapport `quality/reports/quality_2026-08-31.json`.
- La commande `make incident-batch`, qui affiche la complétude et la quarantaine.
- Les data docs (:8082/quality/).

Points à commenter :
- La complétude se mesure **sur le jour traité**. Sur l'historique, 257 lignes ne pèsent que 0,05 % et passeraient inaperçues. C'est une leçon tirée de la répétition.
- La **séparation qualité → publication** (DAG `quality_checks >> publish_gold_to_serving`) protège les consommateurs : le dashboard n'affiche jamais un CA amputé de 30 %.
- **Reprise en production** : une fois le fournisseur ou le référentiel corrigé, on relance `make recover-batch DS=…`. Le même mécanisme sert aux retries Airflow et aux backfills.
- `AirflowTaskRetrying` se résout tout seul après 30 min (fenêtre `increase[30m]`).

---

## Autres incidents possibles (non scriptés)

| Incident | Comment le provoquer | Alerte | Reprise |
|---|---|---|---|
| Données en retard (fraîcheur) | `docker compose exec airflow-scheduler bash -c "cd /opt/airflow/quality && python run_checks.py --ds 2026-09-05"` | `QualityBlockingRulesFailed` (FRAÎCHEUR KO, exit 1) | relancer la qualité sur le dernier jour livré (`make quality`) |
| Stockage objet indisponible | `docker compose stop minio` pendant un `make backfill` | `AirflowTaskRetrying` puis `AirflowTaskFailed` ; `ClickstreamDeltaWriteErrors` | `docker compose start minio` : les retries Airflow (backoff exponentiel) reprennent seuls ; le consumer s'arrête après 6 échecs d'écriture (~1 min) et Docker le relance jusqu'au retour de MinIO, puis il rattrape le backlog (testé le 2026-12-02) |
| Modèle de forecast dégradé | entraînement sur des données bruitées | `ForecastModelNotPromoted` | le registry continue de servir la version précédente |
| Gold non rafraîchi | aucun run batch pendant plus de 26 h | `GoldDataStale` (SLO 1) | `make backfill START=… END=…` |
