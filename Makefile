# NeoRetail — commandes principales. `make help` pour la liste.
SHELL := /bin/bash
# Python de l'environnement actif (conda/venv) : python s'il existe, sinon python3
PYTHON ?= $(shell command -v python >/dev/null 2>&1 && echo python || echo python3)
COMPOSE := docker compose --profile streaming --profile bi --profile obs
AF := $(COMPOSE) exec -T airflow-scheduler
# Pack de données du prof (hors Git) et fenêtre de rejeu quotidien par défaut (fin de période du pack)
PACK_ZIP ?= $(HOME)/Downloads/neoretail bigdata pack M2-20261202.zip
START ?= 2026-08-25
AS_OF ?= 2026-08-24
DS ?= $(END)
END ?= 2026-08-31

.DEFAULT_GOAL := help
.PHONY: demo dossier rgpd-erase bi-setup slo incident-stream recover-stream incident-batch recover-batch help env pack pack-sample load-history e2e-check docs dictionary up down restart ps logs clean backfill quality train predict test lint

demo: ## TOUT en une commande (18 min mesurées, ~30 min au 1er lancement) : up, load-history, rejeu, backfill, train, predict, bi-setup, e2e-check
	./scripts/demo.sh

dossier: ## PDF du dossier d'architecture (L1) + post-mortem -> docs/dossier/*.pdf (Docker seul requis)
	./scripts/build_dossier.sh

help: ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n",$$1,$$2}'

env: ## Crée .env depuis .env.sample (si absent)
	@test -f .env || (cp .env.sample .env && echo ".env créé : pensez à changer les mots de passe")

pack: ## Décompresse le pack du prof dans data/pack/ (PACK_ZIP="chemin/du/zip")
	@test -f "$(PACK_ZIP)" || (echo "Zip introuvable : $(PACK_ZIP) (préciser PACK_ZIP=...)" && exit 1)
	mkdir -p data/pack && unzip -q -o "$(PACK_ZIP)" -d data/pack
	@ls data/pack/neoretail_bigdata_pack

pack-sample: ## Régénère l'échantillon de test tests/fixtures/pack_sample depuis le pack
	$(PYTHON) scripts/make_pack_sample.py

load-history: ## Chargement historique du pack -> Bronze (une fois ; idempotent, rejouable), puis purge RGPD
	$(AF) python -m neoretail.ingest all --history
	$(AF) python -m neoretail.rgpd

rgpd-erase: ## RGPD : applique les suppressions du CDC à Bronze (clients supprimés, transactions anonymisées, VACUUM)
	$(AF) python -m neoretail.rgpd

up: env ## Construit et démarre toute la plateforme
	$(COMPOSE) up -d --build
	@echo "Airflow http://localhost:8080 | MinIO http://localhost:9001 | Redpanda http://localhost:8088"
	@echo "MLflow  http://localhost:5050 | Metabase http://localhost:3000 | Grafana http://localhost:3001"

down: ## Arrête la plateforme (garde les volumes)
	$(COMPOSE) down

restart: down up ## Redémarre

ps: ## État des conteneurs
	$(COMPOSE) ps

logs: ## Logs (ex: make logs s=consumer)
	$(COMPOSE) logs -f $(s)

clean: ## Arrête et SUPPRIME les volumes (repart de zéro)
	$(COMPOSE) down -v

backfill: ## Rejoue le DAG batch jour par jour (START..END, défaut 2026-08-25..31)
	@# DAG planifié à 02:00 : la fin est END 23:59:59, sinon le run du jour END est exclu
	$(AF) airflow dags backfill neoretail_batch_daily -s $(START) -e $(END)T23:59:59

e2e-check: ## Vérifie la plateforme couche par couche (Bronze, Gold, qualité, serving) + streaming
	$(AF) python /opt/airflow/scripts/e2e_check.py
	@echo "--- Streaming : métriques du consumer (http://localhost:8000/metrics)"
	@curl -s localhost:8000/metrics | grep -E '^clickstream_(messages_total|dlq_total|write_errors_total|end_to_end_latency_seconds|consumer_lag) ' || echo "consumer injoignable"
	@echo "--- Streaming : progression du rejeu"
	@$(COMPOSE) logs --tail 3 producer

docs: ## Régénère dbt docs + data docs GE ; portail sur http://localhost:8082
	$(AF) bash -c "cd /opt/airflow/dbt && dbt docs generate"
	$(AF) bash -c "cd /opt/airflow/quality && python run_checks.py --ds $(END)"
	@echo "Docs publiées : http://localhost:8082 (dbt : /dbt/ , qualité : /quality/)"

dictionary: ## Régénère docs/data_dictionary.md (descriptions dbt + contrats + types du warehouse)
	$(AF) bash -c "cd /opt/airflow/dbt && dbt parse >/dev/null && python /opt/airflow/scripts/gen_data_dictionary.py"

quality: ## Contrôles Great Expectations sur le jour END (data docs dans quality/gx/, servies sur :8082)
	$(AF) bash -c "cd /opt/airflow/quality && python run_checks.py --ds $(END)"

train: ## Entraîne le forecast omnicanal (MLflow :5050) ; promu dans le registry si MAPE < 15 % et < naïf J-7
	$(AF) bash -c "cd /opt/airflow/ml && python train_forecast.py"

predict: ## Prévisions J+1..J+7 depuis AS_OF (défaut 2026-08-24 : comparables au réalisé du 25 au 31) + publication BI
	$(AF) bash -c "cd /opt/airflow/ml && python predict_batch.py --as-of $(AS_OF) && python /opt/airflow/bi/publish_gold.py --tables forecast_demand"

test: ## Tests unitaires Python
	$(PYTHON) -m pytest -q

lint: ## Lint Python + parsing dbt
	ruff check .
	cd dbt && DBT_TARGET=local dbt parse --profiles-dir .

bi-setup: ## Provisionne Metabase (admin, base serving en bi_reader, dashboard « NeoRetail — Pilotage ») ; idempotent
	python3 bi/setup_metabase.py

slo: ## Mesure les SLO depuis Prometheus (WINDOW=24h) -> reports/slo_<date>.md ; exit 1 si un SLO est violé
	$(PYTHON) scripts/slo_report.py --window $(or $(WINDOW),24h)

# --- Incidents simulés + reprise (démo L8) : docs/incident_runbook.md -------------------------------------
BATCH_TASKS := ^(dbt_deps|dbt_build|quality_checks|publish_gold_to_serving|publish_docs|record_slo_metrics)$$

incident-stream: ## INCIDENT A : consumer en panne pendant un pic (N=60000 messages renvoyés par le producteur)
	$(COMPOSE) stop consumer
	$(COMPOSE) run --rm --no-deps producer python replay_pack.py --no-resume --limit $(or $(N),60000) --rate 2000 --corrupt-rate 0
	@echo ">>> Consumer arrêté, messages en attente dans Kafka. Grafana : ClickstreamConsumerDown en 1 min à 1 min 30."

recover-stream: ## REPRISE A : redémarre le consumer (reprise au dernier offset commité) et attend lag = 0
	$(COMPOSE) start consumer
	@until curl -sf localhost:8000/metrics | grep -q '^clickstream_consumer_lag 0.0'; do \
		curl -s localhost:8000/metrics | grep -E '^clickstream_(consumer_lag|messages_total) ' | tr '\n' ' '; echo; sleep 5; done
	@echo ">>> Lag = 0 : tout le backlog est en Bronze. Vérifier : make e2e-check"

incident-batch: ## INCIDENT B : livraison pos_sales du jour DS corrompue (RATIO=0.3) -> dbt + qualité (échec attendu)
	$(AF) python /opt/airflow/scripts/incident.py corrupt-delivery --ds $(DS) --ratio $(or $(RATIO),0.3)
	@# tâches du DAG rejouées une à une SANS l'ingestion (sinon la source saine écraserait l'incident) ;
	@# états enregistrés dans Airflow (UI + métriques). Arrêt à la première tâche en échec : Gold non publié.
	@for t in dbt_deps dbt_build quality_checks; do \
		echo ">>> tâche $$t"; \
		$(AF) airflow tasks run neoretail_batch_daily $$t $(DS)T02:00:00+00:00 --local -A -f >/dev/null 2>&1; \
		state=$$($(AF) airflow tasks state neoretail_batch_daily $$t $(DS)T02:00:00+00:00 2>/dev/null | tail -1); \
		echo "    état : $$state"; [ "$$state" = "success" ] || break; done
	-$(AF) bash -c "cd /opt/airflow/quality && python -c \"import json;r=json.load(open('reports/quality_$(DS).json'));[print(' ', c['source'], format(c['ratio'], '.1%'), 'OK' if c['success'] else 'KO') for c in r['completeness']]\""
	$(AF) python /opt/airflow/scripts/incident.py quarantine --ds $(DS)
	@echo ">>> Attendu : quality_checks KO (complétude pos_sales du jour), Gold NON publié (Metabase garde la veille)."

recover-batch: ## REPRISE B : rejoue le DAG complet du jour DS (ré-ingestion idempotente depuis la source saine)
	$(AF) airflow dags backfill neoretail_batch_daily -s $(DS) -e $(DS)T23:59:59 --reset-dagruns -y 2>&1 \
		| grep -E "backfill progress" | tail -1
	$(AF) python /opt/airflow/scripts/incident.py quarantine --ds $(DS)

