# NeoRetail — commandes principales. `make help` pour la liste.
SHELL := /bin/bash
# Python de l'environnement actif (conda/venv) : python s'il existe, sinon python3
PYTHON ?= $(shell command -v python >/dev/null 2>&1 && echo python || echo python3)
COMPOSE := docker compose --profile streaming --profile bi --profile obs
AF := $(COMPOSE) exec airflow-scheduler
DAYS ?= 90
# par défaut : les DAYS derniers jours jusqu'à hier
START ?= $(shell python3 -c "import datetime as d;print(d.date.today()-d.timedelta(days=$(DAYS)))")
END ?= $(shell python3 -c "import datetime as d;print(d.date.fromisoformat('$(START)')+d.timedelta(days=$(DAYS)-1))")

.DEFAULT_GOAL := help
.PHONY: help env data data-day up down restart ps logs clean backfill dbt-docs quality train predict test lint

help: ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n",$$1,$$2}'

env: ## Crée .env depuis .env.sample (si absent)
	@test -f .env || (cp .env.sample .env && echo ".env créé : pensez à changer les mots de passe")

data: ## Génère les données synthétiques (START, DAYS, seed 42)
	$(PYTHON) scripts/generate_data.py --start $(START) --days $(DAYS) --seed 42 --out data/raw

data-day: ## Génère uniquement le jour DS (simule l'arrivée quotidienne) ex: make data-day DS=2026-09-24
	$(PYTHON) scripts/generate_data.py --start $(DS) --days 1 --seed 42 --out data/raw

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

backfill: ## Rejoue le DAG batch sur toute la période générée (START..END)
	$(AF) airflow dags backfill neoretail_batch_daily -s $(START) -e $(END)

dbt-docs: ## Génère la doc dbt + lineage et la sert sur :8081
	$(AF) bash -c "cd /opt/airflow/dbt && dbt docs generate && dbt docs serve --port 8081 --host 0.0.0.0"

quality: ## Lance les contrôles Great Expectations (data docs dans quality/gx/)
	$(AF) bash -c "cd /opt/airflow/quality && python run_checks.py"

train: ## Entraîne le modèle de forecast (MLflow)
	$(AF) bash -c "cd /opt/airflow/ml && python train_forecast.py"

predict: ## Inférence batch J+1..J+7 puis publication BI
	$(AF) bash -c "cd /opt/airflow/ml && python predict_batch.py && python /opt/airflow/bi/publish_gold.py --tables forecast_demand"

test: ## Tests unitaires Python
	$(PYTHON) -m pytest -q

lint: ## Lint Python + parsing dbt
	ruff check .
	cd dbt && DBT_TARGET=local dbt parse --profiles-dir .
