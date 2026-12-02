"""DAG quotidien NeoRetail : ingestion -> Bronze -> purge RGPD -> dbt (Silver/Gold) -> qualité GE -> publication BI.

Source : pack de données fourni (PACK_DIR). L'historique est chargé une fois par `make load-history` ;
ce DAG charge ensuite jour par jour (démo de l'incrémental et de la reprise : `make backfill`).

Robustesse (critère barème) :
  - idempotence : chaque tâche écrase uniquement la partition du jour `{{ ds }}` (replaceWhere Delta)
  - reprise : retries avec backoff exponentiel ; backfill contrôlé via `make backfill` (airflow dags backfill)
  - fichier absent (pack non décompressé) : SourceFileMissing -> retry automatique (jusqu'à ~2 h)
  - SLA : alerte si le DAG n'a pas fini à 06:00 (fraîcheur Gold, cf. docs/slo.md)
"""
from __future__ import annotations

from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.operators.bash import BashOperator
from airflow.utils.task_group import TaskGroup

DBT_DIR = "/opt/airflow/dbt"
DBT = f"cd {DBT_DIR} && dbt --no-use-colors"

# Faits datés : seule la partition du jour est réécrite. Pas de stocks dans le pack (pas de source inventory).
DAILY_SOURCES = ["pos_sales", "orders", "order_items", "returns", "gl_entries", "customer_updates"]
# Référentiels : snapshot complet du jour
REFERENTIALS = ["products", "customers", "stores"]


def _on_failure(context):
    # Alerting simulé : log structuré, récupéré par l'observabilité (remplaçable par Slack/Mail)
    ti = context["task_instance"]
    print(f"ALERT dag={ti.dag_id} task={ti.task_id} ds={context['ds']} try={ti.try_number} state=failed")


default_args = {
    "owner": "neoretail-data",
    "retries": 4,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=45),
    "on_failure_callback": _on_failure,
}


@dag(
    dag_id="neoretail_batch_daily",
    start_date=datetime(2026, 6, 1),
    schedule="0 2 * * *",
    catchup=False,  # l'historique se charge via `make backfill` (contrôlé)
    max_active_runs=1,  # DuckDB = un seul écrivain : pas de runs dbt concurrents
    default_args=default_args,
    tags=["neoretail", "batch", "bronze"],
    doc_md=__doc__,
)
def neoretail_batch_daily():

    @task(task_id="ingest")
    def ingest_source(source: str, ds: str | None = None) -> int:
        from neoretail.ingest import ingest
        return ingest(source, ds)

    with TaskGroup("bronze") as bronze:
        for src in DAILY_SOURCES + REFERENTIALS:
            ingest_source.override(task_id=f"ingest_{src}")(src)

    # RGPD (art. 17) : clients effacés dans le CDC -> purge de Bronze APRÈS l'ingestion (le snapshot quotidien du
    # référentiel les réintroduit) et AVANT dbt. Idempotente ; VACUUM = suppression physique des anciennes versions.
    @task(task_id="rgpd_erasure")
    def rgpd_erasure() -> dict:
        from neoretail.rgpd import purge_bronze, push_metrics
        report = purge_bronze(vacuum=True)
        push_metrics(report)
        return report

    dbt_deps = BashOperator(task_id="dbt_deps", bash_command=f"{DBT} deps")

    # build = run + test : un test dbt en échec bloque la publication Gold
    dbt_build = BashOperator(
        task_id="dbt_build",
        bash_command=(
            f"{DBT} build --target {{{{ var.value.get('dbt_target', 'dev') }}}}"
            " --vars '{run_date: {{ ds }}}'"
        ),
    )

    quality = BashOperator(
        task_id="quality_checks",
        bash_command="cd /opt/airflow/quality && python run_checks.py --ds {{ ds }}",
        sla=timedelta(hours=4),  # run planifié à 02:00 -> Gold validé avant 06:00
    )

    publish = BashOperator(
        task_id="publish_gold_to_serving",
        bash_command="python /opt/airflow/bi/publish_gold.py",
    )

    # Catalogue + lineage (dbt docs) régénérés à chaque run, servis avec les data docs GE (service `docs`, :8082).
    # Après la publication : `dbt docs generate` ouvre le warehouse DuckDB en écriture (un seul écrivain).
    publish_docs = BashOperator(
        task_id="publish_docs",
        bash_command=f"{DBT} docs generate --target {{{{ var.value.get('dbt_target', 'dev') }}}}",
        trigger_rule="all_done",  # docs publiées même si la qualité échoue : utile pour investiguer
    )

    @task(task_id="record_slo_metrics")
    def record_slo_metrics(ds: str | None = None, dag_run=None) -> None:
        """SLI fraîcheur (SLO 1) : horodatage du dernier run complet + date métier servie -> Pushgateway."""
        from datetime import UTC
        from datetime import datetime as dt

        from neoretail.metrics import push

        now = dt.now(UTC)
        started = dag_run.start_date if dag_run and dag_run.start_date else now
        push("neoretail_batch", {
            "neoretail_batch_last_success_timestamp": now.timestamp(),
            "neoretail_batch_served_ds_timestamp": dt.fromisoformat(ds).replace(tzinfo=UTC).timestamp(),
            "neoretail_batch_duration_seconds": (now - started).total_seconds(),
        }, help_text={"neoretail_batch_last_success_timestamp": "fin du dernier run batch réussi (SLO 1)"})

    # SLI publiés seulement si Gold est validé ET publié (sinon l'alerte de fraîcheur finit par se déclencher)
    bronze >> rgpd_erasure() >> dbt_deps >> dbt_build >> quality >> publish >> [publish_docs, record_slo_metrics()]


neoretail_batch_daily()
