"""RGPD, droit à l'effacement (art. 17) : purge de Bronze à partir des suppressions du CDC clients.

Un client effacé est un `customer_id_hash` qui a au moins une suppression (`op = 'D'`) dans
`bronze.customer_updates`. Une suppression l'emporte sur une mise à jour de même horodatage.

Ce que fait la purge, table par table (idempotente : un second passage ne modifie plus rien) :
  - customers         : lignes du client SUPPRIMÉES (référentiel) ;
  - customer_updates  : mises à jour (op = 'U') du client supprimées ; la trace de suppression (op = 'D') est
                        gardée SANS attributs : elle sert de liste d'opposition (le snapshot quotidien du
                        référentiel réintroduit le client, la purge suivante le retire) ;
  - orders, pos_sales, clickstream : transactions CONSERVÉES (obligations comptables, KPI) mais anonymisées
                        (customer_id_hash -> NULL ; rattachées au membre UNKNOWN en Gold).
Puis VACUUM : les anciennes versions des fichiers (time travel Delta) sont supprimées physiquement.
  - tables batch : rétention 0 h (seul le DAG écrit, max_active_runs = 1, la purge suit l'ingestion) ;
  - clickstream  : rétention 1 h, car le consumer écrit en continu (un VACUUM à 0 h pourrait supprimer un
                   fichier en cours de commit) : l'effacement physique est effectif au passage suivant (< 24 h).

Silver/Gold appliquent aussi l'effacement (macro dbt `forget_erased`) : la conformité ne dépend pas de l'ordre
d'exécution. Usage : python -m neoretail.rgpd [--no-vacuum]   (tâche Airflow `rgpd_erasure`, make rgpd-erase)
"""
from __future__ import annotations

import argparse
import time

from neoretail.config import settings

ERASED_FILTER = "op = 'D'"
ANONYMIZED = ("orders", "pos_sales", "clickstream")
CDC_ATTRS = ("new_region", "new_segment", "new_consent_marketing")
CONCURRENT_RETENTION_HOURS = {"clickstream": 1}


def _table(name: str):
    from deltalake import DeltaTable
    from deltalake.exceptions import TableNotFoundError

    try:
        return DeltaTable(settings.table_uri("bronze", name), storage_options=settings.storage_options)
    except TableNotFoundError:
        return None


def erased_customers() -> list[str]:
    """Identifiants pseudonymisés des clients ayant demandé l'effacement (CDC op = 'D'), triés."""
    dt = _table("customer_updates")
    if dt is None:
        return []
    df = _frame(dt, ["op", "customer_id_hash"])
    return sorted(df.loc[df["op"] == "D", "customer_id_hash"].dropna().unique().tolist())


def _in_list(hashes: list[str]) -> str:
    # hash hexadécimal (HMAC-SHA256) : aucun guillemet possible, mais on échappe par principe
    return "(" + ", ".join("'" + h.replace("'", "''") + "'" for h in hashes) + ")"


def _with_retry(fn, attempts: int = 5):
    """Conflit de commit Delta (écriture concurrente, ex. consumer) : on relit la table et on réessaie."""
    from deltalake.exceptions import CommitFailedError

    for i in range(attempts):
        try:
            return fn()
        except CommitFailedError:
            if i == attempts - 1:
                raise
            time.sleep(2 * (i + 1))


def _frame(dt, columns: list[str]):
    """Colonnes utiles seulement (le clickstream fait ~1 M de lignes)."""
    import warnings

    with warnings.catch_warnings():  # moteur pyarrow déprécié par deltalake 1.x, mais lecture de colonnes simple
        warnings.simplefilter("ignore", DeprecationWarning)
        return dt.to_pyarrow_table(columns=columns).to_pandas()


def purge_table(name: str, hashes: list[str], vacuum: bool = True) -> dict:
    """Applique l'effacement à une table Bronze. Retourne {'rows': n lignes modifiées/supprimées, 'files': n}."""
    dt = _table(name)
    if dt is None or not hashes:
        return {"rows": 0, "files": 0}
    erased = set(hashes)
    in_erased = f"customer_id_hash IN {_in_list(hashes)}"
    rows = 0
    if name == "customers":
        if _frame(dt, ["customer_id_hash"])["customer_id_hash"].isin(erased).any():
            rows += _with_retry(lambda: _table(name).delete(in_erased))["num_deleted_rows"]
    elif name == "customer_updates":
        attrs = [c for c in CDC_ATTRS if c in dt.schema().to_arrow().names]
        df = _frame(dt, ["op", "customer_id_hash", *attrs])
        mine = df["customer_id_hash"].isin(erased)
        if (mine & (df["op"] != "D")).any():
            pred_u = f"{in_erased} AND op <> 'D'"
            rows += _with_retry(lambda: _table(name).delete(pred_u))["num_deleted_rows"]
        if attrs and (mine & (df["op"] == "D") & df[attrs].notna().any(axis=1)).any():
            pred_d = f"{in_erased} AND op = 'D' AND (" + " OR ".join(f"{c} IS NOT NULL" for c in attrs) + ")"
            res = _with_retry(lambda: _table(name).update({c: "NULL" for c in attrs}, predicate=pred_d))
            rows += res["num_updated_rows"]
    elif name in ANONYMIZED:
        if _frame(dt, ["customer_id_hash"])["customer_id_hash"].isin(erased).any():
            res = _with_retry(lambda: _table(name).update({"customer_id_hash": "NULL"}, predicate=in_erased))
            rows += res["num_updated_rows"]
    else:
        raise ValueError(f"table sans donnée client : {name}")
    files = 0
    # VACUUM seulement si la purge a modifié la table : sinon on garderait le time travel d'audit intact.
    # Clickstream : toujours (rétention 1 h -> les fichiers purgés la veille sont supprimés au passage suivant).
    if vacuum and (rows > 0 or name in CONCURRENT_RETENTION_HOURS):
        hours = CONCURRENT_RETENTION_HOURS.get(name, 0)
        files = len(_table(name).vacuum(retention_hours=hours, dry_run=False, enforce_retention_duration=False))
    return {"rows": rows, "files": files}


def purge_bronze(vacuum: bool = True) -> dict:
    hashes = erased_customers()
    report = {"erased_customers": len(hashes), "tables": {}}
    for name in ("customers", "customer_updates", *ANONYMIZED):
        report["tables"][name] = purge_table(name, hashes, vacuum=vacuum)
    return report


def push_metrics(report: dict) -> None:
    """Preuve d'exécution de l'effacement -> Pushgateway (jamais bloquant)."""
    from neoretail.metrics import push

    push("neoretail_rgpd", {
        "neoretail_rgpd_erased_customers": report["erased_customers"],
        "neoretail_rgpd_rows_purged": [({"table": t}, r["rows"]) for t, r in report["tables"].items()],
        "neoretail_rgpd_last_run_timestamp_seconds": time.time(),
    }, help_text={
        "neoretail_rgpd_erased_customers": "Clients effacés (CDC op = D)",
        "neoretail_rgpd_rows_purged": "Lignes Bronze supprimées ou anonymisées au dernier passage",
        "neoretail_rgpd_last_run_timestamp_seconds": "Dernière exécution de la purge RGPD",
    })


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--no-vacuum", action="store_true", help="ne pas supprimer physiquement les anciennes versions")
    args = ap.parse_args()
    report = purge_bronze(vacuum=not args.no_vacuum)
    print(f"RGPD : {report['erased_customers']} client(s) effacé(s)")
    for table, r in report["tables"].items():
        print(f"  bronze.{table:<17} {r['rows']:>7} ligne(s) purgée(s)  {r['files']:>4} fichier(s) supprimé(s)")
    push_metrics(report)


if __name__ == "__main__":
    main()
