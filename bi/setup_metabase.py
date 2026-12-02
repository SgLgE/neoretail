"""Provisioning reproductible de Metabase : admin, connexion `serving` (bi_reader), dashboard « NeoRetail — Pilotage ».

Idempotent : relancer le script met à jour les questions et le dashboard existants (rien n'est dupliqué).
À relancer après `make clean` (ou si le volume Metabase est perdu) : `make bi-setup`.

Étapes :
  1. attend que Metabase réponde ; premier démarrage -> /api/setup (admin), sinon connexion ;
  2. base « NeoRetail serving » : Postgres `serving`, utilisateur bi_reader (lecture seule), schéma gold seul ;
  3. collection « NeoRetail » + questions SQL natives (une par KPI) ;
  4. dashboard « NeoRetail — Pilotage » (grille 24 colonnes).

Variables (défauts entre parenthèses) : METABASE_URL (http://localhost:3000), MB_ADMIN_EMAIL (admin@neoretail.local),
MB_ADMIN_PASSWORD (NeoRetail-BI-2026), BI_READER_PASSWORD (bi_reader_pwd, cf. infra/postgres/init.sql),
SERVING_HOST (postgres : nom du service vu depuis le conteneur Metabase).
Bibliothèque standard uniquement (lançable depuis l'hôte sans dépendance).
"""
from __future__ import annotations

import json
import os
import sys
import time
import urllib.error
import urllib.request

URL = os.getenv("METABASE_URL", "http://localhost:3000").rstrip("/")
ADMIN_EMAIL = os.getenv("MB_ADMIN_EMAIL", "admin@neoretail.local")
ADMIN_PASSWORD = os.getenv("MB_ADMIN_PASSWORD", "NeoRetail-BI-2026")
DB_NAME = "NeoRetail serving (gold)"
COLLECTION = "NeoRetail"
DASHBOARD = "NeoRetail — Pilotage"

# Fenêtre « récente » des indicateurs : 30 derniers jours DE DONNÉES (le pack s'arrête au 2026-08-31)
LAST_30 = "date_day > (select max(date_day) from gold.kpi_daily) - interval '30 days'"
# Format français : « 11 127 071 € » (le style « currency » de Metabase met le symbole devant : on suffixe)
EUR = {"number_style": "decimal", "suffix": " €"}
PCT = {"number_style": "percent", "decimals": 1}

# --- Questions (SQL natif sur le schéma gold de serving) ------------------------------------------------------------
CARDS: dict[str, dict] = {
    "ca_30j": {
        "name": "CA des 30 derniers jours",
        "description": "Chiffre d'affaires net de remise, tous canaux, sur les 30 derniers jours de données.",
        "display": "scalar",
        "sql": f"select sum(revenue) as ca from gold.kpi_daily where {LAST_30}",
        "viz": {"column_settings": {'["name","ca"]': {**EUR, "decimals": 0}}},
    },
    "panier_30j": {
        "name": "Panier moyen en ligne (30 j)",
        "description": "CA des commandes en ligne / nombre de commandes (hors commandes sans lignes).",
        "display": "scalar",
        "sql": "select sum(revenue) / nullif(sum(n_transactions), 0) as panier from gold.kpi_channel_daily "
               f"where channel <> 'store' and {LAST_30}",
        "viz": {"column_settings": {'["name","panier"]': {**EUR, "decimals": 0}}},
    },
    "retour_30j": {
        "name": "Taux de retour en ligne (30 j)",
        "description": "Montant remboursé / CA des canaux en ligne (les retours du pack portent sur les commandes en "
                       "ligne). Défauts connus de la source : ADR 0005.",
        "display": "scalar",
        "sql": "select sum(returns_amount) / nullif(sum(revenue), 0) as taux_retour from gold.kpi_channel_daily "
               f"where channel <> 'store' and {LAST_30}",
        "viz": {"column_settings": {'["name","taux_retour"]': PCT}},
    },
    "conversion_30j": {
        "name": "Conversion web (30 j)",
        "description": "Achats / vues produit du clickstream (sessions du pack incohérentes : ADR 0005).",
        "display": "scalar",
        "sql": "select sum(web_purchases) / nullif(sum(web_product_views), 0) as conversion from gold.kpi_daily "
               f"where {LAST_30}",
        "viz": {"column_settings": {'["name","conversion"]': PCT}},
    },
    "mape_backtest": {
        "name": "Erreur de prévision (MAPE, dernier backtest)",
        "description": "Écart moyen |prévu − réel| / réel par catégorie et par jour, pour la dernière origine de "
                       "prévision dont le réalisé est connu. Objectif < 15 %.",
        "display": "scalar",
        "sql": """with reel as (
    select d.date_day, p.category, sum(u.quantity) as units
    from (select date_key, product_key, quantity from gold.fct_sales
          union all
          select date_key, product_key, quantity from gold.fct_order_lines where not is_cancelled) u
    join gold.dim_date d using (date_key) join gold.dim_product p using (product_key)
    group by 1, 2
), origine as (
    select max(forecast_origin) as o from gold.forecast_demand
    where forecast_origin < (select max(date_day) from gold.kpi_daily)
)
select avg(abs(f.predicted_units - r.units) / r.units) as mape
from gold.forecast_demand f
join reel r on r.date_day = f.date_day and r.category = f.category
where f.forecast_origin = (select o from origine)""",
        "viz": {"column_settings": {'["name","mape"]': PCT}},
    },
    "ca_canal": {
        "name": "1 · CA par canal (mensuel, empilé)",
        "description": "CA net de remise par canal et par mois, aires empilées (hauteur totale = CA total). "
                       "Magasin = ventes POS, en ligne = commandes non annulées.",
        "display": "area",
        "sql": """select date_trunc('month', date_day)::date as mois,
       case channel when 'store' then 'Magasin' when 'web' then 'Web' when 'mobile' then 'Mobile'
                    when 'marketplace' then 'Marketplace' else channel end as canal,
       sum(revenue) as ca
from gold.kpi_channel_daily
group by 1, 2
order by 1, 2""",
        "viz": {"graph.dimensions": ["mois", "canal"], "graph.metrics": ["ca"], "stackable.stack_type": "stacked",
                "graph.x_axis.title_text": "Mois", "graph.y_axis.title_text": "CA (€)",
                "column_settings": {'["name","ca"]': {**EUR, "decimals": 0}}},
    },
    "panier_canal": {
        "name": "2 · Panier moyen par canal (mensuel)",
        "description": "CA / nombre de transactions. En ligne : une commande. Magasin : le pack n'a pas de ticket, "
                       "une transaction = une ligne de vente POS (d'où un panier plus faible).",
        "display": "line",
        "sql": """select date_trunc('month', date_day)::date as mois,
       case channel when 'store' then 'Magasin' when 'web' then 'Web' when 'mobile' then 'Mobile'
                    when 'marketplace' then 'Marketplace' else channel end as canal,
       sum(revenue) / nullif(sum(n_transactions), 0) as panier_moyen
from gold.kpi_channel_daily
group by 1, 2
order by 1, 2""",
        "viz": {"graph.dimensions": ["mois", "canal"], "graph.metrics": ["panier_moyen"],
                "graph.y_axis.title_text": "Panier moyen (€)",
                "column_settings": {'["name","panier_moyen"]': {**EUR, "decimals": 0}}},
    },
    "retour_canal": {
        "name": "3 · Taux de retour par canal en ligne (mensuel)",
        "description": "Montant remboursé / CA. Pas de retours magasin dans le pack.",
        "display": "line",
        "sql": """select date_trunc('month', date_day)::date as mois,
       case channel when 'web' then 'Web' when 'mobile' then 'Mobile'
                    when 'marketplace' then 'Marketplace' else channel end as canal,
       sum(returns_amount) / nullif(sum(revenue), 0) as taux_retour
from gold.kpi_channel_daily
where channel <> 'store'
group by 1, 2
order by 1, 2""",
        "viz": {"graph.dimensions": ["mois", "canal"], "graph.metrics": ["taux_retour"],
                "graph.y_axis.title_text": "Taux de retour",
                "column_settings": {'["name","taux_retour"]': PCT}},
    },
    "conversion_mois": {
        "name": "4 · Conversion web (achats / vues produit, hebdomadaire)",
        "description": "Événements purchase / product_view du clickstream (rejoué via Kafka).",
        "display": "line",
        "sql": """select date_trunc('week', date_day)::date as semaine,
       sum(web_purchases) / nullif(sum(web_product_views), 0) as conversion
from gold.kpi_daily
where web_product_views > 0
group by 1
order by 1""",
        "viz": {"graph.dimensions": ["semaine"], "graph.metrics": ["conversion"],
                "graph.y_axis.title_text": "Conversion", "graph.y_axis.auto_range": False,
                "graph.y_axis.min": 0, "graph.y_axis.max": 0.5,
                "column_settings": {'["name","conversion"]': PCT}},
    },
    "conversion_device": {
        "name": "4 · Conversion web par appareil",
        "description": "Achats / vues produit par type d'appareil, toute la période.",
        "display": "row",
        "sql": """select device as appareil, sum(n_purchases)::float / nullif(sum(n_product_views), 0) as conversion
from gold.fct_web_funnel_daily
group by 1
order by 2 desc""",
        "viz": {"graph.dimensions": ["appareil"], "graph.metrics": ["conversion"],
                "column_settings": {'["name","conversion"]': PCT}},
    },
    "prevision_reel": {
        "name": "5 · Prévision vs réel (unités / jour, tous canaux) avec intervalle P10–P90",
        "description": "Demande omnicanale (magasin + en ligne hors annulées). Pour chaque jour, prévision la plus "
                       "récente émise AVANT ce jour (ml/predict_batch.py). Après le 31/08 : prévision seule.",
        "display": "line",
        "sql": """with reel as (
    select d.date_day, sum(u.quantity) as reel
    from (select date_key, quantity from gold.fct_sales
          union all
          select date_key, quantity from gold.fct_order_lines where not is_cancelled) u
    join gold.dim_date d using (date_key)
    where d.date_day >= (select min(forecast_origin) from gold.forecast_demand) - interval '21 days'
    group by 1
), prev as (
    select f.date_day, sum(f.predicted_units) as prevision, sum(f.predicted_p10) as p10, sum(f.predicted_p90) as p90
    from gold.forecast_demand f
    where f.forecast_origin = (select max(g.forecast_origin) from gold.forecast_demand g
                               where g.date_day = f.date_day and g.forecast_origin < f.date_day)
    group by 1
)
select coalesce(r.date_day, p.date_day)::date as jour, r.reel, p.prevision, p.p10, p.p90
from reel r full join prev p on p.date_day = r.date_day
order by 1""",
        "viz": {"graph.dimensions": ["jour"], "graph.metrics": ["reel", "prevision", "p10", "p90"],
                "graph.y_axis.title_text": "Unités / jour", "graph.y_axis.auto_range": False,
                "graph.y_axis.min": 6000, "graph.y_axis.max": 10000,
                "series_settings": {
                    "reel": {"title": "Réel", "color": "#509EE3", "line.style": "solid", "line.size": "L"},
                    "prevision": {"title": "Prévision (P50)", "color": "#EF8C8C", "line.style": "solid"},
                    "p10": {"title": "P10", "color": "#F2A86F", "line.style": "dashed", "line.size": "S"},
                    "p90": {"title": "P90", "color": "#F2A86F", "line.style": "dashed", "line.size": "S"}},
                "column_settings": {'["name","reel"]': {"decimals": 0}, '["name","prevision"]': {"decimals": 0}}},
    },
}

# --- Mise en page (grille de 24 colonnes) ---------------------------------------------------------------------
TEXT_INTRO = ("**NeoRetail — Pilotage omnicanal.** Source : schéma `gold` de la base `serving` (publié par Airflow "
              "après validation qualité ; accès BI en lecture seule `bi_reader`). Données du pack : 2025-01-01 → "
              "2026-08-31. Indicateurs du haut : 30 derniers jours de données.")
LAYOUT = [  # (clé de carte ou texte, ligne, colonne, largeur, hauteur)
    ("__text__", 0, 0, 24, 2),
    ("ca_30j", 2, 0, 5, 3), ("panier_30j", 2, 5, 5, 3), ("retour_30j", 2, 10, 5, 3),
    ("conversion_30j", 2, 15, 5, 3), ("mape_backtest", 2, 20, 4, 3),
    ("ca_canal", 5, 0, 24, 7),
    ("panier_canal", 12, 0, 12, 6), ("retour_canal", 12, 12, 12, 6),
    ("conversion_mois", 18, 0, 16, 6), ("conversion_device", 18, 16, 8, 6),
    ("prevision_reel", 24, 0, 24, 8),
]


class Metabase:
    def __init__(self, url: str):
        self.url, self.session = url, None

    def call(self, method: str, path: str, body: dict | None = None):
        req = urllib.request.Request(self.url + path, method=method,
                                     data=json.dumps(body).encode() if body is not None else None,
                                     headers={"Content-Type": "application/json",
                                              **({"X-Metabase-Session": self.session} if self.session else {})})
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            raise SystemExit(f"Metabase {method} {path} -> HTTP {exc.code} : {exc.read().decode()[:500]}") from exc
        return json.loads(raw) if raw else None

    def wait_ready(self, timeout: int = 300) -> None:
        start = time.time()
        while time.time() - start < timeout:
            try:
                with urllib.request.urlopen(self.url + "/api/health", timeout=5) as resp:
                    if json.loads(resp.read()).get("status") == "ok":
                        return
            except (OSError, ValueError):
                pass
            print("  Metabase démarre…", flush=True)
            time.sleep(5)
        raise SystemExit(f"Metabase injoignable sur {self.url} : `make up` (profil bi) puis réessayer.")

    def login_or_setup(self) -> None:
        props = self.call("GET", "/api/session/properties")
        if not props.get("has-user-setup"):
            res = self.call("POST", "/api/setup", {
                "token": props["setup-token"],
                "user": {"first_name": "Admin", "last_name": "NeoRetail", "email": ADMIN_EMAIL,
                         "password": ADMIN_PASSWORD, "site_name": "NeoRetail"},
                "prefs": {"site_name": "NeoRetail", "site_locale": "fr", "allow_tracking": False}})
            self.session = res["id"]
            print(f"  compte admin créé : {ADMIN_EMAIL}")
        else:
            creds = {"username": ADMIN_EMAIL, "password": ADMIN_PASSWORD}
            self.session = self.call("POST", "/api/session", creds)["id"]
            print(f"  connecté : {ADMIN_EMAIL}")


def apply_french_settings(mb: Metabase) -> None:
    """Locale fr et format des nombres « 11 127 071,5 » (séparateurs : décimal « , », milliers espace)."""
    mb.call("PUT", "/api/setting/site-locale", {"value": "fr"})
    mb.call("PUT", "/api/setting/custom-formatting", {"value": {
        "type/Number": {"number_separators": ", "},
        "type/Currency": {"currency": "EUR", "currency_style": "symbol", "currency_in_header": False},
        "type/Temporal": {"date_style": "D MMMM YYYY", "date_abbreviate": True, "time_enabled": None}}})
    print("  Metabase en français (locale fr, nombres « 11 127 071 € », dates « 31 août 2026 »)")


def ensure_database(mb: Metabase) -> int:
    details = {"host": os.getenv("SERVING_HOST", "postgres"), "port": 5432, "dbname": "serving",
               "user": "bi_reader", "password": os.getenv("BI_READER_PASSWORD", "bi_reader_pwd"), "ssl": False,
               "schema-filters-type": "inclusion", "schema-filters-patterns": "gold"}
    dbs = mb.call("GET", "/api/database")
    dbs = dbs["data"] if isinstance(dbs, dict) else dbs
    existing = next((d for d in dbs if d["name"] == DB_NAME), None)
    if existing:
        db_id = existing["id"]
        mb.call("PUT", f"/api/database/{db_id}", {"details": details})
    else:
        db_id = mb.call("POST", "/api/database", {"engine": "postgres", "name": DB_NAME, "details": details,
                                                  "is_full_sync": True})["id"]
        print(f"  base ajoutée : {DB_NAME} (bi_reader, schéma gold)")
    mb.call("POST", f"/api/database/{db_id}/sync_schema")
    for _ in range(60):  # la synchro est asynchrone : on attend que les tables gold soient visibles
        tables = mb.call("GET", f"/api/database/{db_id}/metadata").get("tables", [])
        if any(t["name"] == "kpi_daily" for t in tables):
            print(f"  {len(tables)} tables gold synchronisées")
            break
        time.sleep(2)
    else:
        print("  ATTENTION : tables gold pas encore visibles (Gold publié ? `make backfill`)")
    return db_id


def ensure_collection(mb: Metabase) -> int:
    for c in mb.call("GET", "/api/collection"):
        if c.get("name") == COLLECTION and not c.get("archived") and c.get("location") == "/":
            return c["id"]
    return mb.call("POST", "/api/collection", {"name": COLLECTION, "parent_id": None,
                                               "description": "Pilotage omnicanal NeoRetail (provisionné par "
                                                              "bi/setup_metabase.py)"})["id"]


def collection_items(mb: Metabase, coll_id: int, model: str) -> dict[str, int]:
    items = mb.call("GET", f"/api/collection/{coll_id}/items?models={model}")
    items = items["data"] if isinstance(items, dict) else items
    return {i["name"]: i["id"] for i in items}


def upsert_cards(mb: Metabase, db_id: int, coll_id: int) -> tuple[dict[str, int], int]:
    existing = collection_items(mb, coll_id, "card")
    ids, errors = {}, 0
    for key, c in CARDS.items():
        viz = {**c["viz"], "scalar.compact_primary_number": False} if c["display"] == "scalar" else c["viz"]
        body = {"name": c["name"], "description": c["description"], "display": c["display"],
                "collection_id": coll_id, "visualization_settings": viz,
                "dataset_query": {"type": "native", "database": db_id,
                                  "native": {"query": c["sql"], "template-tags": {}}}}
        if c["name"] in existing:
            ids[key] = existing[c["name"]]
            mb.call("PUT", f"/api/card/{ids[key]}", body)
        else:
            ids[key] = mb.call("POST", "/api/card", body)["id"]
        # contrôle : la requête doit s'exécuter sans erreur sur serving (bi_reader)
        res = mb.call("POST", f"/api/card/{ids[key]}/query")
        ok = res.get("status") == "completed"
        errors += not ok
        status = "OK" if ok else f"ERREUR {res.get('error')}"
        print(f"  [{status}] {c['name']} ({res.get('row_count', 0)} lignes)")
    managed = {c["name"] for c in CARDS.values()}
    for name, card_id in existing.items():
        if name not in managed:
            mb.call("PUT", f"/api/card/{card_id}", {"archived": True})
            print(f"  question archivée (plus gérée par le script) : {name}")
    return ids, errors


def upsert_dashboard(mb: Metabase, coll_id: int, card_ids: dict[str, int]) -> int:
    existing = collection_items(mb, coll_id, "dashboard")
    if DASHBOARD in existing:
        dash_id = existing[DASHBOARD]
    else:
        dash_id = mb.call("POST", "/api/dashboard", {
            "name": DASHBOARD, "collection_id": coll_id,
            "description": "5 KPI : CA par canal, panier moyen, taux de retour, conversion web, prévision vs réel."
        })["id"]
    dashcards = []
    for i, (key, row, col, w, h) in enumerate(LAYOUT):
        dc = {"id": -(i + 1), "row": row, "col": col, "size_x": w, "size_y": h, "parameter_mappings": []}
        if key == "__text__":
            dc.update(card_id=None, visualization_settings={
                "text": TEXT_INTRO, "virtual_card": {"name": None, "display": "text", "archived": False,
                                                     "visualization_settings": {}, "dataset_query": {}}})
        else:
            dc.update(card_id=card_ids[key], visualization_settings={})
        dashcards.append(dc)
    mb.call("PUT", f"/api/dashboard/{dash_id}", {"dashcards": dashcards, "width": "full"})
    return dash_id


def main() -> int:
    mb = Metabase(URL)
    print(f"Metabase : {URL}")
    mb.wait_ready()
    mb.login_or_setup()
    apply_french_settings(mb)
    db_id = ensure_database(mb)
    coll_id = ensure_collection(mb)
    card_ids, errors = upsert_cards(mb, db_id, coll_id)
    dash_id = upsert_dashboard(mb, coll_id, card_ids)
    print(f"\nDashboard « {DASHBOARD} » : {URL}/dashboard/{dash_id}")
    print(f"Connexion : {ADMIN_EMAIL} / {ADMIN_PASSWORD}")
    if errors:  # ex. forecast_demand absente tant que `make predict` n'a pas tourné
        print(f"{errors} question(s) en erreur : Gold publié ? (`make backfill`, `make predict`)")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
