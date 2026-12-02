# Dictionnaire de données — NeoRetail

> **Fichier généré** par `scripts/gen_data_dictionary.py` (ne pas éditer à la main).
> Sources : descriptions dbt (`dbt/models/**/_*.yml`), contrats (`quality/contracts/`),
> ingestion (`src/neoretail/ingest.py`).
> Catalogue interactif et lineage : dbt docs, servi avec les data docs Great Expectations (`make docs`).

Conventions : montants en euros (EUR), nets de remise.
Clés de substitution `*_key` = md5 de la clé naturelle.
Dates clés `date_key` = AAAAMMJJ. Colonnes techniques `_partition_date`, `_ingested_at`, `_source`,
`_kafka_*` : traçabilité (lineage) Bronze.

## 1. Sources (pack) → Bronze

Bronze = données brutes en texte, Delta Lake sur MinIO, une table par source. RGPD : minimisation et
pseudonymisation **dès l'ingestion** (HMAC-SHA256 salé, même fonction en batch et en streaming).

| Table Bronze | Fichier du pack | Partition `_partition_date` | Pseudonymisé (→ `_hash`) | Supprimé |
|---|---|---|---|---|
| `customers` | `raw/customers/customers.csv.gz` | snapshot du jour (référentiel) | customer_id | customer_key, email_pseudo, phone_pseudo |
| `products` | `raw/products/products.csv.gz` | snapshot du jour (référentiel) | — | — |
| `stores` | `raw/stores/stores.csv.gz` | snapshot du jour (référentiel) | — | — |
| `orders` | `raw/orders/orders.csv.gz` | date de `order_ts` | customer_id | — |
| `order_items` | `raw/orders/order_items.csv.gz` | date de `order_ts` de `orders` | — | — |
| `pos_sales` | `raw/pos/pos_sales.csv.gz` | date de `sale_ts` | customer_id | — |
| `returns` | `raw/returns/returns.csv.gz` | date de `return_ts` | — | — |
| `gl_entries` | `raw/erp/gl_entries.csv.gz` | date de `posting_date` | — | — |
| `customer_updates` | `cdc/customer_updates.jsonl.gz` | date de `change_ts` | customer_id | — |
| `clickstream` | `stream/clickstream.jsonl.gz` via Kafka (rejeu) | `event_date` | customer_id | — |

## 2. Silver (dbt : `stg_*` typage / dédoublonnage, `int_*` règles qualité)

| Modèle | Description |
|---|---|
| `dq_quarantine` | Lignes exclues de Gold pour anomalie bloquante, avec leur motif (source_table, record_id). |
| `int_order_lines` | Lignes de commande + en-tête + coût produit + règles bloquantes (dq_issue). |
| `int_orders` | Commandes avec agrégat de leurs lignes valides ; has_no_lines = défaut connu (warn). |
| `int_pos_sales_checked` | Ventes magasin + coût produit + règles bloquantes (dq_issue). |
| `int_returns_checked` | Retours contrôlés (politique quarantaine / warn de l'ADR 0005). |
| `stg_clickstream` | Événements web dédoublonnés par event_id. |
| `stg_customer_updates` | CDC clients (U/D) typé ; base du futur SCD2 de dim_customer. |
| `stg_customers` | Clients pseudonymisés (dernier snapshot). |
| `stg_gl_entries` | Écritures comptables ERP typées (défaut connu : toutes datées du 2025-01-01). |
| `stg_order_items` | Lignes de commande typées, 1 ligne par order_item_id ; net_amount repris de la source. |
| `stg_orders` | En-têtes de commandes en ligne, 1 ligne par order_id. |
| `stg_pos_sales` | Ventes POS typées, 1 ligne par sale_id (dédoublonnées). |
| `stg_products` | Produits typés, version courante du dernier snapshot (1 ligne par product_id). |
| `stg_returns` | Retours typés, 1 ligne par return_id. |
| `stg_stores` | Magasins typés (dernier snapshot). |

## 3. Gold (schéma en étoile + semantic layer)

| Table | Grain / description | Propriétaire | Consommateurs | PII |
|---|---|---|---|---|
| [`dim_channel`](#dim_channel) | Canal de vente (Type 0, statique). Grain : 1 canal. | equipe-data@neoretail.local | bi.dashboard_ventes | False |
| [`dim_customer`](#dim_customer) | Client pseudonymisé (SCD1, dernier snapshot). Grain : 1 client + membre UNKNOWN pour les ventes magasin anonymes et les transactions des clients effacés (RGPD, CDC op = D). Clients effacés exclus. Aucune donnée directement identifiante. | equipe-data@neoretail.local | bi.dashboard_ventes | pseudonymized |
| [`dim_date`](#dim_date) | Calendrier (Type 0). Grain : 1 jour, 2025-01-01 → 2027-12-31. Hiérarchie jour → semaine → mois → trimestre → année. | equipe-data@neoretail.local | bi, ml.demand_forecast | False |
| [`dim_product`](#dim_product) | Produit (SCD1, version courante). Grain : 1 produit. Hiérarchie produit → sous-catégorie → catégorie. | equipe-data@neoretail.local | bi.dashboard_ventes, ml.demand_forecast | False |
| [`dim_store`](#dim_store) | Magasin (SCD1). Grain : 1 magasin. | equipe-data@neoretail.local | bi.dashboard_ventes | False |
| [`fct_order_lines`](#fct_order_lines) | Lignes de commandes en ligne (web, mobile, marketplace). Grain : 1 ligne de commande (order_item_id). Commandes annulées incluses (is_cancelled). | equipe-data@neoretail.local | bi.dashboard_ventes, ml.demand_forecast | False |
| [`fct_orders`](#fct_orders) | Commandes en ligne. Grain : 1 commande (order_id). Base du panier moyen. has_no_lines = défaut connu du pack (warn). | equipe-data@neoretail.local | bi.dashboard_ventes | False |
| [`fct_returns`](#fct_returns) | Retours de commandes en ligne. Grain : 1 retour (return_id). Anomalies bloquantes en quarantaine ; défauts connus conservés et signalés (ADR 0005). | equipe-data@neoretail.local | bi.dashboard_ventes | False |
| [`fct_sales`](#fct_sales) | Ventes magasin (POS). Grain : 1 ligne de vente (sale_id). Lignes en quarantaine exclues. Pas de ticket ni de moyen de paiement dans le pack. | equipe-data@neoretail.local | bi.dashboard_ventes, ml.demand_forecast | False |
| [`fct_web_funnel_daily`](#fct_web_funnel_daily) | Entonnoir de conversion web. Grain : jour × appareil × source de trafic. Compteurs additifs (sauf n_visitors). Remplace un grain session : les sessions du pack sont incohérentes. | equipe-data@neoretail.local | bi.dashboard_conversion | False |
| [`kpi_channel_daily`](#kpi_channel_daily) | KPIs par jour et par canal, prêts pour Metabase. Grain : jour × canal. CA hors commandes annulées et sans lignes. | equipe-data@neoretail.local | bi.dashboard_ventes | False |
| [`kpi_daily`](#kpi_daily) | KPIs quotidiens du dashboard de direction. Grain : 1 jour. | equipe-data@neoretail.local | bi.dashboard_direction | False |

### dim_channel

Canal de vente (Type 0, statique). Grain : 1 canal.

Contrat `quality/contracts/dim_channel.yml` v1.0.0.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `channel_key` | VARCHAR | Clé de substitution = md5(channel). | not_null, unique | non nul, unique |
| `channel` | VARCHAR | Code canal : store, web, mobile, marketplace. |  | non nul, unique, ∈ {store, web, mobile, marketplace} |
| `channel_label` | VARCHAR | Libellé affiché dans la BI. |  |  |
| `channel_group` | VARCHAR | physique (magasin) ou digital (web, mobile, marketplace). |  | non nul, ∈ {physique, digital} |
| `is_own_channel` | BOOLEAN | Canal propre à l'enseigne (faux pour la marketplace). |  |  |

### dim_customer

Client pseudonymisé (SCD1, dernier snapshot). Grain : 1 client + membre UNKNOWN pour les ventes magasin anonymes et les transactions des clients effacés (RGPD, CDC op = D). Clients effacés exclus. Aucune donnée directement identifiante.

Contrat `quality/contracts/dim_customer.yml` v2.0.0.

Colonnes interdites (RGPD) : customer_id, email, phone, email_pseudo, phone_pseudo, first_name, last_name, birth_date.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `customer_key` | VARCHAR | Clé de substitution = md5(customer_id_hash). | not_null, unique | non nul, unique |
| `customer_id_hash` | VARCHAR | Identifiant client pseudonymisé (HMAC-SHA256 salé, dès Bronze) ; 'UNKNOWN' pour le membre inconnu. PII pseudonymisée. |  | non nul, unique, regex `^([0-9a-f]{64}|UNKNOWN)$` |
| `region` | VARCHAR | Région du client. NULL pour ~100 clients (défaut voulu du pack, règle warn). |  | ∈ {IDF, Nord, Est, Ouest, Sud-Est, Sud-Ouest, Centre, International} ; **warn** non nul, ≥ 99.5% des lignes |
| `segment` | VARCHAR | Segment marketing : Standard, Premium, Etudiant, Entreprise (Inconnu pour UNKNOWN). |  | non nul, ∈ {Standard, Premium, Etudiant, Entreprise, Inconnu} |
| `signup_date` | DATE | Date d'inscription. |  |  |
| `consent_marketing` | BOOLEAN | Consentement aux communications marketing (base légale RGPD). |  |  |
| `is_active` | BOOLEAN | Client actif dans le référentiel. |  |  |

### dim_date

Calendrier (Type 0). Grain : 1 jour, 2025-01-01 → 2027-12-31. Hiérarchie jour → semaine → mois → trimestre → année.

Contrat `quality/contracts/dim_date.yml` v1.0.0.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `date_key` | INTEGER | Clé date AAAAMMJJ (entier), clé étrangère des faits. | not_null, unique | non nul, unique |
| `date_day` | DATE | Date du jour. |  |  |
| `day_of_week` | BIGINT | Jour ISO de la semaine (1 = lundi … 7 = dimanche). |  | non nul, [1 ; 7] |
| `day_name` | VARCHAR | Nom du jour (anglais). |  |  |
| `is_weekend` | BOOLEAN | Samedi ou dimanche. |  |  |
| `iso_week` | BIGINT | Numéro de semaine ISO. |  |  |
| `month` | BIGINT | Mois (1-12). |  |  |
| `year_month` | VARCHAR | Mois au format AAAA-MM. |  |  |
| `quarter` | BIGINT | Trimestre (1-4). |  | non nul, [1 ; 4] |
| `year` | BIGINT | Année. |  |  |

### dim_product

Produit (SCD1, version courante). Grain : 1 produit. Hiérarchie produit → sous-catégorie → catégorie.

Contrat `quality/contracts/dim_product.yml` v2.0.0.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `product_key` | VARCHAR | Clé de substitution = md5(product_id). | not_null, unique | non nul, unique |
| `product_id` | VARCHAR | Identifiant produit (P + 7 chiffres). |  | non nul, unique, regex `^P[0-9]{7}$` |
| `sku` | VARCHAR | Référence article (SKU). |  |  |
| `brand` | VARCHAR | Marque. |  |  |
| `subcategory` | VARCHAR | Sous-catégorie (A à D). |  | non nul |
| `category` | VARCHAR | Catégorie : Beauty, Electronics, Fashion, Grocery, Home, Sports. |  | non nul, ∈ {Beauty, Electronics, Fashion, Grocery, Home, Sports} |
| `list_price` | DECIMAL(12,2) | Prix catalogue (EUR). |  | non nul, [0 ; ] |
| `unit_cost` | DECIMAL(12,2) | Coût de revient unitaire (EUR) |  | non nul, [0 ; ] |
| `vat_rate` | DECIMAL(5,4) | Taux de TVA (ex. 0.2). |  |  |
| `is_active` | BOOLEAN | Produit actif au catalogue. |  |  |

### dim_store

Magasin (SCD1). Grain : 1 magasin.

Contrat `quality/contracts/dim_store.yml` v2.0.0.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `store_key` | VARCHAR | Clé de substitution = md5(store_id). | not_null, unique | non nul, unique |
| `store_id` | VARCHAR | Identifiant magasin (S + 4 chiffres). |  | non nul, unique, regex `^S[0-9]{4}$` |
| `city` | VARCHAR | Ville. |  | non nul |
| `format` | VARCHAR | Format : hyper, super, proximity, outlet. |  | non nul, ∈ {hyper, super, proximity, outlet} |
| `is_active` | BOOLEAN | Magasin ouvert. |  |  |

### fct_order_lines

Lignes de commandes en ligne (web, mobile, marketplace). Grain : 1 ligne de commande (order_item_id). Commandes annulées incluses (is_cancelled).

Contrat `quality/contracts/fct_order_lines.yml` v1.0.0. Fraîcheur : `order_ts` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `order_item_id` | BIGINT | Identifiant de la ligne de commande. | not_null, unique | non nul, unique |
| `order_id` | VARCHAR | Commande → fct_orders. | FK | non nul |
| `date_key` | INTEGER | Jour de la commande → dim_date. | FK, not_null | non nul |
| `product_key` | VARCHAR | Produit → dim_product. | FK | non nul |
| `customer_key` | VARCHAR | Client → dim_customer (membre UNKNOWN si client effacé, RGPD). | FK | non nul |
| `channel_key` | VARCHAR | Canal → dim_channel. | FK |  |
| `channel` | VARCHAR | Canal de la commande (web, mobile, marketplace), dénormalisé. |  | non nul, ∈ {web, mobile, marketplace} |
| `status` | VARCHAR | Statut de la commande : paid, shipped, delivered, cancelled. |  | non nul, ∈ {paid, shipped, delivered, cancelled} |
| `is_cancelled` | BOOLEAN | Commande annulée (exclue du CA dans les KPI). |  |  |
| `payment_method` | VARCHAR | Moyen de paiement : card, wallet, transfer, gift_card. |  |  |
| `promo_code` | VARCHAR | Code promo utilisé (NULL si aucun). |  |  |
| `order_ts` | TIMESTAMP | Horodatage de la commande. |  |  |
| `quantity` | INTEGER | Quantité commandée. |  | non nul, [1 ; 100] |
| `unit_price` | DECIMAL(12,2) | Prix unitaire (EUR). |  | non nul, [0 ; ] |
| `discount_rate` | DECIMAL(12,2) | Taux de remise. |  |  |
| `gross_amount` | DECIMAL(18,2) | quantity × unit_price (EUR). |  |  |
| `discount_amount` | DECIMAL(19,2) | gross_amount − net_amount (EUR). |  |  |
| `net_amount` | DECIMAL(12,2) | Montant net de la ligne (EUR |  | non nul, [0 ; ] |
| `cost_amount` | DECIMAL(18,2) | quantity × unit_cost (EUR). |  |  |
| `margin_amount` | DECIMAL(19,2) | net_amount − cost_amount (EUR). |  |  |

### fct_orders

Commandes en ligne. Grain : 1 commande (order_id). Base du panier moyen. has_no_lines = défaut connu du pack (warn).

Contrat `quality/contracts/fct_orders.yml` v1.0.0. Fraîcheur : `order_ts` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `order_id` | VARCHAR | Identifiant de commande (O + 10 chiffres). | not_null, unique | non nul, unique, regex `^O[0-9]{10}$` |
| `date_key` | INTEGER | Jour de la commande → dim_date. | FK, not_null | non nul |
| `customer_key` | VARCHAR | Client → dim_customer (membre UNKNOWN si client effacé, RGPD). | FK | non nul |
| `channel_key` | VARCHAR | Canal → dim_channel. | FK |  |
| `channel` | VARCHAR | Canal (web, mobile, marketplace). |  | non nul, ∈ {web, mobile, marketplace} |
| `status` | VARCHAR | Statut : paid, shipped, delivered, cancelled. |  | non nul, ∈ {paid, shipped, delivered, cancelled} |
| `is_cancelled` | BOOLEAN | Commande annulée. |  |  |
| `payment_method` | VARCHAR | Moyen de paiement. |  | non nul, ∈ {card, wallet, transfer, gift_card} |
| `promo_code` | VARCHAR | Code promo (NULL si aucun). |  |  |
| `order_ts` | TIMESTAMP | Horodatage de la commande. |  |  |
| `n_lines` | BIGINT | Nombre de lignes valides. |  | non nul, [0 ; ] |
| `has_no_lines` | BOOLEAN | Commande sans aucune ligne (13,5 % du pack, dont des 'delivered') : montant nul, exclue du panier moyen. WARN. |  | **warn** non nul, ∈ {False}, ≥ 95.0% des lignes |
| `units` | HUGEINT | Unités commandées. |  |  |
| `gross_amount` | DECIMAL(38,2) | Montant brut (EUR). |  |  |
| `net_amount` | DECIMAL(38,2) | Montant net (EUR) |  | non nul, [0 ; ] |
| `cost_amount` | DECIMAL(38,2) | Coût (EUR). |  |  |
| `margin_amount` | DECIMAL(38,2) | Marge (EUR). |  |  |

### fct_returns

Retours de commandes en ligne. Grain : 1 retour (return_id). Anomalies bloquantes en quarantaine ; défauts connus conservés et signalés (ADR 0005).

Contrat `quality/contracts/fct_returns.yml` v2.0.0. Fraîcheur : `return_ts` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `return_id` | VARCHAR | Identifiant du retour. | not_null, unique | non nul, unique |
| `order_id` | VARCHAR | Commande retournée → fct_orders. | FK | non nul |
| `date_key` | INTEGER | Jour du retour → dim_date. | FK, not_null | non nul |
| `order_date_key` | INTEGER | Jour de la commande d'origine (AAAAMMJJ). |  |  |
| `product_key` | VARCHAR | Produit retourné → dim_product. | FK | non nul |
| `customer_key` | VARCHAR | Client de la commande → dim_customer (membre UNKNOWN si client effacé, RGPD). | FK |  |
| `channel_key` | VARCHAR | Canal de la commande → dim_channel. | FK |  |
| `channel` | VARCHAR | Canal de la commande. |  |  |
| `reason` | VARCHAR | Motif : damaged, late, not_as_expected, other, size_issue, wrong_item. |  | non nul, ∈ {damaged, late, not_as_expected, other, size_issue, wrong_item} |
| `return_ts` | TIMESTAMP | Horodatage du retour. |  |  |
| `return_qty` | INTEGER | Quantité retournée (1-3). |  | non nul, [1 ; ] |
| `return_amount` | DECIMAL(12,2) | Montant remboursé (EUR). |  | non nul, [0 ; ] |
| `is_product_not_in_order` | BOOLEAN | Produit retourné absent de la commande (99,99 % du pack). WARN, défaut connu. |  | **warn** non nul, ∈ {False}, ≥ 95.0% des lignes |
| `is_return_before_order` | BOOLEAN | Retour daté avant la commande (~50 % du pack). WARN, défaut connu. |  | **warn** non nul, ∈ {False}, ≥ 95.0% des lignes |

### fct_sales

Ventes magasin (POS). Grain : 1 ligne de vente (sale_id). Lignes en quarantaine exclues. Pas de ticket ni de moyen de paiement dans le pack.

Contrat `quality/contracts/fct_sales.yml` v2.0.0. Fraîcheur : `sold_at` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `sale_id` | VARCHAR | Identifiant de la ligne de vente. | not_null, unique | non nul, unique |
| `date_key` | INTEGER | Jour de la vente → dim_date. | FK, not_null | non nul |
| `product_key` | VARCHAR | Produit vendu → dim_product. | FK | non nul |
| `store_key` | VARCHAR | Magasin → dim_store. | FK | non nul |
| `customer_key` | VARCHAR | Client → dim_customer (membre UNKNOWN si vente anonyme, ~28 %, ou client effacé). | FK | non nul |
| `channel_key` | VARCHAR | Canal (toujours 'store') → dim_channel. | FK | non nul |
| `sold_at` | TIMESTAMP | Horodatage de la vente. |  |  |
| `quantity` | INTEGER | Quantité vendue. | not_null | non nul, [1 ; 100] |
| `unit_price` | DECIMAL(12,2) | Prix unitaire affiché (EUR |  | non nul, [0 ; ] |
| `discount_rate` | DECIMAL(12,2) | Taux de remise (0 à 0.2). |  | non nul, [0 ; 1] |
| `gross_amount` | DECIMAL(18,2) | Montant brut = quantity × unit_price (EUR). |  |  |
| `discount_amount` | DECIMAL(19,2) | Remise = gross_amount − net_amount (EUR). |  |  |
| `net_amount` | DECIMAL(12,2) | Montant net de la source (EUR) ; écart ≤ 0,05 € avec qty × prix × (1 − remise). |  | non nul, [0 ; ] |
| `cost_amount` | DECIMAL(18,2) | Coût = quantity × unit_cost (EUR). |  |  |
| `margin_amount` | DECIMAL(19,2) | Marge = net_amount − cost_amount (EUR), négative sur ~0,8 % des lignes. |  |  |

### fct_web_funnel_daily

Entonnoir de conversion web. Grain : jour × appareil × source de trafic. Compteurs additifs (sauf n_visitors). Remplace un grain session : les sessions du pack sont incohérentes.

Contrat `quality/contracts/fct_web_funnel_daily.yml` v1.0.0. Fraîcheur : `event_date` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `funnel_key` | VARCHAR | Clé technique = md5(jour\|appareil\|source). | not_null, unique | non nul, unique |
| `date_key` | INTEGER | Jour des événements → dim_date. | FK, not_null | non nul |
| `event_date` | DATE | Jour des événements. |  |  |
| `device` | VARCHAR | Appareil : mobile, desktop, tablet. |  | non nul, ∈ {mobile, desktop, tablet} |
| `traffic_source` | VARCHAR | Source d'acquisition : direct, seo, ads, social, email. |  | non nul, ∈ {direct, seo, ads, social, email} |
| `n_events` | BIGINT | Nombre d'événements. |  | non nul, [1 ; ] |
| `n_visitors` | BIGINT | Clients distincts (NON additif entre lignes). |  |  |
| `n_page_views` | BIGINT | Événements page_view. |  |  |
| `n_searches` | BIGINT | Événements search. |  |  |
| `n_product_views` | BIGINT | Événements product_view. |  |  |
| `n_add_to_cart` | BIGINT | Événements add_to_cart. |  |  |
| `n_checkouts` | BIGINT | Événements checkout. |  |  |
| `n_purchases` | BIGINT | Événements purchase. |  |  |
| `avg_latency_ms` | DOUBLE | Latence moyenne de page côté client (ms). |  |  |

### kpi_channel_daily

KPIs par jour et par canal, prêts pour Metabase. Grain : jour × canal. CA hors commandes annulées et sans lignes.

Contrat `quality/contracts/kpi_channel_daily.yml` v1.0.0. Fraîcheur : `date_day` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `date_day` | DATE | Jour. |  | non nul |
| `date_key` | INTEGER | Clé date AAAAMMJJ. |  |  |
| `channel_key` | VARCHAR | Clé canal → dim_channel. |  |  |
| `channel` | VARCHAR | Canal : store, web, mobile, marketplace. |  | non nul, ∈ {store, web, mobile, marketplace} |
| `channel_group` | VARCHAR | physique ou digital. |  |  |
| `revenue` | DECIMAL(38,2) | CA net (EUR). |  | non nul, [0 ; ] |
| `margin` | DECIMAL(38,2) | Marge (EUR). |  |  |
| `margin_rate` | DOUBLE | Taux de marge = margin / revenue. |  |  |
| `units_sold` | HUGEINT | Unités vendues. |  |  |
| `n_transactions` | BIGINT | Transactions : lignes de vente en magasin (pas de ticket), commandes en ligne. |  | non nul, [0 ; ] |
| `avg_basket` | DOUBLE | Panier moyen = revenue / n_transactions (EUR). |  | [0 ; ] |
| `n_returns` | BIGINT | Retours du jour rattachés au canal de la commande. |  |  |
| `returns_amount` | DECIMAL(38,2) | Montant remboursé (EUR). |  |  |
| `return_rate` | DOUBLE | Taux de retour = returns_amount / revenue (NULL en magasin : pas de retours magasin dans le pack). |  |  |

Tests de table : unique_combination.

### kpi_daily

KPIs quotidiens du dashboard de direction. Grain : 1 jour.

Contrat `quality/contracts/kpi_daily.yml` v2.0.0. Fraîcheur : `date_day` ≥ jour traité − 0 j.

| Colonne | Type | Description | Tests dbt | Règles du contrat |
|---|---|---|---|---|
| `date_day` | DATE | Jour. | not_null, unique | non nul, unique |
| `date_key` | INTEGER | Clé date AAAAMMJJ. |  |  |
| `revenue` | DECIMAL(38,2) | CA net total (EUR). |  | non nul, [0 ; ] |
| `revenue_store` | DECIMAL(38,2) | CA magasin (EUR). |  | non nul, [0 ; ] |
| `revenue_web` | DECIMAL(38,2) | CA site web (EUR). |  |  |
| `revenue_mobile` | DECIMAL(38,2) | CA application mobile (EUR). |  |  |
| `revenue_marketplace` | DECIMAL(38,2) | CA marketplace (EUR). |  |  |
| `revenue_online` | DECIMAL(38,2) | CA en ligne = web + mobile + marketplace (EUR). |  | non nul, [0 ; ] |
| `margin` | DECIMAL(38,2) | Marge totale (EUR). |  |  |
| `margin_rate` | DOUBLE | Taux de marge (peut être < 0 un jour de très faible activité). |  | [-1 ; 1] ; **warn** [0.2 ; 0.6], ≥ 99.0% des lignes |
| `units_sold` | HUGEINT | Unités vendues. |  |  |
| `n_store_sales` | HUGEINT | Lignes de vente magasin. |  |  |
| `n_online_orders` | HUGEINT | Commandes en ligne (non annulées |  |  |
| `avg_basket_online` | DOUBLE | Panier moyen en ligne = revenue_online / n_online_orders (EUR). |  | [0 ; ] |
| `n_returns` | HUGEINT | Nombre de retours. |  |  |
| `returns_amount` | DECIMAL(38,2) | Montant remboursé (EUR). |  |  |
| `return_rate` | DOUBLE | Taux de retour = returns_amount / revenue_online. |  | [0 ; ] ; **warn** [0 ; 0.2] |
| `web_product_views` | HUGEINT | Vues produit (clickstream). |  |  |
| `web_purchases` | HUGEINT | Achats (clickstream). |  |  |
| `conversion_rate` | DOUBLE | Conversion web = web_purchases / web_product_views (événements, pas sessions). |  | [0 ; 1] ; **warn** [0.05 ; 0.6] |
