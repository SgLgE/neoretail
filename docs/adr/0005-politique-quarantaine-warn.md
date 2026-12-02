# ADR 0005 — Anomalies du pack : quarantaine bloquante ou signalement (warn)

- **Statut :** accepté (déc. 2026)
- **Contexte :** le pack contient des incohérences volontaires. Sur le pack complet :

  | Anomalie | Volume |
  |---|---|
  | Retour dont le produit n'est pas dans la commande | 96 982 retours (99,99 %) |
  | Retour daté avant la commande | 48 324 retours (~50 %) |
  | Retour sur commande annulée | 3 009 retours |
  | Commande sans aucune ligne | 67 689 commandes, dont 55 517 « delivered » |
  | Lignes vendues sous le coût de revient (marge < 0) | ~0,8 % des lignes |

  Exclure toutes les lignes anormales ramènerait le taux de retour à presque zéro. Tout garder sans le signaler
  rendrait les KPI trompeurs.
- **Décision :** deux niveaux, implémentés en Silver (`dbt/models/intermediate/`).
  - **Bloquant** (`dq_issue` non nul) : la ligne est exclue de Gold et listée dans `silver.dq_quarantine`
    (table source, identifiant, date, motif). Cas concernés : clés invalides (commande, produit, magasin ou client
    inconnus), date illisible, quantité ou montant invalides, **retour sur commande annulée**.
  - **Warn** (colonne `is_*`) : la ligne est conservée en Gold et l'anomalie y est signalée. Ce sont des défauts
    connus de la source, documentés ici :
    - `fct_returns.is_product_not_in_order` ;
    - `fct_returns.is_return_before_order` ;
    - `fct_orders.has_no_lines` (montant nul, exclues du panier moyen).
  - Une marge négative est une situation métier possible et non une anomalie : le contrat de `kpi_daily` accepte un
    `margin_rate` dans [-1, 1].
  - `net_amount` est repris tel quel de la source. Il est calculé sur un prix plus précis que `unit_price`, d'où un
    écart d'au plus 0,04 € avec `qty × unit_price × (1 − remise)`. Le test dbt `assert_net_amount_consistent`
    tolère 0,05 €.
- **Conséquences :**
  - (+) Les KPI restent exploitables : taux de retour en ligne ≈ 3,3 % du CA.
  - (+) Chaque exclusion est traçable et rejouable : quand la source est corrigée, un rebuild réintègre les lignes.
  - (+) La complétude (SLO 3) se mesure avec `dq_quarantine`.
  - (−) Les retours en Gold restent partiellement incohérents. Le dashboard doit afficher la part des retours signalés,
    Les contrats de qualité suivent ces taux avec des règles `severity: warn` et une cible `mostly` de 95 %
    (`quality/contracts/fct_returns.yml`, `fct_orders.yml`) : visibles dans les data docs (suite `…__warn`) et dans
    le rapport, sans bloquer le pipeline.
- **Alternatives écartées :**
  - Tout mettre en quarantaine : le KPI taux de retour disparaît.
  - Corriger les données (par exemple réaffecter le produit retourné) : ce serait inventer de l'information.
