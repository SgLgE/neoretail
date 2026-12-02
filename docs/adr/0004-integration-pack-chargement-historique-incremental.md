# ADR 0004 — Pack du prof : chargement historique unique + incrémental quotidien, HMAC sur customer_id

- **Statut :** accepté (déc. 2026)
- **Contexte :**
  - Le pack fourni remplace le générateur maison. Il donne **un fichier par source** couvrant
    2025-01-01 → 2026-08-31, aux lignes non triées, alors que le DAG travaille par jour (`{{ ds }}`).
  - Un backfill jour par jour représenterait ~600 runs Airflow, avec un `dbt build` à chaque run : trop lent
    pour un poste étudiant et pour la démo.
  - Le pack dit `customer_id` « pseudonymisé », mais c'est un identifiant stable. De plus, `customer_key`
    (C00000042 ↔ 42) permet de le retrouver.
  - Le consumer streaming hashait déjà `customer_id`, le batch non : les jointures web ↔ ventes étaient impossibles.
- **Décision :**
  - **Deux modes d'ingestion, idempotents tous les deux** (`src/neoretail/ingest.py`) :
    - `--history` (`make load-history`) lit chaque fichier une fois et **remplace** la table Bronze, partitionnée
      par date métier `_partition_date` (`order_ts`, `sale_ts`, `return_ts`, `posting_date`, `change_ts`).
      Les `order_items` prennent la date de leur commande.
    - Mode quotidien (DAG) : extrait les lignes du jour et réécrit **uniquement** cette partition (`replaceWhere`).
      Il sert à la démo de l'incrémental et de la reprise sur 2026-08-25..31 (`make backfill`).
  - Les référentiels (clients, produits, magasins) sont chargés en snapshot complet dans la partition du jour
    (`PACK_END_DATE` en mode historique). Silver lit le dernier snapshot.
  - Une date métier absente ou illisible donne la partition `unknown` : la ligne est conservée et visible par les
    contrôles qualité.
  - **RGPD :**
    - `customer_id` devient `customer_id_hash` (HMAC-SHA256 salé, la même fonction que le consumer) dans toutes les
      sources, dès Bronze ;
    - `email_pseudo`, `phone_pseudo` et `customer_key` sont supprimés (minimisation, aucun usage analytique).
  - Le générateur `scripts/generate_data.py` est supprimé. Les tests et la CI utilisent un échantillon cohérent
    versionné (`tests/fixtures/pack_sample`, produit par `scripts/make_pack_sample.py`).
- **Conséquences :**
  - (+) L'historique complet se charge en quelques minutes. La démo garde une vraie exécution quotidienne avec reprise.
  - (+) Les jointures clients sont cohérentes entre batch et streaming. Aucun identifiant client en clair dans le lake.
  - (−) Le mode quotidien relit le fichier complet pour en extraire un jour (~1 M lignes au maximum). C'est acceptable à
    cette volumétrie. En production, les fichiers arriveraient déjà découpés par jour.
  - (−) Changer `PSEUDO_SALT` impose de recharger tout le Bronze (hash différents).
- **Alternatives écartées :**
  - Découper le pack en fichiers journaliers puis faire un backfill complet : trop lent.
  - Garder `customer_id` en clair : identifiant stable et réversible via `customer_key`, et incohérent avec le streaming.
