# Registre des activités de traitement (RGPD, article 30)

Registre de la plateforme data NeoRetail. NeoRetail est l'entreprise **fictive** du sujet : les données sont celles du
pack fourni par l'enseignant (aucune personne réelle). Le registre décrit ce que la plateforme fait **réellement** dans
le dépôt ; les écarts entre la cible et l'existant sont signalés comme tels (section 6).

Version : décembre 2026. Mise à jour : à chaque nouvelle source, nouvelle finalité ou modification de colonne
personnelle (avec un ADR si la décision est structurante).

## 1. Responsable de traitement et acteurs

| Rôle | Dans le projet |
|---|---|
| Responsable de traitement | NeoRetail (fictif) |
| Délégué à la protection des données (DPO) | Non désigné dans le cadre du projet académique |
| Mise en œuvre technique | Équipe data du projet (plateforme NeoRetail) |
| Sous-traitants | Aucun : plateforme hébergée en local (Docker Compose). En déploiement cloud, l'hébergeur deviendrait sous-traitant (contrat art. 28, région UE) |
| Transferts hors UE | Aucun |

## 2. Données personnelles traitées

Le pack ne contient **ni nom, ni adresse, ni date de naissance**. Les e-mails et téléphones y sont déjà pseudonymisés.

| Donnée | Sources du pack | Traitement par la plateforme | Où elle se trouve ensuite |
|---|---|---|---|
| `customer_id` | clients, commandes, ventes magasin, retours, CDC, clickstream | **Pseudonymisé à l'ingestion** (HMAC-SHA256 salé, `src/neoretail/pseudo.py`) en `customer_id_hash` ; colonne d'origine supprimée | Bronze, Silver, Gold (`dim_customer.customer_id_hash`) |
| `email_pseudo`, `phone_pseudo` | clients | **Supprimés** à l'ingestion (minimisation : aucun usage) | Nulle part |
| `customer_key` (clé source) | clients | **Supprimé** à l'ingestion | Nulle part |
| `region`, `segment`, `signup_date`, `consent_marketing`, `is_active` | clients, CDC | Conservés (attributs d'analyse) | `dim_customer` |
| `session_id`, `device`, `source`, `event_ts`, `product_id` | clickstream | Conservés au niveau événement en Bronze et Silver ; **agrégés** par jour × device × source en Gold | Bronze, Silver (`stg_clickstream`), Gold agrégé (`fct_web_funnel_daily`, sans identifiant) |

Les données pseudonymisées **restent des données personnelles** (la ré-identification est possible avec le sel HMAC,
conservé dans `.env` hors Git). Seules les tables Gold agrégées sans identifiant (`kpi_*`, `fct_web_funnel_daily`,
`forecast_demand`) sont anonymes.

## 3. Activités de traitement

### T1 — Pilotage des ventes omnicanales (BI)

| Rubrique | Contenu |
|---|---|
| Finalité | Suivre le CA, le panier moyen et le taux de retour par canal ; dashboard « NeoRetail — Pilotage » |
| Base légale | Intérêt légitime (art. 6.1.f) : pilotage de l'activité commerciale |
| Personnes concernées | Clients (100 000 dans le pack) |
| Données | `customer_id_hash`, région, segment, date d'inscription, consentement marketing, statut ; transactions (commandes, lignes, ventes magasin, retours) |
| Destinataires | Équipe data (Airflow, lakehouse) ; utilisateurs métier via Metabase, en lecture seule (`bi_reader`) sur le schéma `gold` de `serving` |
| Durée de conservation | Données clients : **3 ans après le dernier achat**, puis suppression (recommandation de la CNIL pour les clients). Transactions (pièces comptables) : **10 ans** (obligation légale de conservation). Agrégats sans donnée personnelle : sans limite |

### T2 — Analyse du parcours web (clickstream)

| Rubrique | Contenu |
|---|---|
| Finalité | Mesurer l'entonnoir web (vues produit → achat) et la conversion par device et par source de trafic |
| Base légale | Consentement aux traceurs (art. 82 de la loi Informatique et Libertés), recueilli par le site source ; hors périmètre de la plateforme |
| Personnes concernées | Visiteurs du site et de l'application (1 M d'événements dans le pack) |
| Données | `event_id`, `event_ts`, `session_id`, `customer_id_hash`, `event_type`, `product_id`, `device`, `source`, `latency_ms` |
| Destinataires | Équipe data ; utilisateurs métier via Metabase (agrégats uniquement) |
| Durée de conservation | Événements bruts (Bronze, Silver) : **13 mois**, alignés sur la durée de vie maximale des traceurs recommandée par la CNIL. Agrégats Gold : sans limite |

### T3 — Synchronisation du référentiel clients (CDC)

| Rubrique | Contenu |
|---|---|
| Finalité | Tenir à jour les attributs clients (région, segment, consentement) et prendre en compte les suppressions |
| Base légale | Exécution du contrat (art. 6.1.b) et obligation de respecter les droits des personnes |
| Données | `op` (U ou D), `customer_id_hash`, `change_ts`, nouvelles valeurs de région, segment et consentement |
| Durée de conservation | Identique à T1 |

### Hors champ : prévision de la demande (ML)

Le modèle de prévision (`ml/`) travaille sur des **unités vendues par catégorie et par jour**, sans aucune donnée
personnelle. Ce n'est pas un traitement de données personnelles.

## 4. Mesures de sécurité (art. 32)

| Mesure | Mise en œuvre vérifiable |
|---|---|
| Effacement (art. 17) | `src/neoretail/rgpd.py` (tâche `rgpd_erasure`), macro `dbt/macros/rgpd.sql`, test dbt `assert_rgpd_erasure_applied`, `tests/test_rgpd.py` |
| Pseudonymisation dès l'ingestion | `src/neoretail/pseudo.py`, appelé par `ingest.py` (batch) et `streaming/consumer.py` ; testé (`tests/test_pseudo.py`) |
| Minimisation | Colonnes supprimées à l'ingestion (`drop_cols` dans `ingest.py`) |
| Interdiction des PII en Gold | `forbidden_columns` des contrats (`quality/contracts/*.yml`) : la qualité échoue et la publication est bloquée |
| Moindre privilège | Rôle Postgres `bi_reader` : SELECT seul sur `gold` (`infra/postgres/init.sql`) |
| Secrets | Mots de passe et sel HMAC dans `.env`, exclu de Git |
| Traçabilité | Journal Delta (écritures horodatées), logs Airflow par tâche, runs MLflow, journal des alertes |
| Cloisonnement | Réseau Docker dédié ; seuls les ports des interfaces sont exposés sur le poste |

## 5. Droits des personnes

| Droit | Prise en charge |
|---|---|
| Information | Assurée par les systèmes sources (site, caisses), hors plateforme |
| Accès, rectification | Sur le référentiel source ; la correction arrive par le CDC et le snapshot quotidien du référentiel |
| Opposition au marketing | `consent_marketing` exposé dans `dim_customer`, pour exclure les clients qui ont refusé |
| Effacement (art. 17) | Les suppressions arrivent par le CDC (986 `op = D` dans le pack, 985 clients). Elles sont appliquées à chaque run du DAG (tâche `rgpd_erasure`, `src/neoretail/rgpd.py`) : client retiré du référentiel, mises à jour CDC supprimées (trace `op = D` gardée sans attributs, comme liste d'opposition), transactions conservées mais anonymisées, anciennes versions des fichiers supprimées (`VACUUM`). Silver applique aussi l'effacement (macro dbt `forget_erased`) et le test dbt `assert_rgpd_erasure_applied` le vérifie. Effacement physique immédiat, sauf clickstream : sous 24 h (rétention d'une heure, écriture concurrente du consumer) |

## 6. Écarts identifiés et plan d'action

| Écart | Risque | Action prévue |
|---|---|---|
| Le fichier source du pack (hors plateforme) contient toujours les clients effacés | Réintroduction à chaque ingestion | Déjà compensé : la purge passe après chaque ingestion ; en production, l'effacement doit aussi être fait dans le système source |
| Le journal Delta (`_delta_log`) garde des statistiques min/max sur `customer_id_hash` des anciens fichiers jusqu'à son nettoyage (30 jours par défaut) | Trace résiduelle d'un identifiant pseudonymisé | Réduire `delta.logRetentionDuration` sur les tables concernées |
| Les durées de conservation ne sont pas appliquées automatiquement | Conservation excessive | Tâche Airflow mensuelle de purge par partition (`_partition_date`), avec un rapport du nombre de lignes supprimées |
| Rotation du sel HMAC non outillée | Ré-identification si le sel fuit | Procédure de rotation : recalcul des `customer_id_hash` sur toutes les couches, coffre de secrets en production |
