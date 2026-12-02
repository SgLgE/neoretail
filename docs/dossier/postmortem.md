# NeoRetail — Post-mortem du projet

**Équipe** : Enzo Michon, Hadrien Lennon, Benoit Rousseau, Ahmed Sfaxi · **Encadrant** : Foued Derraz · **Date** : décembre 2026 · **Format** : *blameless*. On analyse les causes, pas les personnes.

**Résumé.** La plateforme est livrée et validée de bout en bout sur le pack complet : `make clean && make demo` passe en 19 min 42, avec 0 perte, 0 doublon et 12/12 contrats verts.

Le chemin a été moins linéaire. Quatre événements réels ont coûté du temps ou auraient pu fausser les résultats :

1. **Images MinIO retirées** de Docker Hub puis de quay.io : `make up` a échoué du jour au lendemain, sans aucune modification de notre part.
2. **Port 5000 occupé par AirPlay** sur macOS : MLflow était inaccessible, avec un message d'erreur trompeur.
3. **Incohérences massives du pack** : 99,99 % des retours portent sur un produit hors commande, 67 689 commandes n'ont aucune ligne, la demande n'a pas de saisonnalité.
4. **Incidents simulés A et B.** La répétition de l'incident B a révélé que la complétude mesurée sur l'historique **masquait** une livraison corrompue à 30 % (0,05 % de l'historique). La reprise a aussi buté sur le verrou DuckDB (un seul écrivain) quand deux tâches dbt ont tourné en parallèle.

## Les 3 risques majeurs

| Risque et ce que nous avons vécu | Impact · Proba. | Mitigation en place | À faire en production |
|---|---|---|---|
| **1. Environnement non reproductible** (dépendance externe qui disparaît, conflit de port, poste en veille). *Vécu* : images MinIO retirées de 2 registres ; port 5000 pris par AirPlay ; Mac en veille → backfill figé 54 min ; `python3` système sans dépendances. | **Élevé** (démo impossible) · **Élevée** (4 fois) | Image Chainguard + bucket créé par `aws-cli`. MLflow sur `5050`. `make demo` vérifie les prérequis et lance `caffeinate`. Variable `PYTHON`. CI qui reconstruit les images. Versions épinglées ; MinIO et aws-cli **par digest**, test CI anti-`latest`. | Miroir de registre. Répéter `make clean && make demo` la veille, et préparer un second poste prêt pour la démo. |
| **2. Données sources fausses publiées comme fiables** (livraison corrompue, défauts systémiques). *Vécu* : pack incohérent (retours, commandes vides, sessions, CDC) ; incident B : 257/841 ventes sur un magasin inconnu. | **Critique** (CA −30 % affiché) · **Moyenne** | Contrats GE bloquants, **complétude par jour traité**, quarantaine avec motif. `quality_checks` bloque la publication : Metabase garde la veille. 2 alertes critiques. Rejeu idempotent (`replaceWhere`). Warns pour les défauts connus (ADR 0005). | Contrats côté producteur (schema registry). Contrôle de volume vs J-7. Boucle de correction avec la source. Propriétaire par table. |
| **3. Panne d'un composant d'exécution** (consumer arrêté, verrou du warehouse mono-écrivain). *Vécu* : incident A, consumer KO pendant 60 k évts (SLO dispo 96,3 %) ; verrou DuckDB pendant la reprise de l'incident B. | **Moyen** (retard, sans perte) · **Moyenne** | At-least-once + dédoublonnage `event_id` en Silver. Rétention Kafka 7 j. `ConsumerDown` en ~1 min 30, rattrapage en 20 s. **Consumer crash-only + relance automatique** par Docker (testé : MinIO coupé, relance en ~1 min). `max_active_runs = 1`, retries avec backoff, runbook testé. | 2 consumers par groupe (relance sans interruption). Silver/Gold en Delta (multi-écrivains) ou entrepôt managé. Astreinte réelle derrière le webhook. |

*Échelles* — Impact : Critique = décision métier faussée, Élevé = plateforme indisponible, Moyen = retard sans perte. Probabilité : Élevée = survenu plusieurs fois, Moyenne = survenu une fois ou plausible.

## Ce que nous retenons

- **Mesurer au bon grain.** Un indicateur agrégé sur l'historique (complétude à 99,95 %) a masqué un incident de 30 % sur le jour. La qualité se mesure sur ce qui vient d'arriver.
- **Mettre une porte entre la qualité et la publication.** Un échec visible vaut mieux qu'un chiffre faux affiché : la séparation `quality_checks >> publish` a protégé le dashboard.
- **Tester la reprise, pas seulement la panne.** Les deux incidents ont été rejoués jusqu'au retour au vert, avec une vérification de bout en bout. C'est en rejouant que nous avons trouvé le piège du verrou DuckDB et la limite de la complétude globale.
- **Traiter l'infrastructure comme du code reproductible.** Une seule commande et zéro état manuel (Metabase et Grafana provisionnés par script) : c'est ce qui a permis d'absorber les ruptures externes en quelques minutes.

**Organisation.** Un propriétaire par périmètre (répartition retenue, § 1.4 du dossier). Les arbitrages sont tracés dans 8 ADR, et la CI (lint, tests, pipeline de bout en bout) doit rester verte. La base de code a été développée avec l'assistance d'une IA (Claude) ; elle a été validée par les tests, la CI et des runs complets dans Docker.
