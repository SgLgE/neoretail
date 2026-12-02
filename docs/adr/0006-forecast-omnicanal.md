# ADR 0006 — Cas d'usage ML : forecast de demande omnicanal avec intervalle P10–P90

- **Statut :** accepté (déc. 2026)
- **Contexte :** les données du pack sont générées de façon uniforme. L'analyse a été faite sur le pack complet, de 2025-01-01 à 2026-08-31.
  - **Demande** : aucune saisonnalité ni tendance.
    - Le ratio max/min par jour de semaine vaut 1,005, et 1,016 par mois.
    - L'ANOVA sur le jour de semaine donne p = 0,96.
    - Les autocorrélations aux lags 1 et 7 sont proches de 0 (−0,015 et 0,007).
    - La tendance est de 0,3 % par an.
    - Le bruit par catégorie et par jour vaut CV ≈ 6 %.
  - **Churn** : aucun signal.
    - Le nombre de commandes par client suit une loi de Poisson : moyenne 5,0, variance 4,9.
    - La corrélation entre deux périodes successives vaut −0,02.
  - **Retours** : aucun signal non plus. Le taux de retour est identique pour tous les canaux (19,4 %).
  - Un modèle de churn ou de retours aurait donc une AUC d'environ 0,5.
- **Décision :** prévoir la demande en unités, par catégorie et par jour.
  - **Périmètre** : la demande est omnicanale, c'est-à-dire `fct_sales` (magasin) plus `fct_order_lines` hors commandes annulées.
  - **Modèles** : un `HistGradientBoostingRegressor` fortement régularisé (profondeur 2, au moins 200 lignes par feuille), plus deux modèles quantiles P10 et P90.
  - **Validation** : temporelle, sur les 28 derniers jours. Les baselines sont le naïf J-7 et la moyenne mobile sur 28 jours.
  - **Suivi MLflow** : on enregistre les paramètres, les métriques (MAPE globale et par catégorie, couverture et largeur de l'intervalle), les diagnostics de saisonnalité (`diagnostics_*`), les prévisions de test et les 3 modèles.
  - **Gate de promotion dans le registry** : les trois conditions doivent être vraies.
    - MAPE < 15 %.
    - MAPE inférieure à celle du naïf J-7.
    - MAPE au plus 0,5 point au-dessus de la meilleure baseline.
  - **Inférence batch** (DAG `neoretail_ml_daily`, `predict_batch.py --as-of ds`) :
    - prévision récursive de J+1 à J+7, avec P10 et P90 ;
    - écriture dans `gold.forecast_demand`, une origine par exécution, de façon idempotente ;
    - publication dans `serving` pour la BI.
  - `make predict` produit aussi une prévision d'origine 2026-08-24. Elle sert au graphique « prévision vs réel » sur la dernière semaine.
- **Résultats (Docker, pack complet) :**

  | | Naïf J-7 | Moyenne mobile 28 j | Modèle |
  |---|---|---|---|
  | MAPE test (28 j) | 6,89 % | 4,81 % | **4,79 %** |

  - Le gain mesurable est de −2,1 points de MAPE face au naïf J-7.
  - Sur le backtest du 25 au 31 août (prévision sur le réalisé), la MAPE vaut 4,6 % et 76 % des points tombent dans l'intervalle P10–P90.
- **Conséquences :**
  - (+) L'objectif « MAPE < 15 % » est atteint. Les diagnostics loggés expliquent pourquoi : sans saisonnalité, le meilleur prédicteur est le niveau moyen, et la MAPE est bornée par le bruit (~5 %).
  - (+) L'intervalle P10–P90 a une valeur métier : il permet de dimensionner un stock de sécurité.
  - (−) Le modèle ne fait pas mieux que la moyenne mobile. Sans régularisation, il sur-apprenait le bruit (MAPE 5,3 %). Le gate refuse un tel modèle.
  - (−) Sur des données réelles, avec saisonnalité, promotions et calendrier, les mêmes features et le même gate restent valables. Le gain attendu face aux baselines serait alors bien plus grand.
- **Alternatives écartées :**
  - Churn ou retours : aucun signal dans le pack, AUC ≈ 0,5.
  - Prévision par produit : 20 000 séries très creuses, donc une MAPE instable.
  - Prophet ou ARIMA : pas de saisonnalité à capter, et des dépendances lourdes.
