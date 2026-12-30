# Partie P4 : modèle MLflow, scoring Cloud, Prometheus et Grafana

## 1. Chaîne P4

```text
gold_features_train -> 06_train_lightgbm (MLflow, registre Unity Catalog, alias champion)
gold_features       -> 07_score_live (risque + 3 raisons SHAP + dérive) -> predictions_live + landing/predictions/
landing/predictions -> recevoir-predictions -> TimescaleDB -> Grafana
TimescaleDB         -> exporteur-metriques -> Prometheus
```

## 2. Notebooks Databricks

1. Importer `databricks/06_train_lightgbm.py` et `databricks/07_score_live.py` comme notebooks source (Serverless).
2. `06_train_lightgbm` : régression logistique et LightGBM, séparation par hôpital (A → B et B → A), validation par
   patient. Il enregistre `workspace.sepsiswatch.sepsis_lgbm` et **peut déplacer l'alias `champion`** : le lancer
   seulement en connaissance de cause.
3. `07_score_live` : score les heures pas encore scorées, écrit `predictions_live` et un fichier JSONL dans
   `/Volumes/workspace/sepsiswatch/landing/predictions/`.
4. Le job `sepsiswatch_cycle` exécute `07_score_live` dans la tâche `Score_Live`, après `Gold`. La tâche désigne le
   notebook **par son nom** : après un nouvel import, vérifier que Databricks n'a pas ajouté une date au nom.

## 3. Supervision locale

Variables attendues dans `.env` (jamais commité) : `DATABRICKS_HOST`, `DATABRICKS_TOKEN` (portée `files` suffisante),
`TIMESCALE_USER`, `TIMESCALE_PASSWORD`, `TIMESCALE_DB`, et au choix `GRAFANA_USER`, `GRAFANA_PASSWORD`.

```powershell
docker compose up -d --build timescaledb recevoir-predictions exporteur-metriques prometheus grafana
docker compose logs -f recevoir-predictions
```

- Grafana : http://localhost:3000 (changer le mot de passe par défaut hors démonstration locale)
  - *SepsisWatch - Vue Soignants* : lits, NEWS2, risque Edge et Cloud, raisons SHAP, alarmes.
  - *SepsisWatch - Technique & MLOps* : disponibilité, débit, latence, complétude, dérive des scores.
- Prometheus : http://localhost:9090

## 4. Alarmes Cloud

`outils/alarmes_cloud.sql` crée la vue `alarmes_cloud` (au démarrage de `recevoir-predictions`), avec les mêmes règles
que les passerelles (`priorite` et `decider_alerte`, réglages par défaut).

| Couleur | Condition |
|---|---|
| Rouge | NEWS2 >= 7 et alerte du modèle |
| Orange | NEWS2 >= 7 seul |
| Jaune | alerte du modèle seule |

Alarme à l'apparition ou à l'aggravation, rappel toutes les 6 heures, fin après 3 heures calmes. La couleur reste au
niveau le plus haut jusqu'à la fin de l'alarme.

## 5. Résultats (exécutions MLflow sur Databricks)

| Test | Modèle | AUROC | AUPRC | Brier | Utilité PhysioNet | Précision/h | F1/h | Rappel patient | Fausses alertes patient |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → B | Régression logistique | 0.733 | 0.056 | 0.1401 | 0.216 | 0.053 | 0.094 | 0.627 | 0.281 |
| A → B | **LightGBM** | **0.765** | **0.070** | **0.0138** | **0.291** | **0.071** | **0.122** | 0.612 | **0.182** |
| B → A | Régression logistique | 0.705 | 0.059 | 0.2669 | 0.236 | 0.054 | 0.096 | 0.768 | 0.512 |
| B → A | LightGBM | 0.761 | 0.090 | 0.0206 | 0.290 | 0.045 | 0.085 | 0.929 | 0.714 |

La précision reste faible : le sepsis est rare (1,8 % des heures), les analyses de laboratoire sont souvent absentes
et les données ne contiennent ni antibiotiques ni hémocultures.

## 6. Tuning candidat et dérive des variables

- `06_train_lightgbm` compare le LightGBM actuel à une variante régularisée, choisie sur la validation seulement. La
  promotion `champion` exige une utilité B non inférieure, une meilleure précision horaire et pas plus d'alertes.
  **Cette version n'a pas encore été exécutée** : le champion en service (version 1) vient de la version précédente.
- `07_score_live` compare les nouvelles lignes à une référence et écrit par variable, dans
  `workspace.sepsiswatch.model_drift_metrics` : `psi`, taux de manquants, part hors de l'intervalle d'entraînement.
  Sans référence dans le champion, il utilise un échantillon de `gold_features_train`. La table est créée à la
  première exécution qui a de nouvelles lignes à scorer.
- Ce suivi mesure la dérive des variables, pas la performance clinique, et ne déclenche aucun réentraînement.

```sql
SELECT scored_at, model_version, feature, n_rows, psi, missing_rate_delta, out_of_reference_rate
FROM workspace.sepsiswatch.model_drift_metrics
ORDER BY scored_at DESC, psi DESC;
```
