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
3. `07_score_live` : score les heures nouvelles, rescore une heure quand une mesure plus récente arrive (patient
   rejoué), écrit `predictions_live` et un fichier JSONL dans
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

Règle d'alerte Grafana « Lit en alarme Cloud rouge » (`grafana/provisioning/alerting/alarmes_cloud.yml`) : évaluée
chaque minute sur le patient présent dans chaque lit. Aucun envoi de message n'est configuré.

## 5. Résultats (exécutions MLflow sur Databricks, entraînement du 2 janvier 2027, version 2 en service)

| Test | Modèle | AUROC | AUPRC | Brier | Utilité PhysioNet | Précision/h | F1/h | Rappel patient | Fausses alertes patient |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| A → B | Régression logistique | 0.725 | 0.054 | 0.1451 | 0.222 | 0.059 | 0.102 | 0.592 | 0.224 |
| A → B | **LightGBM** | **0.805** | **0.071** | **0.0137** | **0.306** | **0.070** | **0.122** | 0.623 | **0.183** |
| B → A | Régression logistique | 0.705 | 0.059 | 0.2669 | 0.236 | 0.054 | 0.096 | 0.768 | 0.512 |
| B → A | LightGBM | 0.761 | 0.090 | 0.0206 | 0.290 | 0.045 | 0.085 | 0.929 | 0.714 |

Dans le sens A → B, l'apprentissage porte sur les 15 000 premiers patients de A.

La précision reste faible : le sepsis est rare (1,8 % des heures), les analyses de laboratoire sont souvent absentes
et les données ne contiennent ni antibiotiques ni hémocultures.

## 6. Tuning candidat et dérive des variables

- `06_train_lightgbm` compare le LightGBM actuel à une variante régularisée, choisie sur la validation seulement. La
  promotion `champion` exige une utilité B non inférieure, une meilleure précision horaire et pas plus d'alertes.
  Exécutée le 2 janvier 2027 : elle a enregistré la version 2. Le garde-fou a gardé la version 1 (précision 0,04 point
  plus basse) ; la version 2 a ensuite été mise en service à la main, car elle n'a vu aucun patient de la démonstration.
- Le widget `n_patients_A_appris` (15 000) écarte de l'apprentissage les patients que le simulateur rejoue.
- `07_score_live` compare les nouvelles lignes à une référence et écrit par variable, dans
  `workspace.sepsiswatch.model_drift_metrics` : `psi`, taux de manquants, part hors de l'intervalle d'entraînement.
  Sans référence dans le champion, il utilise un échantillon de `gold_features_train`.
- Ce suivi mesure la dérive des variables, pas la performance clinique, et ne déclenche aucun réentraînement.

```sql
SELECT scored_at, model_version, feature, n_rows, psi, missing_rate_delta, out_of_reference_rate
FROM workspace.sepsiswatch.model_drift_metrics
ORDER BY scored_at DESC, psi DESC;
```
