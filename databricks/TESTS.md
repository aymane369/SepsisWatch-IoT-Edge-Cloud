# Tests et résultats (partie Databricks)

Un test est utile s'il peut échouer : chaque ligne dit comment le refaire. La colonne « Résultat » ne contient que ce qui a vraiment été observé ;

## 1. Tests fonctionnels (cahier des charges, §14)

| Type | Ce qu'on vérifie | Comment | Attendu | Résultat |
|---|---|---|---|---|
| Acquisition | Les fichiers du pont arrivent dans le Volume | Exécuter `01_bronze`, lire les comptages | autant de fichiers que déposés ; lignes > 0 | Essai du 6 déc. 2026 : 6 fichiers par table ; `bronze_vitals` 3 760 lignes, `bronze_patients` 170, `bronze_labo` 1 200 |
| Transport vers le Cloud | L'envoi automatique transmet les fichiers | `docker compose logs envoi-databricks` | « connecté à Databricks » puis « N fichiers envoyés » | 39 fichiers envoyés au premier passage |
| Lecture unique | Un fichier déjà lu n'est jamais relu | Relancer `01_bronze` sans nouveau fichier | comptages identiques | Databricks, 29 décembre 2026 : `bronze_vitals` à 57 285 lignes avant et après la relance, **aucun fichier relu** |
| Persistance | Les données restent lisibles après l'arrêt du calcul | Fermer la session ou arrêter le calcul, rouvrir, `SELECT COUNT(*) FROM workspace.sepsiswatch.bronze_vitals` | même nombre qu'avant l'arrêt | Databricks, 29 décembre 2026 : entrepôt SQL arrêté puis relancé, **57 285 lignes** avant et après |
| Traitement Silver | Aucune ligne perdue, aucun doublon | `02_silver` : cellule « clés en double », table `silver_quality` | 0 clé en double ; lignes Silver = Bronze moins rejets et doublons | Essai du 6 déc. 2026 : 0 doublon, 0 rejet, 3 760 lignes en entrée et en sortie |
| Traitement Gold | Pas de fuite du futur | `03_gold`, cellule « test anti-fuite » : on coupe un patient à l'heure t et on recalcule | 0 différence | Spark local, données PhysioNet réelles (2 000 patients, 78 083 lignes) : 107 variables comparées, 0 différence. Databricks, 29 décembre 2026 : patient de 234 h, heure 118, 109 variables comparées, **0 différence** |
| Cohérence des agrégations | Gold a autant de lignes que Silver | `03_gold`, vérification 1 | égalité | Databricks, 29 décembre 2026 : Silver 57 280 lignes, Gold 57 280 lignes, 0 clé en double |
| Analyse descriptive | Un indicateur se recalcule et donne le résultat annoncé | Rejouer une requête de `04_analyses.py` sur le jeu d'exemple de `INDICATEURS.md` | résultats identiques à ceux du document | Les 12 requêtes ont été exécutées sur Spark 4.0.1 (mode ANSI) : résultats identiques à un calcul à la main (par exemple A1 : 5 températures manquantes sur 8 = 62,5 %). Sur Databricks, `04_analyses` s'exécute sans erreur sur les tables réelles (29 décembre 2026) |
| Bout en bout | Du fichier déposé à la table Gold | Lancer le job `sepsiswatch_cycle` (Run now) | 3 tâches réussies | Essai : réussi en 2 min 7 s (Bronze 1 min 9 s, Silver 35 s, Gold 21 s) |
| Modèle prédictif | Métriques sur des données de test distinctes | Responsabilité de P4 | | Databricks MLflow (runs existants) : A → B — logreg AUROC 0.7328, AUPRC 0.0560, Brier 0.14007, utilité PhysioNet 0.2156, seuil 0.55, taux d'alerte/h 0.1153, rappel/h 0.4299, précision/h 0.0527, F1/h 0.0939, rappel patient 0.6270, FPR patient 0.2806 ; LightGBM AUROC 0.7649, AUPRC 0.0702, Brier 0.01377, utilité 0.2907, seuil 0.03, taux d'alerte/h 0.0905, rappel/h 0.4526, précision/h 0.0707, F1/h 0.1223, rappel patient 0.6121, FPR patient 0.1822. B → A — logreg AUROC 0.7053, AUPRC 0.0586, Brier 0.26688, utilité 0.2358, seuil 0.70, taux d'alerte/h 0.1885, rappel/h 0.4653, précision/h 0.0535, F1/h 0.0960, rappel patient 0.7676, FPR patient 0.5119 ; LightGBM AUROC 0.7608, AUPRC 0.0902, Brier 0.02061, utilité 0.2901, seuil 0.02, taux d'alerte/h 0.3506, rappel/h 0.7282, précision/h 0.0450, F1/h 0.0848, rappel patient 0.9285, FPR patient 0.7139. Entraînement du 2 janvier 2027 sans les patients de la démonstration (version 2, en service) : A → B — logreg AUROC 0.7250, AUPRC 0.0540, utilité 0.2220, précision/h 0.0587, F1/h 0.1023 ; LightGBM AUROC 0.8046, AUPRC 0.0711, Brier 0.0137, utilité 0.3058, seuil 0.03, taux d'alerte/h 0.0957, précision/h 0.0703, F1/h 0.1224, rappel patient 0.6226, FPR patient 0.1833. La table de dérive model_drift_metrics est écrite par 07.
| Dérive des variables | PSI, manquants et valeurs hors référence | Exécuter `07_score_live.py`, puis lire `workspace.sepsiswatch.model_drift_metrics` | Une ligne par variable scorée, sans identifiants patient | Test local synthétique : PSI = 0 pour référence identique, PSI = 10.3616 après décalage, delta de valeurs manquantes = 0.8 ; population de la table Databricks à vérifier après connexion |

## 2. Test de robustesse : un fichier avec des anomalies

Scénario anormal reproductible (cahier des charges, §13.3 et §14). Le script `outils/injecter_anomalies.py` fabrique cinq lignes à partir d'une vraie mesure :

| # | Anomalie | Traitement attendu | Indicateur |
|---|---|---|---|
| 1 | copie exacte d'une vraie mesure | une seule ligne gardée | `vitals_duplicates_removed` + 1 |
| 2 | `patient_id` absent | rejetée, motif `patient_id manquant` | `vitals_rejected_rows` + 1, table `silver_vitals_rejects` |
| 3 | horodatage « pas une date » | rejetée, motif `timestamp illisible` | `vitals_rejected_rows` + 1 |
| 4 | `heure_sejour` = 0 | rejetée, motif `heure_sejour manquante ou < 1` | `vitals_rejected_rows` + 1 |
| 5 | `hr` = 999 (patient fictif) | `hr` devient NULL, la ligne est gardée | `out_of_range_hr` + 1, `vitals_without_patient_record` + 1 |

**Procédure** : lancer le script, attendre le cycle, lire `silver_quality` (dernière exécution) et `silver_vitals_rejects`, puis nettoyer
(`DELETE FROM workspace.sepsiswatch.bronze_vitals WHERE _source_file LIKE '%vitals_anomalies_%'` et relancer Silver et Gold).

**Résultat observé** : la logique Silver a été exécutée sur Spark 4.0.1 avec ces cinq lignes et une vraie mesure : 3 lignes rejetées, 1 doublon retiré, 1 valeur hors plage mise à NULL,
2 lignes restantes (la vraie mesure et le patient fictif avec `hr` NULL), exactement comme attendu. Dans Databricks (29 décembre 2026) : 3 lignes rejetées, 1 doublon retiré, 1 `hr` hors plage, 1 mesure sans fiche patient, **conforme** ; les 5 lignes de test ont ensuite été supprimées.

## 3. Expérimentation mesurée (cahier des charges, §12)

Le banc d'essai Spark local est décrit dans `benchmark/README.md`. Vérifications faites :

| Vérification | Résultat |
|---|---|
| Une exécution à 1 worker et une à 2 workers sur les 40 336 patients (1 552 210 lignes) | les deux gardent toutes les lignes de l'entrée à Silver puis Gold ; 1 Go de mémoire par exécuteur suffit |
| Contrôle du nombre de lignes à chaque exécution | une exécution dont le dossier de travail avait été supprimé par erreur a été signalée `ecart_lignes` (388 454 lignes au lieu de 1 552 210) et exclue des statistiques : le garde-fou fonctionne |
| Expérience complète (5 répétitions, 3 volumes) | accélération de 1,31 à 1,42 avec 2 workers (2 000, 10 000 et 40 336 patients), voir `resultats/benchmark_spark/synthese.csv` |

## 4. Anomalies, échecs et limites connus

- **Quota gratuit** : le calcul serverless gratuit est limité chaque jour (limite exacte non mesurée) ; c'est pourquoi le job est déclenché par l'arrivée de fichiers avec un écart de 5 minutes.
- **Silver et Gold sont recalculés en entier** à chaque cycle : simple et sans doublon, mais le coût grandit avec le volume (non mesuré sur Databricks).
- **Analyses de labo non filtrées** : seules les constantes vitales ont des plages de valeurs dans Silver. Exemple : la FiO2 peut atteindre 10 dans PhysioNet.
- **Unité du lactate** : voir `INDICATEURS.md` (C2) et `DICTIONNAIRE_DONNEES.md`.
- **Résultats du banc d'essai** : les deux workers partagent la même machine ; sur de petits volumes l'accélération attendue est faible (démarrage de Spark et planification non parallélisables).
- **Données** : réanimation étrangère (PhysioNet 2019) rejouée par un simulateur ; l'horloge est accélérée. Les conclusions cliniques ne se transposent pas telles quelles.
