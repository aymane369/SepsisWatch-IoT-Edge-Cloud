# Benchmark Spark : 1 puis 2 workers, avec Airflow

Mesure le passage à l'échelle du calcul **Silver + Gold** (le même code que les notebooks Databricks) sur un petit cluster
Spark local : 1 worker contre 2 workers, sur 3 volumes de données, **chaque configuration répétée plusieurs fois**
pour obtenir une moyenne et un écart-type. Databricks gratuit ne permet pas de choisir le nombre de machines, d'où ce banc d'essai.

## Ce qui est mesuré

| Élément | Choix |
|---|---|
| Traitement | Silver (doublons, plages de valeurs, jointures mesures + dossier patient + labo) puis Gold (variables par patient et par heure). `build_features` est chargée **directement depuis `databricks/03_gold.py`** : modifier le notebook modifie le benchmark. |
| Données | Vraies données PhysioNet (aucune ligne inventée ni dupliquée). Volumes par défaut : 2 000, 10 000 et 40 336 patients (tout PhysioNet, environ 1,5 million de lignes). Les petits volumes sont inclus dans les grands. |
| Cluster | 1 master + 2 workers Spark 4.0.1 (Docker). Chaque worker : 1 coeur, 1 Go. |
| « 1 worker » / « 2 workers » | L'application est limitée à 1 ou 2 exécuteurs (1 coeur chacun) avec `spark.cores.max`. Les 2 workers tournent toujours ; avec 1 seul on n'en utilise qu'un. |
| Réglages fixés | 8 partitions de shuffle, exécution adaptative (AQE) désactivée : mêmes tâches à chaque essai, comparaison équitable. |
| Répétitions | 5 par défaut, réglable. Une exécution d'échauffement par volume (cache disque) est enregistrée mais **exclue des statistiques**. |
| Ordre | Mélangé avec une graine fixe : la dérive de la machine (chaleur, cache) ne favorise pas une configuration. Une seule exécution à la fois. |
| Mesures | Démarrage de Spark, durée Silver, durée Gold, **durée de calcul = Silver + Gold**, durée totale, débit (lignes par seconde), nombre de lignes à chaque étape (contrôle : aucune ligne perdue). |

## Lancer

Prérequis : Docker Desktop, les fichiers PhysioNet dans `data/training_setA` et `data/training_setB`.
Arrêter l'hôpital pendant la mesure : ses services (Kafka en particulier) prennent du processeur et faussent les temps.

```powershell
docker compose stop
docker compose --profile benchmark up -d --build spark-master spark-worker-1 spark-worker-2 airflow
docker compose --profile benchmark exec airflow cat /opt/airflow/standalone_admin_password.txt
```

Ouvrir http://localhost:8088, se connecter avec l'utilisateur `admin` et le mot de passe affiché, puis dans `benchmark_spark`
cliquer sur **Trigger DAG w/ config** pour choisir le nombre de répétitions, les volumes et les workers.
Ou, avec les valeurs par défaut :

```powershell
docker compose --profile benchmark exec airflow airflow dags trigger benchmark_spark
```

Au premier lancement, la tâche `preparer_donnees` relit les 40 000 petits fichiers PhysioNet (plusieurs minutes, une seule fois :
le résultat reste dans le volume Docker `benchmark_donnees`). Interfaces : Airflow http://localhost:8088, Spark http://localhost:8090.

Pour tout arrêter et relancer l'hôpital :

```powershell
docker compose --profile benchmark stop spark-master spark-worker-1 spark-worker-2 airflow
docker compose up -d
```

## Résultats

Écrits dans `resultats/benchmark_spark/` (les expériences s'ajoutent à la suite, chacune a son `id_experience`) :

- **`mesures.csv`** : une ligne par exécution (échauffement compris, colonne `echauffement`). On y trouve aussi l'environnement
  (version de Spark, de Python, nombre de processeurs de la machine, mémoire d'un exécuteur) et le `statut` (`ok`, `echec`, `ecart_lignes`).
- **`synthese.csv`** : une ligne par (volume, workers), calculée sur les exécutions `ok` hors échauffement.

| Colonne de `synthese.csv` | Sens |
|---|---|
| `n_mesures` | nombre de répétitions retenues |
| `duree_calcul_moy_s`, `_std_s`, `_min_s`, `_med_s`, `_max_s` | durée de calcul (Silver + Gold) : moyenne, écart-type, minimum, médiane, maximum |
| `variation_pct` | écart-type / moyenne : plus c'est petit, plus la mesure est stable |
| `duree_silver_moy_s`, `duree_gold_moy_s` | durée moyenne de chaque étape |
| `delai_demarrage_moy_s` | création de la session Spark jusqu'à la connexion des exécuteurs (hors calcul) |
| `debit_moy_lignes_s` | lignes de mesures traitées par seconde de calcul |
| `acceleration` | durée moyenne avec le plus petit nombre de workers / durée moyenne de cette configuration (1,0 pour la référence) |
| `efficacite` | accélération / (workers / workers de référence) : 100 % = passage à l'échelle parfait |

## Limites à garder en tête

- Les workers sont des conteneurs sur **la même machine** : ils se partagent le processeur, le disque et la mémoire, et il n'y a pas de vrai réseau
  entre eux. Les résultats montrent le comportement de Spark sur cette machine, pas celui d'un vrai cluster.
- Sur les petits volumes, le démarrage de Spark et la planification faite par le pilote ne se parallélisent pas : l'accélération y est faible.
  C'est attendu (loi d'Amdahl) et à rapporter tel quel.
- Le calcul est le même code, mais Spark 4.0.1 en local n'est pas le moteur de Databricks (Photon, tables Delta, optimisations).
- Les durées incluent l'écriture des fichiers Parquet sur le disque Docker.

## En cas de problème

- **Erreur réseau pendant la construction** (SSL, `Hash Sum mismatch`) : relancer la même commande, les couches déjà construites sont gardées.
- **Un worker ne se connecte pas** : `docker compose --profile benchmark logs spark-master spark-worker-1`.
- **Une exécution échoue** : la tâche Airflow affiche les dernières lignes du journal Spark, et une ligne `echec` est écrite dans `mesures.csv`.
- **Mémoire** : le banc d'essai utilise environ 5 Go. Fermer les autres applications et garder l'hôpital arrêté.
