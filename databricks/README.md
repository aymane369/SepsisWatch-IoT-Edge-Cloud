# Databricks (rôle P3) : mise en place et exploitation

Cette partie reçoit les fichiers du pont, les range en trois couches (Bronze, Silver, Gold) et produit les variables du modèle de P4.
Schéma utilisé : `workspace.sepsiswatch`. Version gratuite de Databricks, calcul serverless.

| Notebook | Rôle | Tables produites |
|---|---|---|
| `01_bronze.py` | Auto Loader : charge chaque fichier une seule fois, sans le modifier | `bronze_vitals`, `bronze_patients`, `bronze_labo` |
| `02_silver.py` | Doublons, contrôles qualité, jointure des 3 sources | `silver_vitals`, `silver_patients`, `silver_labo`, `silver_vitals_rejects`, `silver_quality` |
| `03_gold.py` | 109 variables par patient et par heure, test anti-fuite | `gold_features` |
| `04_analyses.py` | 12 indicateurs en SQL | (affichage) |
| `05_historique.py` | Historique d'entraînement avec la cible, pour P4 | `silver_history`, `gold_features_train` |

Documents : `INDICATEURS.md` (définition des indicateurs), `DICTIONNAIRE_DONNEES.md` (tables, colonnes, limites des données),
`GOLD_FEATURES.md` (variables du modèle), `TESTS.md` (tests et résultats).

## 1. Mise en place

**Prérequis** : un compte Databricks gratuit, Docker Desktop, le dépôt cloné, les fichiers PhysioNet dans `data/training_setA` et `data/training_setB`,
et le fichier `.env` (créé par `python mosquitto/creer_comptes.py` pour les mots de passe MQTT, puis complété avec `PSEUDO_CLE` et les identifiants PostgreSQL et TimescaleDB). Le `.env` n'est jamais envoyé dans Git.

### 1.1 Schéma et zone d'arrivée (une seule fois)

Dans un notebook ou l'éditeur SQL de Databricks :

```sql
CREATE SCHEMA IF NOT EXISTS workspace.sepsiswatch;
CREATE VOLUME IF NOT EXISTS workspace.sepsiswatch.landing;
```

puis créer les dossiers `vitals`, `patients`, `labo` dans le Volume (Catalog Explorer : `workspace` > `sepsiswatch` > Volumes > `landing` > Créer un dossier),
ou dans un notebook :

```python
for d in ["vitals", "patients", "labo"]:
    dbutils.fs.mkdirs(f"/Volumes/workspace/sepsiswatch/landing/{d}")
```

### 1.2 Importer les notebooks

Workspace > Importer, et choisir `01_bronze.py` à `05_historique.py`. Chaque fichier devient un notebook (les lignes `# COMMAND ----------` séparent les cellules).

### 1.3 Envoi automatique des fichiers du pont

1. Databricks : photo de profil > Paramètres > Développeur > Jetons d'accès > Générer. Durée de vie : 30 jours. Portée : **`files`, lecture + écriture** (rien d'autre).
2. Dans le fichier `.env` du dépôt (jamais dans Git), ajouter :
   ```
   DATABRICKS_HOST=https://<votre-espace>.cloud.databricks.com
   DATABRICKS_TOKEN=<le jeton>
   ```
   `DATABRICKS_HOST` est l'adresse du navigateur, sans rien après le nom de domaine.
3. Lancer le service d'envoi (il fait partie du `docker-compose.yml`) :
   ```powershell
   docker compose up -d --build envoi-databricks
   docker compose logs envoi-databricks --tail 20
   ```
   On doit lire « connecté à Databricks » puis « N fichiers envoyés ». Le service envoie patients, puis labo, puis vitals, une seule fois chaque fichier.
4. Le jeton expire au bout de 30 jours : en générer un nouveau et remplacer la ligne du `.env`, puis `docker compose up -d envoi-databricks`.

### 1.4 Le cycle automatique (Lakeflow Jobs)

Jobs et pipelines > Créer > Job, nommé `sepsiswatch_cycle`, avec trois tâches de type Notebook, calcul **Serverless** :

| Tâche | Notebook | Dépend de |
|---|---|---|
| `Bronze` | `01_bronze` | (rien) |
| `Silver` | `02_silver` | `Bronze` |
| `Gold` | `03_gold` | `Silver` |

Réglages du job : *Maximum concurrent runs* = 1. Déclencheur : **un seul**, de type *File arrival* sur `/Volumes/workspace/sepsiswatch/landing/vitals/`,
avec *Minimum time between triggers* = 5 minutes (le pont écrit un fichier toutes les 30 s : sans cet écart, le job tournerait en permanence et épuiserait le quota gratuit).
Ne pas activer en même temps un horaire (cron) ni le déclencheur « table update » proposé par l'assistant.

Sans fichier nouveau (PC éteint, Docker arrêté), aucun cycle ne se lance et aucun calcul n'est consommé.

### 1.5 Donner l'accès à l'équipe

Catalog Explorer > `sepsiswatch` > Permissions > Grant, ou en SQL (remplacer l'adresse) :

```sql
GRANT USE CATALOG ON CATALOG workspace TO `prenom.nom@exemple.com`;
GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, READ VOLUME, WRITE VOLUME ON SCHEMA workspace.sepsiswatch TO `prenom.nom@exemple.com`;
```

## 2. Vérifier que tout fonctionne

1. **Fichiers reçus** : le Volume contient des fichiers dans `vitals/`, `patients/` et `labo/`.
2. **Bronze** : exécuter `01_bronze` : la dernière cellule affiche le nombre de lignes et de fichiers de chaque table. Relancer sans nouveau fichier : les nombres ne changent pas.
3. **Silver** : exécuter `02_silver` : la cellule « clés en double » doit afficher 0 ; `silver_quality` donne les indicateurs (lignes rejetées, doublons, valeurs hors plage, taux de manquants).
4. **Gold** : exécuter `03_gold` : les trois vérifications doivent passer (une ligne par patient et par heure ; autant de lignes que Silver ; **test anti-fuite : 0 différence**).
5. **Cycle complet** : lancer le job (Run now) : les trois tâches réussissent (environ 2 minutes sur notre essai).
6. **Analyses** : exécuter `04_analyses` : 12 tableaux de résultats.

## 3. Historique d'entraînement pour P4

Le flux en direct ne contient que quelques patients. Pour entraîner le modèle :

```powershell
python outils/preparer_historique.py
```

crée `data/historique/historique_A.csv` et `historique_B.csv` (séjours complets avec la cible `sepsis_label`). Dans le Volume `landing`, créer le dossier `history` et y glisser les deux fichiers,
puis exécuter `05_historique`. Découpage conseillé pour P4 : entraînement sur l'hôpital A, test sur B, puis l'inverse (colonne `hopital`).

## 4. Test de robustesse (anomalies)

```powershell
python outils/injecter_anomalies.py
```

dépose dans `sortie/vitals` un fichier de 5 lignes anormales (doublon, patient manquant, horodatage illisible, heure invalide, valeur hors plage). Le conteneur d'envoi le transmet,
le job le traite : voir `TESTS.md` pour les résultats attendus. **Nettoyer ensuite**, sinon un patient fictif reste dans les tables :

```sql
DELETE FROM workspace.sepsiswatch.bronze_vitals WHERE _source_file LIKE '%vitals_anomalies_%'
```

puis relancer Silver et Gold.

## 5. Banc d'essai Spark local

Voir `benchmark/README.md` (Airflow, cluster Spark de 2 workers dans Docker, mesures répétées).

## 6. Dépannage

| Problème | Piste |
|---|---|
| Rien n'arrive dans le Volume | `docker compose logs envoi-databricks` ; jeton expiré, mauvaise adresse, ou aucun fichier dans `sortie/` (pont arrêté) |
| Le job ne se lance pas | un seul déclencheur actif ? le déclencheur surveille `landing/vitals/` ? l'écart minimal de 5 minutes est-il écoulé ? |
| Bronze ne charge pas un fichier | colonne inattendue : voir `_rescued_data` ; fichier encore en cours d'écriture (les fichiers `.tmp` ne sont jamais envoyés) |
| `silver_vitals` a des mesures sans fiche patient | le fichier `patients` n'est pas encore arrivé ou le pont a une autre clé de pseudonymisation (`PSEUDO_CLE`) |
| `dbutils.notebook.run` indisponible dans `05_historique` | ouvrir `03_gold`, mettre les paramètres `source = silver_history` et `target = gold_features_train`, l'exécuter |
| Quota de calcul gratuit atteint | mettre le déclencheur en pause, ou espacer les cycles |
