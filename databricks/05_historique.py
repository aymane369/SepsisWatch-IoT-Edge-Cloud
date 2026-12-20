# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Historique d'entraînement (pour P4)
# MAGIC Le flux en direct ne contient que quelques patients à la fois. Pour **entraîner** le modèle il faut des séjours complets avec la
# MAGIC réponse (`sepsis_label`) : ce sont les fichiers PhysioNet des hôpitaux A (entraînement) et B (test).
# MAGIC
# MAGIC **Avant de lancer ce notebook**
# MAGIC 1. Sur la machine locale : `python outils/preparer_historique.py` : fabrique `data/historique/historique_A.csv` et `historique_B.csv`.
# MAGIC 2. Dans Databricks : Catalog Explorer, Volume `landing`, créer le dossier `history` et y déposer les 2 fichiers (glisser-déposer).
# MAGIC
# MAGIC **Ce que fait ce notebook**
# MAGIC 1. Lit les CSV et applique les **mêmes plages de valeurs que Silver** : table `silver_history`.
# MAGIC 2. Lance le notebook Gold sur cette table (même fonction `build_features` que pour le direct) : table `gold_features_train`.
# MAGIC
# MAGIC `gold_features_train` a les mêmes variables que `gold_features`. Il n'a pas `ts`, `service` ni `lit` (absents des fichiers PhysioNet) et il a en plus
# MAGIC `sepsis_label` (la cible) et `hopital` (A ou B) pour découper l'entraînement et le test **par hôpital**, jamais par ligne.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType

CATALOG = "workspace"
SCHEMA = "sepsiswatch"
HISTORIQUE = f"/Volumes/{CATALOG}/{SCHEMA}/landing/history"


def T(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


# Ces deux constantes doivent rester identiques à celles de 02_silver.py
RANGES = {"hr": (20, 250), "o2sat": (50, 100), "temp": (25, 45), "sbp": (40, 300),
          "map": (20, 200), "dbp": (10, 200), "resp": (4, 60)}

ANALYSES = ["BaseExcess", "HCO3", "FiO2", "pH", "PaCO2", "SaO2", "AST", "BUN", "Alkalinephos",
            "Calcium", "Chloride", "Creatinine", "Bilirubin_direct", "Glucose", "Lactate",
            "Magnesium", "Phosphate", "Potassium", "Bilirubin_total", "TroponinI", "Hct", "Hgb",
            "PTT", "WBC", "Fibrinogen", "Platelets"]

# Même ordre de colonnes que le fichier écrit par outils/preparer_historique.py
SCHEMA_CSV = StructType(
    [StructField("patient_id", StringType()), StructField("hopital", StringType()), StructField("heure_sejour", LongType())]
    + [StructField(c, DoubleType()) for c in RANGES]
    + [StructField(a, DoubleType()) for a in ANALYSES]
    + [StructField("age", DoubleType()), StructField("sexe", LongType()), StructField("unit1", LongType()),
       StructField("unit2", LongType()), StructField("hosp_adm_time", DoubleType()),
       StructField("sepsis_label", LongType())])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Silver historique : mêmes règles que Silver

# COMMAND ----------

def construire_silver_history(brut):
    """Une valeur hors plage devient NULL (comme dans Silver) ; a_labo indique qu'au moins une analyse existe cette heure-là."""
    v = brut
    for c, (lo, hi) in RANGES.items():
        v = v.withColumn(c, F.when((F.col(c) < lo) | (F.col(c) > hi), F.lit(None)).otherwise(F.col(c)))
    return v.select("patient_id", "heure_sejour", *RANGES, "hopital", "age", "sexe", "unit1", "unit2", "hosp_adm_time",
                    *ANALYSES, F.coalesce(*[F.col(a) for a in ANALYSES]).isNotNull().alias("a_labo"), "sepsis_label")


brut = spark.read.option("header", True).schema(SCHEMA_CSV).csv(f"{HISTORIQUE}/historique_*.csv")
silver_history = construire_silver_history(brut)
silver_history.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("silver_history"))
print(f"{T('silver_history')} : {spark.table(T('silver_history')).count()} lignes")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Contrôle : lignes, patients et prévalence du sepsis par hôpital

# COMMAND ----------

display(spark.sql(f"""
  SELECT hopital,
         COUNT(DISTINCT patient_id) AS patients,
         COUNT(*) AS lignes,
         COUNT(DISTINCT CASE WHEN sepsis_label = 1 THEN patient_id END) AS patients_sepsis,
         ROUND(100 * COUNT(DISTINCT CASE WHEN sepsis_label = 1 THEN patient_id END) / COUNT(DISTINCT patient_id), 1) AS patients_sepsis_pct,
         ROUND(100 * AVG(CASE WHEN sepsis_label = 1 THEN 1.0 ELSE 0.0 END), 2) AS lignes_sepsis_pct
  FROM {T('silver_history')}
  GROUP BY hopital
  ORDER BY hopital"""))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Gold historique : le notebook 03_gold avec une autre source
# MAGIC Si `dbutils.notebook.run` n'est pas disponible, ouvrir `03_gold`, mettre les paramètres `source = silver_history` et
# MAGIC `target = gold_features_train` en haut du notebook, puis l'exécuter.

# COMMAND ----------

dbutils.notebook.run("03_gold", 3600, {"source": "silver_history", "target": "gold_features_train"})

# COMMAND ----------
# MAGIC %md
# MAGIC ## Vérification

# COMMAND ----------

historique = spark.table(T("silver_history"))
train = spark.table(T("gold_features_train"))
print("lignes silver_history :", historique.count(), "| lignes gold_features_train :", train.count())
print("colonnes gold_features_train :", len(train.columns))
assert historique.count() == train.count(), "Gold a perdu ou ajouté des lignes"
assert "sepsis_label" in train.columns and "hopital" in train.columns

# Mêmes variables que le direct : gold_features sans ts, service et lit, plus la cible
attendues = (set(spark.table(T("gold_features")).columns) - {"ts", "service", "lit"}) | {"sepsis_label"}
print("colonnes en trop :", sorted(set(train.columns) - attendues), "| colonnes manquantes :", sorted(attendues - set(train.columns)))
assert set(train.columns) == attendues, "gold_features_train n'a pas les mêmes variables que gold_features"
