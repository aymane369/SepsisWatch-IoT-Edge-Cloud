# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Bronze : Auto Loader
# MAGIC Lit les fichiers JSONL déposés par le pont dans le Volume et les range **sans les modifier** dans 3 tables Delta.
# MAGIC Chaque fichier n'est lu qu'une fois (le checkpoint retient les fichiers déjà traités).
# MAGIC
# MAGIC | Dossier du Volume | Table Bronze |
# MAGIC |---|---|
# MAGIC | `landing/vitals/`   | `bronze_vitals` |
# MAGIC | `landing/patients/` | `bronze_patients` |
# MAGIC | `landing/labo/`     | `bronze_labo` |

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, LongType, DoubleType,
                               BooleanType, ArrayType)

CATALOG = "workspace"
SCHEMA = "sepsiswatch"
VOLUME = f"/Volumes/{CATALOG}/{SCHEMA}/landing"
CHECKPOINTS = f"{VOLUME}/_checkpoints"   # hors des dossiers vitals/ patients/ labo/

# COMMAND ----------
# MAGIC %md
# MAGIC ## Schémas (le contrat avec le pont)
# MAGIC Types explicites : si le pont ajoute ou change un champ, la valeur va dans `_rescued_data` au lieu de casser le chargement.
# MAGIC Les dates restent en texte ici (Bronze = données brutes) ; Silver les convertit.

# COMMAND ----------

VITALS_SCHEMA = StructType([
    StructField("patient_id", StringType()),          # pseudonyme x + 16 caractères
    StructField("heure_sejour", LongType()),
    StructField("timestamp", StringType()),           # heure de publication par le simulateur
    StructField("service", LongType()),
    StructField("lit", LongType()),
    StructField("passerelle", LongType()),
    StructField("hr", DoubleType()),
    StructField("o2sat", DoubleType()),
    StructField("temp", DoubleType()),
    StructField("sbp", DoubleType()),
    StructField("map", DoubleType()),
    StructField("dbp", DoubleType()),
    StructField("resp", DoubleType()),
    StructField("news2", LongType()),
    StructField("news2_nb_params", LongType()),
    StructField("news2_nb_reprises", LongType()),
    StructField("niveau", StringType()),
    StructField("priorite", StringType()),
    StructField("alerte", StringType()),
    StructField("alerte_niveau", StringType()),
    StructField("valeurs_rejetees", ArrayType(StringType())),
    StructField("incoherences", ArrayType(StringType())),
    StructField("heures_manquantes", LongType()),
    StructField("modele", StringType()),
    StructField("modele_nb_patients", LongType()),
    StructField("risque_edge", DoubleType()),
    StructField("risque_alerte", BooleanType()),
    StructField("risque_explication", ArrayType(StringType())),
    StructField("latence_reseau_ms", DoubleType()),
    StructField("traitement_ms", DoubleType()),
    StructField("schema_version", LongType()),
    StructField("ingestion_ts", StringType()),        # ajouté par le pont
])

PATIENTS_SCHEMA = StructType([
    StructField("patient_id", StringType()),
    StructField("hopital", StringType()),
    StructField("age", DoubleType()),
    StructField("sexe", LongType()),
    StructField("unit1", LongType()),
    StructField("unit2", LongType()),
    StructField("hosp_adm_time", DoubleType()),
    StructField("ingestion_ts", StringType()),
])

ANALYSES = ["BaseExcess", "HCO3", "FiO2", "pH", "PaCO2", "SaO2", "AST", "BUN", "Alkalinephos",
            "Calcium", "Chloride", "Creatinine", "Bilirubin_direct", "Glucose", "Lactate",
            "Magnesium", "Phosphate", "Potassium", "Bilirubin_total", "TroponinI", "Hct", "Hgb",
            "PTT", "WBC", "Fibrinogen", "Platelets"]
LABO_SCHEMA = StructType(
    [StructField("patient_id", StringType()), StructField("heure_sejour", LongType())]
    + [StructField(a, DoubleType()) for a in ANALYSES]       # absent du fichier = NULL
    + [StructField("ingestion_ts", StringType())])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Auto Loader
# MAGIC `availableNow=True` : lit tous les nouveaux fichiers puis s'arrête (pas de calcul qui tourne en continu, adapté à Databricks gratuit).
# MAGIC Le job Lakeflow relancera ce notebook toutes les 1 à 5 minutes.

# COMMAND ----------

def charger(dossier, table, schema):
    """Lit les nouveaux fichiers JSONL de landing/<dossier>/ et les ajoute à la table Bronze."""
    flux = (spark.readStream
            .format("cloudFiles")
            .option("cloudFiles.format", "json")
            .schema(schema)
            .option("cloudFiles.schemaEvolutionMode", "rescue")   # champ inattendu -> _rescued_data
            .load(f"{VOLUME}/{dossier}/")
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_ingest_time", F.current_timestamp()))
    requete = (flux.writeStream
               .option("checkpointLocation", f"{CHECKPOINTS}/{table}")
               .trigger(availableNow=True)
               .toTable(f"{CATALOG}.{SCHEMA}.{table}"))
    requete.awaitTermination()


charger("vitals", "bronze_vitals", VITALS_SCHEMA)
charger("patients", "bronze_patients", PATIENTS_SCHEMA)
charger("labo", "bronze_labo", LABO_SCHEMA)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Vérification

# COMMAND ----------

for t in ["bronze_vitals", "bronze_patients", "bronze_labo"]:
    n = spark.table(f"{CATALOG}.{SCHEMA}.{t}").count()
    f = spark.table(f"{CATALOG}.{SCHEMA}.{t}").select("_source_file").distinct().count()
    print(f"{t}: {n} lignes, {f} fichiers")

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_vitals").limit(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Test : un fichier n'est lu qu'une fois
# MAGIC Relance la cellule "Auto Loader" sans rien déposer de nouveau : les comptes ci-dessus ne doivent pas changer.
# MAGIC Puis dépose un nouveau fichier dans `landing/vitals/`, relance : les lignes augmentent du nombre de lignes de ce fichier seulement.
