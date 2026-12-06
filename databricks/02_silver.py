# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Silver : nettoyage, contrôle qualité, jointure
# MAGIC Lit les tables Bronze et produit :
# MAGIC
# MAGIC | Table | Contenu |
# MAGIC |---|---|
# MAGIC | `silver_patients` | une ligne par patient |
# MAGIC | `silver_labo` | une ligne par (patient, heure) |
# MAGIC | `silver_vitals` | une ligne par (patient, heure) : mesures nettoyées + fiche patient + analyses de labo |
# MAGIC | `silver_vitals_rejects` | lignes refusées, avec la raison |
# MAGIC | `silver_quality` | indicateurs de qualité de chaque exécution (format long : run_time, metric, value) |
# MAGIC
# MAGIC Silver est **recalculé entièrement depuis Bronze** à chaque exécution (écrasement) : relancer le notebook donne toujours le même résultat, sans doublon.
# MAGIC Le remplissage des valeurs manquantes (dernière valeur connue) n'est PAS fait ici : il se fait en Gold, avec le passé seulement.

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
SCHEMA = "sepsiswatch"


def T(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


run_time = F.current_timestamp()
metrics = []   # (metric, value) : écrit à la fin dans silver_quality

# Plages physiologiques admissibles : une valeur hors plage devient NULL (la ligne est gardée)
RANGES = {"hr": (20, 250), "o2sat": (50, 100), "temp": (25, 45), "sbp": (40, 300),
          "map": (20, 200), "dbp": (10, 200), "resp": (4, 60)}

ANALYSES = ["BaseExcess", "HCO3", "FiO2", "pH", "PaCO2", "SaO2", "AST", "BUN", "Alkalinephos",
            "Calcium", "Chloride", "Creatinine", "Bilirubin_direct", "Glucose", "Lactate",
            "Magnesium", "Phosphate", "Potassium", "Bilirubin_total", "TroponinI", "Hct", "Hgb",
            "PTT", "WBC", "Fibrinogen", "Platelets"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## Patients : une ligne par patient
# MAGIC Le pont peut renvoyer une fiche après un redémarrage : on garde la plus récente.

# COMMAND ----------

bp = spark.table(T("bronze_patients"))
w = Window.partitionBy("patient_id").orderBy(F.col("ingestion_ts").desc(), F.col("_ingest_time").desc())
patients = (bp.filter(F.col("patient_id").isNotNull())
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
            .select("patient_id", "hopital", "age", "sexe", "unit1", "unit2", "hosp_adm_time"))

metrics += [("patients_bronze_rows", bp.count()), ("patients_silver_rows", patients.count())]
patients.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("silver_patients"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Labo : une ligne par (patient, heure)

# COMMAND ----------

bl = spark.table(T("bronze_labo"))
w = Window.partitionBy("patient_id", "heure_sejour").orderBy(F.col("ingestion_ts").desc(), F.col("_ingest_time").desc())
labo = (bl.filter(F.col("patient_id").isNotNull() & F.col("heure_sejour").isNotNull())
        .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
        .select("patient_id", "heure_sejour", *ANALYSES)
        .withColumn("_a_labo", F.lit(True)))     # sert à savoir si la jointure a trouvé du labo

metrics += [("labo_bronze_rows", bl.count()), ("labo_silver_rows", labo.count())]
labo.drop("_a_labo").write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("silver_labo"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Mesures : contrôles qualité
# MAGIC 1. **Champs obligatoires** : `patient_id`, `heure_sejour` (>= 1) et `timestamp` lisible. Sinon la ligne va dans `silver_vitals_rejects`.
# MAGIC 2. **Doublons** : une seule ligne par (patient, heure), la plus récemment ingérée.
# MAGIC 3. **Plages de valeurs** : une constante hors plage devient NULL et est comptée.

# COMMAND ----------

bv = spark.table(T("bronze_vitals")).withColumn("ts", F.expr("try_to_timestamp(`timestamp`)"))
n_bronze = bv.count()

motif = (F.when(F.col("patient_id").isNull(), "patient_id manquant")
          .when(F.col("heure_sejour").isNull() | (F.col("heure_sejour") < 1), "heure_sejour manquante ou < 1")
          .when(F.col("ts").isNull(), "timestamp illisible"))
bv = bv.withColumn("_motif", motif)

rejects = bv.filter("_motif IS NOT NULL")
valid = bv.filter("_motif IS NULL")

# Doublons : on garde la ligne ingérée en dernier
w = Window.partitionBy("patient_id", "heure_sejour").orderBy(F.col("ingestion_ts").desc(), F.col("_ingest_time").desc())
dedup = valid.withColumn("_rn", F.row_number().over(w))
doublons = dedup.filter("_rn > 1").count()
dedup = dedup.filter("_rn = 1").drop("_rn")

# Plages : on compte d'abord (une seule passe), puis on met à NULL
hors_plage = dedup.agg(*[
    F.sum(((F.col(c) < lo) | (F.col(c) > hi)).cast("int")).alias(c) for c, (lo, hi) in RANGES.items()
]).first().asDict()
for c, (lo, hi) in RANGES.items():
    dedup = dedup.withColumn(c, F.when((F.col(c) < lo) | (F.col(c) > hi), F.lit(None)).otherwise(F.col(c)))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Jointure : mesures + fiche patient + analyses de labo

# COMMAND ----------

vitals = (dedup
          .join(patients, "patient_id", "left")
          .join(labo, ["patient_id", "heure_sejour"], "left")
          .select("patient_id", "heure_sejour", "ts", "service", "lit", "passerelle",
                  "hr", "o2sat", "temp", "sbp", "map", "dbp", "resp",
                  "news2", "news2_nb_params", "niveau", "priorite", "risque_edge", "risque_alerte",
                  F.when(F.col("valeurs_rejetees").isNull(), 0).otherwise(F.size("valeurs_rejetees")).alias("nb_valeurs_rejetees_edge"),
                  "heures_manquantes", "latence_reseau_ms", "ingestion_ts",
                  "hopital", "age", "sexe", "unit1", "unit2", "hosp_adm_time",
                  *ANALYSES, F.coalesce("_a_labo", F.lit(False)).alias("a_labo")))

vitals.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("silver_vitals"))
(rejects.select("patient_id", "heure_sejour", "timestamp", "_motif", "_source_file", "_ingest_time")
 .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("silver_vitals_rejects")))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Indicateurs de qualité
# MAGIC Une exécution ajoute des lignes à `silver_quality` ; on peut suivre l'évolution dans le temps avec du SQL.

# COMMAND ----------

sv = spark.table(T("silver_vitals"))
n_silver = sv.count()
n_rejets = rejects.count()
manquants = sv.agg(*[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in RANGES]).first().asDict()
sans_fiche = sv.filter("hopital IS NULL").count()
avec_labo = sv.filter("a_labo").count()

metrics += [
    ("vitals_bronze_rows", n_bronze),
    ("vitals_rejected_rows", n_rejets),
    ("vitals_duplicates_removed", doublons),
    ("vitals_silver_rows", n_silver),
    ("vitals_invalid_rate", n_rejets / n_bronze if n_bronze else 0.0),
    ("vitals_without_patient_record", sans_fiche),
    ("vitals_with_lab_values", avec_labo),
]
metrics += [(f"out_of_range_{c}", v or 0) for c, v in hors_plage.items()]
metrics += [(f"missing_rate_{c}", v if v is not None else 0.0) for c, v in manquants.items()]

(spark.createDataFrame([(m, float(v)) for m, v in metrics], "metric string, value double")
 .withColumn("run_time", run_time)
 .select("run_time", "metric", "value")
 .write.mode("append").saveAsTable(T("silver_quality")))

for m, v in metrics:
    print(f"{m:35s} {v}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Vérifications

# COMMAND ----------

# Doit afficher 0 : aucune clé en double dans Silver
display(spark.sql(f"""
  SELECT count(*) AS cles_en_double FROM (
    SELECT patient_id, heure_sejour FROM {T('silver_vitals')}
    GROUP BY patient_id, heure_sejour HAVING count(*) > 1)"""))

# COMMAND ----------

display(spark.sql(f"""
  SELECT metric, value FROM {T('silver_quality')}
  WHERE run_time = (SELECT max(run_time) FROM {T('silver_quality')}) ORDER BY metric"""))

# COMMAND ----------

display(spark.table(T("silver_vitals")).limit(10))
