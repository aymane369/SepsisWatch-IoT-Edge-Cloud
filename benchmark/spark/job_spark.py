"""Une exécution du benchmark : Silver puis Gold sur un volume de données, sur le cluster Spark.

Lancé par le DAG Airflow avec spark-submit. Écrit ses mesures sur une ligne  RESULTAT_JSON {...}  que le DAG range dans le CSV.

Étapes chronométrées (comme dans Databricks : on écrit la table Silver, puis Gold la relit) :
  - démarrage : création de la session Spark jusqu'à ce que tous les exécuteurs demandés soient connectés ;
  - Silver    : doublons, plages de valeurs, jointures mesures + dossier patient + labo, écriture Parquet ;
  - Gold      : variables par patient et par heure (fonction build_features de databricks/03_gold.py), écriture Parquet.
Les comptages de lignes servent seulement à vérifier qu'aucune ligne n'est perdue : ils ne sont pas chronométrés.
"""
import argparse
import json
import os
import platform
import time
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

from charger_notebook import charger_du_notebook

DATABRICKS = Path(os.environ.get("DOSSIER_DATABRICKS", "/opt/databricks"))

# Même code que Databricks
GOLD = charger_du_notebook(
    DATABRICKS / "03_gold.py",
    constantes=("VITALS", "ROLL_VITALS", "LABS", "LAB_AGE", "WORST_24H", "STATIC", "INFO"),
    fonctions=("build_features",))
build_features = GOLD["build_features"]
SILVER = charger_du_notebook(DATABRICKS / "02_silver.py", constantes=("RANGES", "ANALYSES"))
RANGES, ANALYSES = SILVER["RANGES"], SILVER["ANALYSES"]


def silver(bv, bp, bl):
    """Même logique que databricks/02_silver.py (chemin des lignes valides)."""
    w = Window.partitionBy("patient_id").orderBy(F.col("ingestion_ts").desc(), F.col("_ingest_time").desc())
    patients = (bp.filter(F.col("patient_id").isNotNull())
                .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
                .select("patient_id", "hopital", "age", "sexe", "unit1", "unit2", "hosp_adm_time"))

    w = Window.partitionBy("patient_id", "heure_sejour").orderBy(F.col("ingestion_ts").desc(), F.col("_ingest_time").desc())
    labo = (bl.filter(F.col("patient_id").isNotNull() & F.col("heure_sejour").isNotNull())
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
            .select("patient_id", "heure_sejour", *ANALYSES)
            .withColumn("_a_labo", F.lit(True)))

    v = bv.withColumn("ts", F.expr("try_to_timestamp(`timestamp`)"))
    v = v.filter(F.col("patient_id").isNotNull() & (F.col("heure_sejour") >= 1) & F.col("ts").isNotNull())
    v = v.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")
    for c, (lo, hi) in RANGES.items():
        v = v.withColumn(c, F.when((F.col(c) < lo) | (F.col(c) > hi), F.lit(None)).otherwise(F.col(c)))

    return (v.join(patients, "patient_id", "left")
            .join(labo, ["patient_id", "heure_sejour"], "left")
            .select("patient_id", "heure_sejour", "ts", *RANGES,
                    "hopital", "age", "sexe", "unit1", "unit2", "hosp_adm_time",
                    *ANALYSES, F.coalesce("_a_labo", F.lit(False)).alias("a_labo")))


def main():
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--entree", required=True, help="dossier du volume : vitals/ patients/ labo/ meta.json")
    parseur.add_argument("--sortie", required=True, help="dossier de travail pour Silver et Gold (supprimé par le DAG)")
    parseur.add_argument("--workers", type=int, required=True, help="nombre d'exécuteurs attendus")
    arguments = parseur.parse_args()

    meta = json.loads((Path(arguments.entree) / "meta.json").read_text(encoding="utf-8"))
    debut = datetime.now(timezone.utc)

    t = time.perf_counter()
    spark = (SparkSession.builder.appName(f"benchmark-{meta['patients']}-{arguments.workers}w")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    while True:                                   # les exécuteurs se connectent après la création de la session
        connectes = sc._jsc.sc().getExecutorMemoryStatus().size() - 1   # -1 : le pilote
        if connectes >= arguments.workers:
            break
        if time.perf_counter() - t > 180:
            raise SystemExit(f"[job] seulement {connectes} exécuteurs connectés sur {arguments.workers} après 180 s")
        time.sleep(0.5)
    delai_demarrage = time.perf_counter() - t
    print(f"[job] {connectes} exécuteurs connectés en {delai_demarrage:.1f} s", flush=True)

    chemin_silver = f"{arguments.sortie}/silver"
    chemin_gold = f"{arguments.sortie}/gold"

    t = time.perf_counter()
    bv = spark.read.parquet(f"{arguments.entree}/vitals")
    bp = spark.read.parquet(f"{arguments.entree}/patients")
    bl = spark.read.parquet(f"{arguments.entree}/labo")
    silver(bv, bp, bl).write.mode("overwrite").parquet(chemin_silver)
    duree_silver = time.perf_counter() - t

    t = time.perf_counter()
    build_features(spark.read.parquet(chemin_silver)).write.mode("overwrite").parquet(chemin_gold)
    duree_gold = time.perf_counter() - t

    lignes_silver = spark.read.parquet(chemin_silver).count()
    lignes_gold = spark.read.parquet(chemin_gold).count()
    duree_calcul = duree_silver + duree_gold

    resultat = {
        "debut_utc": debut.isoformat(timespec="seconds"),
        "fin_utc": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "delai_demarrage_s": round(delai_demarrage, 3),
        "duree_silver_s": round(duree_silver, 3),
        "duree_gold_s": round(duree_gold, 3),
        "duree_calcul_s": round(duree_calcul, 3),
        "patients_reels": meta["patients"],
        "lignes_vitals": meta["lignes_vitals"],
        "lignes_silver": lignes_silver,
        "lignes_gold": lignes_gold,
        "debit_lignes_s": round(meta["lignes_vitals"] / duree_calcul, 1),
        "executeurs": connectes,
        "spark_version": spark.version,
        "python_version": platform.python_version(),
        "cpu_hote": os.cpu_count(),
        "memoire_executeur": spark.conf.get("spark.executor.memory", "?"),
        "partitions_shuffle": int(spark.conf.get("spark.sql.shuffle.partitions")),
    }
    print("RESULTAT_JSON " + json.dumps(resultat), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
