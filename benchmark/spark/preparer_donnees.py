"""Prépare les jeux de données du benchmark à partir des fichiers PhysioNet (data/training_setA et training_setB).

Pour chaque volume (un nombre de patients) on écrit 3 dossiers Parquet qui ressemblent à ce que le pont dépose dans
Databricks : vitals/, patients/, labo/, plus meta.json (nombre de patients et de lignes). Ce sont de vraies données :
aucune ligne n'est inventée ni dupliquée.

Les patients sont classés une fois pour toutes par hachage de leur identifiant : le petit volume est inclus dans le
moyen, qui est inclus dans le grand. On ne relit les 40 000 petits fichiers qu'une seule fois (dossier _brut) ;
ajouter un volume plus tard est rapide. Rien n'est refait si un volume est déjà prêt (option --forcer pour refaire).

Usage :  spark-submit --master local[4] preparer_donnees.py --entree /app/data --sortie /benchmark/donnees --volumes 2000 10000 40336
"""
import argparse
import hashlib
import json
import os
import time
from functools import reduce
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

from charger_notebook import charger_du_notebook

ANALYSES = charger_du_notebook(Path(os.environ.get("DOSSIER_DATABRICKS", "/opt/databricks")) / "02_silver.py",
                               constantes=("ANALYSES",))["ANALYSES"]
CONSTANTES = {"HR": "hr", "O2Sat": "o2sat", "Temp": "temp", "SBP": "sbp", "MAP": "map", "DBP": "dbp", "Resp": "resp"}
BASE_UTC = 1767225600                       # 2026-01-01 00:00:00 UTC : l'heure 1 du séjour = base + 1 h
INGESTION = "2026-01-01T00:00:00+00:00"


def journal(message):
    print(f"[prep] {message}", flush=True)


def nombre(colonne):
    """Texte -> nombre ; une valeur illisible devient NULL (jamais d'erreur)."""
    return F.expr(f"try_cast(`{colonne}` as double)")


def entier(colonne):
    return F.expr(f"try_cast(try_cast(`{colonne}` as double) as bigint)")


def choisir_patients(entree, maximum):
    """Les `maximum` premiers patients dans l'ordre du hachage de leur identifiant."""
    patients = []
    for hopital in ("A", "B"):
        for fichier in Path(entree, f"training_set{hopital}").glob("*.psv"):
            patients.append((hashlib.md5(fichier.stem.encode()).hexdigest(), fichier.stem, str(fichier)))
    patients.sort()
    return patients[:maximum]


def construire_brut(spark, entree, brut, maximum):
    """Lit les fichiers PhysioNet une fois et les range en Parquet, avec le rang de chaque patient."""
    t = time.perf_counter()
    choisis = choisir_patients(entree, maximum)
    journal(f"lecture de {len(choisis)} fichiers patients (la première fois, c'est long : disque Docker)")
    rang = spark.createDataFrame([(stem, i) for i, (_, stem, _) in enumerate(choisis)], "patient_id string, rang int")
    lu = (spark.read.options(header=True, sep="|", nullValue="NaN").csv([chemin for _, _, chemin in choisis])
          .withColumn("_fichier", F.col("_metadata.file_path"))
          .withColumn("_ordre", F.monotonically_increasing_id())
          .withColumn("patient_id", F.regexp_extract("_fichier", r"(p\d{6})\.psv$", 1))
          .withColumn("hopital", F.when(F.col("_fichier").contains("training_setA"), "A").otherwise("B")))
    # heure_sejour = numéro de ligne dans le fichier du patient (comme l'API labo ; ICULOS n'est pas fiable pour ça)
    lu = lu.withColumn("heure_sejour", F.row_number().over(Window.partitionBy("patient_id").orderBy("_ordre")).cast("long"))
    colonnes = (["patient_id", "hopital", "heure_sejour"]
                + [nombre(k).alias(v) for k, v in CONSTANTES.items()]
                + [nombre(a).alias(a) for a in ANALYSES]
                + [nombre("Age").alias("age"), entier("Gender").alias("sexe"), entier("Unit1").alias("unit1"),
                   entier("Unit2").alias("unit2"), nombre("HospAdmTime").alias("hosp_adm_time")])
    (lu.select(*colonnes).join(rang, "patient_id").repartition(16, "patient_id")
       .write.mode("overwrite").parquet(str(brut / "donnees")))
    (brut / "meta.json").write_text(json.dumps({"patients": len(choisis)}), encoding="utf-8")
    journal(f"fichiers lus et rangés en {time.perf_counter() - t:.0f} s")


def ecrire_volume(spark, brut, dossier, n):
    t = time.perf_counter()
    sel = spark.read.parquet(str(brut / "donnees")).filter(F.col("rang") < n)
    horodatage = F.concat(
        F.date_format(F.timestamp_seconds(F.lit(BASE_UTC) + F.col("heure_sejour") * 3600), "yyyy-MM-dd'T'HH:mm:ss"),
        F.lit("+00:00"))
    commun = [F.lit(INGESTION).alias("ingestion_ts"), F.current_timestamp().alias("_ingest_time")]

    vitals = sel.select("patient_id", "heure_sejour", horodatage.alias("timestamp"), *CONSTANTES.values(), *commun)
    patients = sel.filter("heure_sejour = 1").select(
        "patient_id", "hopital", "age", "sexe", "unit1", "unit2", "hosp_adm_time", *commun)
    a_un_labo = reduce(lambda x, y: x | y, [F.col(a).isNotNull() for a in ANALYSES])
    labo = sel.filter(a_un_labo).select("patient_id", "heure_sejour", *ANALYSES, *commun)

    vitals.repartition(8, "patient_id").write.mode("overwrite").parquet(str(dossier / "vitals"))
    patients.coalesce(2).write.mode("overwrite").parquet(str(dossier / "patients"))
    labo.repartition(4, "patient_id").write.mode("overwrite").parquet(str(dossier / "labo"))

    meta = {"patients": spark.read.parquet(str(dossier / "patients")).count(),
            "lignes_vitals": spark.read.parquet(str(dossier / "vitals")).count(),
            "lignes_labo": spark.read.parquet(str(dossier / "labo")).count()}
    (dossier / "meta.json").write_text(json.dumps(meta), encoding="utf-8")     # écrit en dernier : volume complet
    journal(f"volume {n} patients prêt : {meta} en {time.perf_counter() - t:.0f} s")


def main():
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--entree", required=True)
    parseur.add_argument("--sortie", required=True)
    parseur.add_argument("--volumes", type=int, nargs="+", required=True)
    parseur.add_argument("--forcer", action="store_true")
    a = parseur.parse_args()

    sortie = Path(a.sortie)
    a_faire = [n for n in sorted(set(a.volumes)) if a.forcer or not (sortie / f"p{n}" / "meta.json").exists()]
    if not a_faire:
        journal("tous les volumes sont déjà prêts")
        return
    spark = (SparkSession.builder.appName("benchmark-preparation")
             .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "16").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    brut = sortie / "_brut"
    brut.mkdir(parents=True, exist_ok=True)
    maximum = max(a_faire)
    deja = json.loads((brut / "meta.json").read_text())["patients"] if (brut / "meta.json").exists() else 0
    if a.forcer or deja < maximum:
        construire_brut(spark, a.entree, brut, maximum)
    for n in a_faire:
        ecrire_volume(spark, brut, sortie / f"p{n}", n)
    spark.stop()


if __name__ == "__main__":
    main()
