"""Benchmark Spark : Silver + Gold sur 1 puis 2 workers, plusieurs volumes, plusieurs répétitions.

Pour chaque combinaison (volume, nombre de workers) on répète la mesure N fois : la moyenne et l'écart-type
(fichier synthese.csv) sont bien plus fiables qu'un seul essai.

Étapes du DAG :
  1. preparer_donnees : fabrique les volumes de données à partir de PhysioNet (fait une seule fois, puis réutilisé) ;
  2. echauffer        : une exécution à blanc par volume (cache disque), enregistrée mais exclue des statistiques ;
  3. planifier        : liste toutes les mesures, dans un ordre mélangé (graine fixe) pour que la dérive de la machine
                        (chaleur, cache) ne favorise pas une configuration ;
  4. mesurer          : une exécution Spark, une seule à la fois ; chaque mesure est ajoutée à mesures.csv ;
  5. synthese         : moyenne, écart-type, accélération et efficacité par (volume, workers) dans synthese.csv.

Résultats : resultats/benchmark_spark/mesures.csv (une ligne par exécution) et synthese.csv (une ligne par configuration).
Lancer sur une machine au repos : les autres services Docker de l'hôpital faussent les temps.
"""
import csv
import json
import os
import random
import shutil
import statistics
import subprocess
import time
from collections import defaultdict, deque
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.models.param import Param

SPARK_SUBMIT = "/opt/spark/bin/spark-submit"
MASTER_CLUSTER = "spark://spark-master:7077"
SCRIPTS = Path("/opt/benchmark/spark")
DONNEES = Path("/benchmark/donnees")        # volume Docker partagé avec les workers
TRAVAIL = Path("/benchmark/travail")
RESULTATS = Path("/opt/resultats/benchmark_spark")
MESURES = RESULTATS / "mesures.csv"
SYNTHESE = RESULTATS / "synthese.csv"

MEMOIRE_EXECUTEUR = os.environ.get("MEMOIRE_EXECUTEUR", "1g")
PARTITIONS_SHUFFLE = 8                       # identique pour toutes les configurations : comparaison équitable

COLONNES_MESURES = [
    "id_experience", "echauffement", "patients", "patients_reels", "workers", "repetition", "statut",
    "debut_utc", "fin_utc", "delai_demarrage_s", "duree_silver_s", "duree_gold_s", "duree_calcul_s",
    "duree_totale_s", "lignes_vitals", "lignes_silver", "lignes_gold", "debit_lignes_s", "executeurs",
    "spark_version", "python_version", "cpu_hote", "memoire_executeur", "partitions_shuffle"]
COLONNES_SYNTHESE = [
    "id_experience", "patients", "patients_reels", "lignes_vitals", "workers", "n_mesures",
    "duree_calcul_moy_s", "duree_calcul_std_s", "duree_calcul_min_s", "duree_calcul_med_s", "duree_calcul_max_s",
    "variation_pct", "duree_silver_moy_s", "duree_gold_moy_s", "delai_demarrage_moy_s", "debit_moy_lignes_s",
    "acceleration", "efficacite"]


def ajouter_ligne(fichier, colonnes, ligne):
    fichier.parent.mkdir(parents=True, exist_ok=True)
    nouveau = not fichier.exists()
    with open(fichier, "a", newline="", encoding="utf-8") as f:
        ecrivain = csv.DictWriter(f, fieldnames=colonnes, extrasaction="ignore", restval="")
        if nouveau:
            ecrivain.writeheader()
        ecrivain.writerow(ligne)


def lancer(commande):
    """Lance une commande. Affiche en direct les lignes [prep] et [job], garde les dernières pour les erreurs.
    Renvoie (code de sortie, dictionnaire RESULTAT_JSON ou None, dernières lignes)."""
    dernieres, resultat = deque(maxlen=60), None
    with subprocess.Popen(commande, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1) as p:
        for ligne in p.stdout:
            ligne = ligne.rstrip()
            dernieres.append(ligne)
            if ligne.startswith("RESULTAT_JSON "):
                resultat = json.loads(ligne[len("RESULTAT_JSON "):])
            elif ligne.startswith(("[prep]", "[job]")):
                print(ligne, flush=True)
    return p.returncode, resultat, "\n".join(dernieres)


def options_cluster(workers):
    """Un exécuteur = 1 coeur et la même mémoire ; 'workers' = nombre d'exécuteurs autorisés pour l'application.
    Les deux workers Docker tournent toujours : avec 1 on n'utilise que l'un d'eux, avec 2 on utilise les deux."""
    reglages = {
        "spark.cores.max": workers,
        "spark.executor.cores": 1,
        "spark.executor.memory": MEMOIRE_EXECUTEUR,
        "spark.driver.memory": "768m",
        "spark.driver.host": "airflow",               # adresse sous laquelle les exécuteurs joignent le pilote
        "spark.driver.bindAddress": "0.0.0.0",
        "spark.sql.shuffle.partitions": PARTITIONS_SHUFFLE,
        "spark.sql.adaptive.enabled": "false",        # pas de réglage automatique : mêmes tâches à chaque essai
        "spark.sql.session.timeZone": "UTC",
        "spark.ui.enabled": "false",
    }
    return [x for k, v in reglages.items() for x in ("--conf", f"{k}={v}")]


def une_mesure(id_experience, patients, workers, repetition, echauffement):
    entree = DONNEES / f"p{patients}"
    if not (entree / "meta.json").exists():
        raise FileNotFoundError(f"volume {entree} absent : la tâche preparer_donnees doit réussir d'abord")
    sortie = TRAVAIL / f"{id_experience}_p{patients}_w{workers}_r{repetition}{'_chauffe' if echauffement else ''}"
    shutil.rmtree(sortie, ignore_errors=True)

    commande = [SPARK_SUBMIT, "--master", MASTER_CLUSTER, "--deploy-mode", "client", *options_cluster(workers),
                str(SCRIPTS / "job_spark.py"), "--entree", str(entree), "--sortie", str(sortie),
                "--workers", str(workers)]
    debut = time.perf_counter()
    code, resultat, fin_du_journal = lancer(commande)
    duree_totale = time.perf_counter() - debut        # tout compris : spark-submit, démarrage, calcul, arrêt
    shutil.rmtree(sortie, ignore_errors=True)

    ligne = {"id_experience": id_experience, "echauffement": int(echauffement), "patients": patients,
             "workers": workers, "repetition": repetition, "duree_totale_s": round(duree_totale, 3),
             "statut": "ok" if code == 0 and resultat else "echec", **(resultat or {})}
    if ligne["statut"] == "ok" and not (ligne["lignes_vitals"] == ligne["lignes_silver"] == ligne["lignes_gold"]):
        ligne["statut"] = "ecart_lignes"              # des lignes se sont perdues ou ajoutées : mesure inutilisable
    ajouter_ligne(MESURES, COLONNES_MESURES, ligne)

    if ligne["statut"] != "ok":
        raise RuntimeError(f"mesure {ligne['statut']} (code {code}) :\n{fin_du_journal}")
    print(f"[mesure] {patients} patients, {workers} worker(s), essai {repetition}"
          f"{' (échauffement)' if echauffement else ''} : calcul {ligne['duree_calcul_s']} s "
          f"(Silver {ligne['duree_silver_s']} s, Gold {ligne['duree_gold_s']} s), "
          f"{ligne['debit_lignes_s']} lignes/s, total {ligne['duree_totale_s']} s", flush=True)


@dag(
    dag_id="benchmark_spark",
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,                    # jamais deux exécutions en même temps : elles se fausseraient l'une l'autre
    default_args={"retries": 1, "retry_delay": timedelta(seconds=15)},
    tags=["sepsiswatch", "benchmark"],
    doc_md=__doc__,
    params={
        "repetitions": Param(5, type="integer", minimum=1, maximum=50,
                             description="Nombre de mesures par combinaison (volume, workers)"),
        "volumes_patients": Param([2000, 10000, 40336], type="array", items={"type": "integer", "minimum": 1},
                                  description="Volumes de données : nombre de patients (40336 = tout PhysioNet)"),
        "workers": Param([1, 2], type="array", items={"type": "integer", "minimum": 1, "maximum": 2},
                         description="Nombres de workers à comparer (le cluster en a 2)"),
        "graine": Param(42, type="integer", description="Graine de l'ordre aléatoire des mesures"),
        "echauffement": Param(True, type="boolean", description="Une exécution à blanc par volume avant de mesurer"),
    },
)
def benchmark_spark():

    @task(execution_timeout=timedelta(minutes=120))
    def preparer_donnees(**contexte):
        volumes = contexte["params"]["volumes_patients"]
        code, _, fin_du_journal = lancer([
            SPARK_SUBMIT, "--master", "local[4]", "--driver-memory", "1536m",
            "--conf", "spark.ui.enabled=false",
            str(SCRIPTS / "preparer_donnees.py"), "--entree", "/app/data", "--sortie", str(DONNEES),
            "--volumes", *map(str, volumes)])
        if code != 0:
            raise RuntimeError(f"préparation des données échouée (code {code}) :\n{fin_du_journal}")

    @task(execution_timeout=timedelta(minutes=60))
    def echauffer(**contexte):
        p = contexte["params"]
        if not p["echauffement"]:
            print("échauffement désactivé")
            return
        for patients in p["volumes_patients"]:
            une_mesure(contexte["ts_nodash"], patients, max(p["workers"]), 0, echauffement=True)

    @task
    def planifier(**contexte):
        p = contexte["params"]
        plan = [{"patients": n, "workers": w, "repetition": r}
                for r in range(1, p["repetitions"] + 1) for n in p["volumes_patients"] for w in p["workers"]]
        random.Random(p["graine"]).shuffle(plan)
        print(f"{len(plan)} mesures planifiées (ordre mélangé, graine {p['graine']})")
        return plan

    @task(max_active_tis_per_dag=1, execution_timeout=timedelta(minutes=40))
    def mesurer(mesure, **contexte):
        une_mesure(contexte["ts_nodash"], mesure["patients"], mesure["workers"], mesure["repetition"],
                   echauffement=False)

    @task(trigger_rule="all_done")
    def synthese(**contexte):
        id_experience = contexte["ts_nodash"]
        with open(MESURES, encoding="utf-8") as f:
            lignes = [l for l in csv.DictReader(f)
                      if l["id_experience"] == id_experience and l["echauffement"] == "0" and l["statut"] == "ok"]
        if not lignes:
            raise RuntimeError("aucune mesure valide pour cette expérience")
        groupes = defaultdict(list)
        for l in lignes:
            groupes[(int(l["patients"]), int(l["workers"]))].append(l)
        workers_ref = min(w for _, w in groupes)       # la référence de l'accélération : le plus petit nombre de workers
        moyennes_ref = {n: statistics.mean(float(l["duree_calcul_s"]) for l in g)
                        for (n, w), g in groupes.items() if w == workers_ref}

        print(f"{'patients':>9} {'workers':>7} {'n':>3} {'calcul moy (s)':>15} {'écart-type':>11} "
              f"{'accélération':>13} {'efficacité':>11} {'lignes/s':>10}")
        for (n, w), g in sorted(groupes.items()):
            durees = [float(l["duree_calcul_s"]) for l in g]
            moyenne = statistics.mean(durees)
            ecart = statistics.stdev(durees) if len(durees) > 1 else 0.0
            acceleration = moyennes_ref[n] / moyenne if n in moyennes_ref else None
            efficacite = acceleration / (w / workers_ref) if acceleration else None
            ligne = {
                "id_experience": id_experience, "patients": n, "patients_reels": g[0]["patients_reels"],
                "lignes_vitals": g[0]["lignes_vitals"], "workers": w, "n_mesures": len(g),
                "duree_calcul_moy_s": round(moyenne, 3), "duree_calcul_std_s": round(ecart, 3),
                "duree_calcul_min_s": round(min(durees), 3), "duree_calcul_med_s": round(statistics.median(durees), 3),
                "duree_calcul_max_s": round(max(durees), 3), "variation_pct": round(100 * ecart / moyenne, 1),
                "duree_silver_moy_s": round(statistics.mean(float(l["duree_silver_s"]) for l in g), 3),
                "duree_gold_moy_s": round(statistics.mean(float(l["duree_gold_s"]) for l in g), 3),
                "delai_demarrage_moy_s": round(statistics.mean(float(l["delai_demarrage_s"]) for l in g), 3),
                "debit_moy_lignes_s": round(statistics.mean(float(l["debit_lignes_s"]) for l in g), 1),
                "acceleration": round(acceleration, 3) if acceleration else "",
                "efficacite": round(efficacite, 3) if efficacite else "",
            }
            ajouter_ligne(SYNTHESE, COLONNES_SYNTHESE, ligne)
            print(f"{n:>9} {w:>7} {len(g):>3} {moyenne:>15.2f} {ecart:>11.2f} "
                  f"{(f'{acceleration:.2f}x' if acceleration else '-'):>13} "
                  f"{(f'{efficacite:.0%}' if efficacite else '-'):>11} {ligne['debit_moy_lignes_s']:>10}")
        print(f"synthèse écrite dans {SYNTHESE}")

    donnees = preparer_donnees()
    chauffe = echauffer()
    plan = planifier()
    mesures = mesurer.expand(mesure=plan)
    donnees >> chauffe >> mesures
    mesures >> synthese()


benchmark_spark()
