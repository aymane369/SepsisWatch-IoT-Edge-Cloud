"""Récupère les prédictions exportées par Databricks (07_score_live.py) dans le Volume
et les insère dans la table `predictions` de TimescaleDB pour Grafana.

Utilise exactement le même jeton Databricks `files` (lecture + écriture) que `envoi-databricks`.
Chaque fichier JSONL n'est importé qu'une fois (suivi dans `sortie/.predictions_recues.json`),
et l'insertion SQL est idempotente (`ON CONFLICT DO NOTHING`).
"""
import json
import os
import sys
import time
from pathlib import Path

import psycopg
from databricks.sdk import WorkspaceClient


def lire_env(chemin=".env"):
    """Ajoute les variables du fichier .env à l'environnement (sans écraser celles déjà définies)."""
    fichier = Path(chemin)
    if not fichier.exists():
        return
    for ligne in fichier.read_text(encoding="utf-8-sig").splitlines():
        if "=" in ligne and not ligne.lstrip().startswith("#"):
            cle, valeur = ligne.split("=", 1)
            os.environ.setdefault(cle.strip(), valeur.strip())


lire_env()
DOSSIER_SORTIE = Path(os.environ.get("DOSSIER_SORTIE", "sortie"))
VOLUME = os.environ.get("DATABRICKS_VOLUME", "/Volumes/workspace/sepsiswatch/landing")
REMOTE_DIR = f"{VOLUME}/predictions"
INTERVALLE = int(os.environ.get("INTERVALLE_PREDICTIONS", "15"))
ETAT = DOSSIER_SORTIE / ".predictions_recues.json"
TAILLE_LOT = 5000   # lignes insérées à la fois

INSERTION = """
    INSERT INTO predictions (time, patient_id, service, lit, heure_sejour,
                             risque, alerte, modele_version, shap_top3)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT DO NOTHING"""

CHAMPS = ["time", "patient_id", "service", "lit", "heure_sejour",
          "risque", "alerte", "modele_version", "shap_top3"]


def charger_etat():
    if not ETAT.exists():
        return set()
    return set(json.loads(ETAT.read_text(encoding="utf-8")))


def sauver_etat(deja):
    ETAT.parent.mkdir(parents=True, exist_ok=True)
    tmp = ETAT.with_suffix(".tmp")
    tmp.write_text(json.dumps(sorted(deja)), encoding="utf-8")
    tmp.replace(ETAT)


def connecter_timescale():
    return psycopg.connect(
        host=os.environ.get("TIMESCALE_HOST", "timescaledb"),
        user=os.environ["TIMESCALE_USER"],
        password=os.environ["TIMESCALE_PASSWORD"],
        dbname=os.environ["TIMESCALE_DB"],
        autocommit=True,
        connect_timeout=5,
    )


def assurer_schema(conn):
    """Migration douce : ajoute `shap_top3` sur un volume TimescaleDB déjà initialisé, puis la vue des alarmes."""
    with conn.cursor() as cur:
        cur.execute("ALTER TABLE predictions ADD COLUMN IF NOT EXISTS shap_top3 TEXT;")
    try:
        with conn.cursor() as cur:
            cur.execute((Path(__file__).parent / "alarmes_cloud.sql").read_text(encoding="utf-8"))
    except (OSError, psycopg.Error) as erreur:
        # La vue ne sert qu'à Grafana : son échec ne doit pas bloquer l'import des prédictions.
        print(f"[predictions] vue alarmes_cloud non créée : {erreur}")


def parser_jsonl(texte):
    """Parse un texte JSONL en lignes valides (ignore les lignes vides)."""
    lignes = []
    for raw in texte.splitlines():
        raw = raw.strip()
        if not raw:
            continue
        obj = json.loads(raw)
        if not obj.get("patient_id") or obj.get("heure_sejour") is None or not obj.get("time"):
            continue
        lignes.append([obj.get(c) for c in CHAMPS])
    return lignes


def lots_de_lignes(flux, taille=TAILLE_LOT, octets=1 << 20):
    """Lit le fichier par morceaux et rend des lots de lignes : un gros fichier ne tient pas
    dans la mémoire du conteneur (128 Mo)."""
    reste, lot = b"", []
    while morceau := flux.read(octets):
        *completes, reste = (reste + morceau).split(b"\n")
        for ligne in completes:
            lot.append(ligne.decode("utf-8"))
            if len(lot) == taille:
                yield "\n".join(lot)
                lot = []
    if reste:
        lot.append(reste.decode("utf-8"))
    if lot:
        yield "\n".join(lot)


def un_passage(w, conn, deja):
    """Télécharge les nouveaux fichiers JSONL de prédictions et les insère dans TimescaleDB."""
    try:
        entries = list(w.files.list_directory_contents(REMOTE_DIR))
    except Exception as erreur:
        # Le dossier n'existe peut-être pas encore avant le premier run de 07_score_live.py
        msg = str(erreur).lower()
        if "not_found" in msg or "does not exist" in msg or "is not found" in msg:
            return 0, 0
        raise

    fichiers = sorted(
        (e for e in entries
         if not e.is_directory and e.name.endswith(".jsonl") and e.name not in deja),
        key=lambda e: e.name,
    )
    nb_fichiers = 0
    nb_lignes = 0
    for f in fichiers:
        resp = w.files.download(f.path)
        for texte in lots_de_lignes(resp.contents):
            rows = parser_jsonl(texte)
            if rows:
                with conn.transaction(), conn.cursor() as cur:
                    cur.executemany(INSERTION, rows)
            nb_lignes += len(rows)
        deja.add(f.name)
        sauver_etat(deja)
        nb_fichiers += 1
    return nb_fichiers, nb_lignes


def main():
    if not os.environ.get("DATABRICKS_HOST") or not os.environ.get("DATABRICKS_TOKEN"):
        sys.exit("DATABRICKS_HOST et DATABRICKS_TOKEN doivent être dans le fichier .env")

    w = WorkspaceClient()
    deja = charger_etat()
    conn = None
    une_fois = "--une-fois" in sys.argv
    print(f"[predictions] écoute de {REMOTE_DIR} toutes les {INTERVALLE} s")

    try:
        while True:
            try:
                if conn is None or conn.closed:
                    conn = connecter_timescale()
                    assurer_schema(conn)
                n_f, n_l = un_passage(w, conn, deja)
                if n_f:
                    print(f"[predictions] {n_f} fichier(s), {n_l} prédiction(s) insérée(s) dans TimescaleDB")
            except psycopg.Error as erreur:
                print(f"[predictions] TimescaleDB indisponible, nouvel essai dans {INTERVALLE} s : {erreur}")
                conn = None
            except Exception as erreur:
                print(f"[predictions] échec Databricks, nouvel essai dans {INTERVALLE} s : {erreur}")
            if une_fois:
                break
            time.sleep(INTERVALLE)
    except KeyboardInterrupt:
        print("[predictions] arrêt")
    finally:
        if conn is not None and not conn.closed:
            conn.close()


if __name__ == "__main__":
    main()
