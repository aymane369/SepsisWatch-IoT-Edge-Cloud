"""Envoie en continu les fichiers du pont (sortie/) vers le Volume Databricks, avec le SDK Databricks.

Chaque fichier n'est envoyé qu'une fois : la liste des fichiers déjà envoyés est gardée dans sortie/.envoye.json.
Les fichiers sont envoyés dans l'ordre patients, labo, vitals. Un fichier .tmp (pas fini) n'est jamais envoyé.
Si le réseau tombe, le script réessaie au tour suivant, sans rien perdre ni envoyer deux fois.

Identifiants : DATABRICKS_HOST et DATABRICKS_TOKEN, lus dans le fichier .env (jamais dans Git).
Installation :  pip install databricks-sdk
Lancement   :  python outils/envoyer_databricks.py            (en continu, Ctrl+C pour arrêter)
               python outils/envoyer_databricks.py --une-fois (un seul passage)
"""
import json
import os
import sys
import time
from pathlib import Path

from databricks.sdk import WorkspaceClient

ORDRE = ["patients", "labo", "vitals"]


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
DOSSIER = Path(os.environ.get("DOSSIER_SORTIE", "sortie"))
VOLUME = os.environ.get("DATABRICKS_VOLUME", "/Volumes/workspace/sepsiswatch/landing")
INTERVALLE = int(os.environ.get("INTERVALLE_ENVOI", "10"))   # secondes entre deux passages
ETAT = DOSSIER / ".envoye.json"


def charger_etat():
    return set(json.loads(ETAT.read_text(encoding="utf-8"))) if ETAT.exists() else set()


def sauver_etat(deja):
    ETAT.write_text(json.dumps(sorted(deja)), encoding="utf-8")


def un_passage(w, deja):
    """Envoie les nouveaux fichiers. Renvoie le nombre de fichiers envoyés."""
    envoyes = 0
    for sous_dossier in ORDRE:
        for fichier in sorted((DOSSIER / sous_dossier).glob("*.jsonl")):
            cle = f"{sous_dossier}/{fichier.name}"
            if cle in deja:
                continue
            with open(fichier, "rb") as contenu:
                w.files.upload(f"{VOLUME}/{sous_dossier}/{fichier.name}", contenu, overwrite=True)
            deja.add(cle)
            sauver_etat(deja)     # on note chaque fichier tout de suite : un plantage ne fait rien renvoyer
            envoyes += 1
    return envoyes


def main():
    if not os.environ.get("DATABRICKS_HOST") or not os.environ.get("DATABRICKS_TOKEN"):
        sys.exit("DATABRICKS_HOST et DATABRICKS_TOKEN doivent être dans le fichier .env")
    w = WorkspaceClient()
    w.files.get_directory_metadata(f"{VOLUME}/vitals")   # échoue tout de suite si l'adresse, le jeton ou le chemin sont faux
    print(f"[envoi] connecté à Databricks, destination : {VOLUME}")
    deja = charger_etat()
    une_fois = "--une-fois" in sys.argv
    try:
        while True:
            try:
                n = un_passage(w, deja)
                if n:
                    print(f"[envoi] {n} fichiers envoyés ({len(deja)} au total)")
            except Exception as erreur:      # réseau, quota, jeton expiré : on réessaie au prochain tour
                print(f"[envoi] échec, nouvel essai dans {INTERVALLE} s : {erreur}")
            if une_fois:
                break
            time.sleep(INTERVALLE)
    except KeyboardInterrupt:
        print("[envoi] arrêt")


if __name__ == "__main__":
    main()
