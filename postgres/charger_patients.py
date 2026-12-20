"""Remplit la table patients à partir des fichiers PhysioNet (une ligne par patient).
Lit seulement la 1re ligne de chaque fichier : âge, sexe, unités et délai d'admission
ne changent pas pendant le séjour."""
import csv
import os
from pathlib import Path

import psycopg

DOSSIERS = {"A": Path("data/training_setA"), "B": Path("data/training_setB")}


def nombre(valeur):
    """Convertit le texte du fichier en nombre ; NaN (non mesuré) devient vide (NULL)."""
    return None if valeur in ("", "NaN") else float(valeur)


def entier(valeur):
    v = nombre(valeur)
    return None if v is None else int(v)


def lire_fiche(fichier, hopital):
    """La fiche d'un patient : le nom du fichier sans .psv, et les colonnes qui ne changent pas."""
    with open(fichier, encoding="utf-8") as f:
        ligne = next(csv.DictReader(f, delimiter="|"))
    return (fichier.stem, hopital, nombre(ligne["Age"]), entier(ligne["Gender"]),
            entier(ligne["Unit1"]), entier(ligne["Unit2"]), nombre(ligne["HospAdmTime"]))


def main():
    connexion = psycopg.connect(host=os.environ.get("POSTGRES_HOST", "postgres"),
                                user=os.environ["POSTGRES_USER"],
                                password=os.environ["POSTGRES_PASSWORD"],
                                dbname=os.environ["POSTGRES_DB"])
    with connexion, connexion.cursor() as cur:
        cur.execute("SELECT count(*) FROM patients")
        deja = cur.fetchone()[0]
        fichiers = [(f, h) for h, d in DOSSIERS.items() for f in sorted(d.glob("*.psv"))]
        if deja >= len(fichiers):
            print(f"[chargeur] déjà {deja} patients : rien à faire")
            return
        print(f"[chargeur] lecture de {len(fichiers)} fichiers...")
        fiches = [lire_fiche(f, h) for f, h in fichiers]
        cur.executemany(
            "INSERT INTO patients VALUES (%s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT (patient_id) DO NOTHING", fiches)
        cur.execute("SELECT hopital, count(*) FROM patients GROUP BY hopital ORDER BY hopital")
        print("[chargeur] patients par hôpital :", dict(cur.fetchall()))


if __name__ == "__main__":
    main()