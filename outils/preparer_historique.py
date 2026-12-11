"""Prépare l'historique d'entraînement pour Databricks.

Lit les ~40 000 fichiers PhysioNet (un par patient) et écrit 2 gros fichiers CSV, un par hôpital :
    data/historique/historique_A.csv   (entraînement)
    data/historique/historique_B.csv   (test)
Les colonnes ont les mêmes noms que la table silver_vitals, plus sepsis_label (la cible).
Une valeur non mesurée (NaN) devient une case vide.

À lancer depuis la racine du projet :  python outils/preparer_historique.py
Puis déposer les 2 fichiers dans le Volume Databricks : landing/history/
"""
import csv
from pathlib import Path

DOSSIER_DATA = Path("data")
SORTIE = DOSSIER_DATA / "historique"

# nom PhysioNet -> nom dans Silver
CONSTANTES = {"HR": "hr", "O2Sat": "o2sat", "Temp": "temp", "SBP": "sbp", "MAP": "map",
              "DBP": "dbp", "Resp": "resp"}
ANALYSES = ["BaseExcess", "HCO3", "FiO2", "pH", "PaCO2", "SaO2", "AST", "BUN", "Alkalinephos",
            "Calcium", "Chloride", "Creatinine", "Bilirubin_direct", "Glucose", "Lactate",
            "Magnesium", "Phosphate", "Potassium", "Bilirubin_total", "TroponinI", "Hct", "Hgb",
            "PTT", "WBC", "Fibrinogen", "Platelets"]
STATIQUES = {"Age": "age", "Gender": "sexe", "Unit1": "unit1", "Unit2": "unit2",
             "HospAdmTime": "hosp_adm_time"}

ENTETE = (["patient_id", "hopital", "heure_sejour"] + list(CONSTANTES.values()) + ANALYSES
          + list(STATIQUES.values()) + ["sepsis_label"])


def vide_si_nan(valeur):
    return "" if valeur in ("", "NaN") else valeur


def convertir(dossier, hopital, sortie):
    n_patients = n_lignes = n_sepsis = 0
    with open(sortie, "w", newline="", encoding="utf-8") as f:
        ecrivain = csv.writer(f)
        ecrivain.writerow(ENTETE)
        for fichier in sorted(dossier.glob("*.psv")):
            with open(fichier, encoding="utf-8") as p:
                lignes = list(csv.DictReader(p, delimiter="|"))
            n_patients += 1
            if any(l["SepsisLabel"] == "1" for l in lignes):
                n_sepsis += 1
            for heure, l in enumerate(lignes, start=1):   # heure_sejour = numéro de ligne, comme dans l'API labo
                ecrivain.writerow(
                    [fichier.stem, hopital, heure]
                    + [vide_si_nan(l[c]) for c in CONSTANTES]
                    + [vide_si_nan(l[a]) for a in ANALYSES]
                    + [vide_si_nan(l[c]) for c in STATIQUES]
                    + [l["SepsisLabel"]])
                n_lignes += 1
    print(f"hôpital {hopital} : {n_patients} patients, {n_lignes} lignes, "
          f"{n_sepsis} patients avec sepsis ({100 * n_sepsis / n_patients:.1f} %) -> {sortie}")


def main():
    SORTIE.mkdir(parents=True, exist_ok=True)
    for hopital in ("A", "B"):
        convertir(DOSSIER_DATA / f"training_set{hopital}", hopital, SORTIE / f"historique_{hopital}.csv")


if __name__ == "__main__":
    main()
