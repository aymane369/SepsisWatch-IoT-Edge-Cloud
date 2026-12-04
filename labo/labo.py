"""API labo : simule le système du laboratoire de l'hôpital.
Pour un patient et une heure de séjour, elle renvoie seulement les analyses réellement
mesurées à cette heure-là, jamais celles des heures suivantes (pas de « futur »)."""
import csv
import os
from functools import lru_cache
from pathlib import Path

from fastapi import FastAPI, HTTPException, Path as Chemin, Query

DOSSIER_DATA = Path(os.environ.get("DOSSIER_DATA", "data"))
DOSSIERS = [DOSSIER_DATA / "training_setA", DOSSIER_DATA / "training_setB"]

# Les 26 analyses de labo du fichier PhysioNet (même nom, même orthographe)
ANALYSES = ["BaseExcess", "HCO3", "FiO2", "pH", "PaCO2", "SaO2", "AST", "BUN", "Alkalinephos",
            "Calcium", "Chloride", "Creatinine", "Bilirubin_direct", "Glucose", "Lactate",
            "Magnesium", "Phosphate", "Potassium", "Bilirubin_total", "TroponinI", "Hct", "Hgb",
            "PTT", "WBC", "Fibrinogen", "Platelets"]

app = FastAPI(title="API labo SepsisWatch")


@lru_cache(maxsize=500)
def lire_patient(patient_id):
    """Lit le fichier du patient. Les 500 derniers patients demandés restent en mémoire."""
    for dossier in DOSSIERS:
        fichier = dossier / f"{patient_id}.psv"
        if fichier.exists():
            with open(fichier, encoding="utf-8") as f:
                return list(csv.DictReader(f, delimiter="|"))
    return None


def analyses_mesurees(ligne):
    """Garde seulement les analyses réellement mesurées (on enlève les NaN)."""
    return {a: float(ligne[a]) for a in ANALYSES if ligne[a] not in ("", "NaN")}


@app.get("/sante")
def sante():
    """Pour que Docker vérifie que le labo répond."""
    return {"etat": "ok"}


@app.get("/labo/{patient_id}")
def labo(patient_id: str = Chemin(pattern=r"^p\d{6}$"), heure: int = Query(ge=1)):
    """Résultats du patient à l'heure demandée (heure = numéro de ligne du fichier, à partir de 1)."""
    lignes = lire_patient(patient_id)
    if lignes is None:
        raise HTTPException(status_code=404, detail="patient inconnu")
    if heure > len(lignes):
        raise HTTPException(status_code=404, detail=f"heure {heure} absente du dossier")
    return {"patient_id": patient_id, "heure_sejour": heure,
            "resultats": analyses_mesurees(lignes[heure - 1])}