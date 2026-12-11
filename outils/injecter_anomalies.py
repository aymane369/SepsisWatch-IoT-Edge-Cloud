"""Test de robustesse : fabrique un fichier de mesures contenant des anomalies, pour montrer que Silver les détecte.

Usage :  python outils/injecter_anomalies.py            écrit dans sortie/vitals ; le conteneur d'envoi le transmet à Databricks
         python outils/injecter_anomalies.py --sortie un/dossier

Le fichier  vitals_anomalies_<date>.jsonl  contient 5 lignes, construites à partir d'une vraie mesure :

  1. une copie exacte de la vraie mesure                -> doublon : Silver n'en garde qu'une        (vitals_duplicates_removed + 1)
  2. une mesure sans patient_id                          -> rejetée, motif « patient_id manquant »    (vitals_rejected_rows + 1)
  3. une mesure dont l'horodatage est illisible          -> rejetée, motif « timestamp illisible »    (vitals_rejected_rows + 1)
  4. une mesure avec heure_sejour = 0                    -> rejetée, motif « heure_sejour manquante ou < 1 » (vitals_rejected_rows + 1)
  5. une mesure avec hr = 999 (patient fictif)           -> hr devient NULL, comptée                  (out_of_range_hr + 1)
                                                            (et vitals_without_patient_record + 1 : ce patient n'a pas de fiche)

Après avoir relancé le cycle Bronze -> Silver -> Gold, lire la table silver_quality et silver_vitals_rejects.

Nettoyage (Databricks) : supprimer ces lignes de Bronze, puis relancer Silver et Gold, pour ne pas garder de patient fictif :
    DELETE FROM workspace.sepsiswatch.bronze_vitals WHERE _source_file LIKE '%vitals_anomalies_%'
"""
import argparse
import json
from datetime import datetime, timezone
from pathlib import Path


def vraie_mesure(dossier):
    """La première mesure du plus récent fichier vitals non vide."""
    for fichier in sorted((f for f in dossier.glob("vitals_*.jsonl") if "anomalies" not in f.name), reverse=True):
        for ligne in fichier.read_text(encoding="utf-8").splitlines():
            if ligne.strip():
                return json.loads(ligne)
    raise SystemExit(f"aucun fichier vitals_*.jsonl avec des mesures dans {dossier}")


def anomalies(base):
    maintenant = datetime.now(timezone.utc).isoformat()
    return [
        dict(base),                                                                     # 1. doublon exact
        dict(base, patient_id=None),                                                    # 2. sans patient
        dict(base, patient_id="xANOMALIE0000002", timestamp="pas une date"),            # 3. horodatage illisible
        dict(base, patient_id="xANOMALIE0000003", heure_sejour=0),                      # 4. heure invalide
        dict(base, patient_id="xANOMALIE0000001", heure_sejour=1, hr=999.0,
             timestamp=maintenant, ingestion_ts=maintenant),                            # 5. valeur hors plage
    ]


def main():
    parseur = argparse.ArgumentParser()
    parseur.add_argument("--sortie", default="sortie/vitals", help="dossier où écrire le fichier")
    dossier = Path(parseur.parse_args().sortie)
    lignes = anomalies(vraie_mesure(dossier))
    nom = f"vitals_anomalies_{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}.jsonl"
    temporaire = dossier / (nom + ".tmp")
    temporaire.write_text("".join(json.dumps(l, ensure_ascii=False) + "\n" for l in lignes), encoding="utf-8")
    temporaire.replace(dossier / nom)       # le fichier n'apparaît sous son vrai nom qu'une fois complet
    print(f"{len(lignes)} lignes écrites dans {dossier / nom}")
    print("Attendu après le prochain cycle : doublons +1, lignes rejetées +3, hr hors plage +1, mesures sans fiche +1.")


if __name__ == "__main__":
    main()
