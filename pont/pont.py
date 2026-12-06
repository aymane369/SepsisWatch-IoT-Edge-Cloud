"""Pont : lit vitals.enrichis dans Kafka et, toutes les 30 s, écrit un lot de 3 fichiers JSONL :
- vitals   : les mesures des passerelles, telles quelles ;
- patients : la fiche (PostgreSQL) des patients pas encore envoyés ;
- labo     : les analyses (API labo) des heures vues dans le lot.
En plus (chemin rapide), chaque mesure est écrite dans TimescaleDB environ 1 s après son arrivée, pour Grafana.
Tous les fichiers utilisent le même identifiant déguisé que les passerelles."""
import hashlib
import hmac
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import requests
from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "vitals.enrichis")
GROUPE = os.environ.get("KAFKA_GROUPE", "pont")
INTERVALLE = int(os.environ.get("INTERVALLE_LOT", "30"))  # secondes entre deux lots
DOSSIER_SORTIE = Path(os.environ.get("DOSSIER_SORTIE", "sortie"))
LABO_URL = os.environ.get("LABO_URL", "http://labo:8000")
PSEUDO_CLE = os.environ.get("PSEUDO_CLE", "")  # la même clé que les passerelles, jamais dans Git

consommateur = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": GROUPE,                # Kafka retient où le pont s'est arrêté
    "auto.offset.reset": "earliest",   # la toute première fois : depuis le début
    "enable.auto.commit": False,       # on valide nous-mêmes, après le dépôt
})
session_labo = requests.Session()


def pseudonyme(patient_id):
    """Copie exacte de la fonction des passerelles (passerelle/passerelle.py)."""
    if not PSEUDO_CLE:
        return patient_id  # pas de clé (développement) : identifiant d'origine
    return "x" + hmac.new(PSEUDO_CLE.encode(), patient_id.encode(), hashlib.sha256).hexdigest()[:16]


def charger_carnet():
    """Lit toutes les fiches dans PostgreSQL et les range par identifiant déguisé."""
    with psycopg.connect(host=os.environ.get("POSTGRES_HOST", "postgres"),
                         user=os.environ["POSTGRES_USER"],
                         password=os.environ["POSTGRES_PASSWORD"],
                         dbname=os.environ["POSTGRES_DB"]) as connexion:
        lignes = connexion.execute(
            "SELECT patient_id, hopital, age, sexe, unit1, unit2, hosp_adm_time FROM patients").fetchall()
    carnet = {}
    for vrai_id, hopital, age, sexe, unit1, unit2, hosp_adm_time in lignes:
        carnet[pseudonyme(vrai_id)] = {
            "vrai_id": vrai_id,
            "fiche": {"hopital": hopital.strip(), "age": age, "sexe": sexe, "unit1": unit1,
                      "unit2": unit2, "hosp_adm_time": hosp_adm_time},
        }
    return carnet


def demander_labo(vrai_id, heure):
    """Demande au labo les analyses d'un patient à une heure. Une panne du labo lève une erreur."""
    reponse = session_labo.get(f"{LABO_URL}/labo/{vrai_id}", params={"heure": heure}, timeout=5)
    if reponse.status_code == 404:
        return {}  # heure absente du dossier : rien à envoyer
    reponse.raise_for_status()
    return reponse.json()["resultats"]


def ecrire(sous_dossier, nom, lignes):
    """Écrit un fichier JSONL ; il n'apparaît sous son vrai nom qu'une fois complet."""
    dossier = DOSSIER_SORTIE / sous_dossier
    dossier.mkdir(parents=True, exist_ok=True)
    temporaire = dossier / (nom + ".tmp")
    with open(temporaire, "w", encoding="utf-8") as f:
        for ligne in lignes:
            f.write(json.dumps(ligne, ensure_ascii=False) + "\n")
    temporaire.replace(dossier / nom)
# Chemin rapide : les champs du message gardés pour Grafana, dans l'ordre des colonnes de la table
CHAMPS_MESURE = ["timestamp", "patient_id", "service", "lit", "heure_sejour", "hr", "o2sat", "temp",
                 "sbp", "map", "dbp", "resp", "news2", "niveau", "risque_edge", "priorite"]
INSERTION_MESURE = """
    INSERT INTO mesures (time, patient_id, service, lit, heure_sejour, hr, o2sat, temp,
                         sbp, map, dbp, resp, news2, niveau, risque_edge, priorite)
    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    ON CONFLICT DO NOTHING"""
connexion_ts = None  # connexion à TimescaleDB, ouverte au premier besoin


def ecrire_mesures(mesures):
    """Écrit les mesures dans TimescaleDB. Renvoie celles qui restent à écrire (vide si tout est passé)."""
    global connexion_ts
    try:
        if connexion_ts is None or connexion_ts.closed:
            connexion_ts = psycopg.connect(host=os.environ.get("TIMESCALE_HOST", "timescaledb"),
                                           user=os.environ["TIMESCALE_USER"],
                                           password=os.environ["TIMESCALE_PASSWORD"],
                                           dbname=os.environ["TIMESCALE_DB"],
                                           autocommit=True, connect_timeout=3)
        with connexion_ts.cursor() as curseur:
            curseur.executemany(INSERTION_MESURE, [[m.get(c) for c in CHAMPS_MESURE] for m in mesures])
        return []
    except psycopg.Error as erreur:
        print(f"[pont] TimescaleDB indisponible, nouvel essai dans 10 s : {erreur}")
        connexion_ts = None
        return mesures[-5000:]  # on garde au plus 5000 mesures en attente



def preparer_lot(messages, carnet, deja_envoyes):
    """Construit les 3 listes du lot. Ne modifie rien tant que tout n'a pas réussi."""
    maintenant = datetime.now(timezone.utc).isoformat()
    vitals, vus = [], set()
    for m in messages:
        cle = (m.get("patient_id"), m.get("heure_sejour"))
        if cle in vus:
            continue  # doublon (même patient, même heure) : on ne le garde qu'une fois
        vus.add(cle)
        vitals.append(dict(m, ingestion_ts=maintenant))

    patients, labo, inconnus = [], [], set()
    nouveaux = set()
    for m in vitals:
        pseudo, heure = m["patient_id"], m["heure_sejour"]
        entree = carnet.get(pseudo)
        if entree is None:
            inconnus.add(pseudo)
            continue
        if pseudo not in deja_envoyes and pseudo not in nouveaux:
            nouveaux.add(pseudo)
            patients.append(dict(entree["fiche"], patient_id=pseudo, ingestion_ts=maintenant))
        resultats = demander_labo(entree["vrai_id"], heure)
        if resultats:
            labo.append(dict(resultats, patient_id=pseudo, heure_sejour=heure, ingestion_ts=maintenant))
    return vitals, patients, labo, nouveaux, inconnus


def deposer(messages, debut, carnet, deja_envoyes):
    vitals, patients, labo, nouveaux, inconnus = preparer_lot(messages, carnet, deja_envoyes)
    horodatage = f"{debut:%Y%m%dT%H%M%SZ}"
    ecrire("vitals", f"vitals_{horodatage}.jsonl", vitals)
    if patients:
        ecrire("patients", f"patients_{horodatage}.jsonl", patients)
    if labo:
        ecrire("labo", f"labo_{horodatage}.jsonl", labo)
    deja_envoyes.update(nouveaux)
    if inconnus:
        print(f"[pont] ATTENTION : {len(inconnus)} patients absents du carnet (clé différente des passerelles ?)")
    return len(vitals), len(patients), len(labo)


def main():
    carnet = charger_carnet()
    print(f"[pont] carnet : {len(carnet)} patients chargés depuis PostgreSQL")
    if not PSEUDO_CLE:
        print("[pont] ATTENTION : pas de PSEUDO_CLE, les identifiants ne sont pas déguisés")
    deja_envoyes = set()  # patients dont la fiche est déjà partie
    consommateur.subscribe([KAFKA_TOPIC])
    print(f"[pont] lecture de {KAFKA_TOPIC} sur {KAFKA_BOOTSTRAP}, un lot toutes les {INTERVALLE} s")
    lot = []
    rapide = []   # mesures pas encore écrites dans TimescaleDB
    reessai = 0   # pas de nouvel essai TimescaleDB avant ce moment (après une panne)
    debut = datetime.now(timezone.utc)
    try:
        while True:
            msg = consommateur.poll(1.0)  # attend un message au plus 1 seconde
            if msg is not None:
                if msg.error():
                    print(f"[pont] erreur Kafka : {msg.error()}")
                else:
                    try:
                        lot.append(json.loads(msg.value()))
                        rapide.append(lot[-1])
                    except ValueError:
                        print("[pont] message illisible ignoré")
            # chemin rapide : dès que la rafale est passée (ou 500 mesures en attente)
            if rapide and (msg is None or len(rapide) >= 500) and time.monotonic() >= reessai:
                rapide = ecrire_mesures(rapide)
                if rapide:
                    reessai = time.monotonic() + 10
            if (datetime.now(timezone.utc) - debut).total_seconds() >= INTERVALLE:
                if lot:
                    try:
                        n_vitals, n_patients, n_labo = deposer(lot, debut, carnet, deja_envoyes)
                    except (requests.RequestException, OSError) as erreur:
                        # labo ou disque en panne : on garde le lot, on réessaie au prochain tour
                        print(f"[pont] dépôt impossible, nouvel essai dans {INTERVALLE} s : {erreur}")
                        debut = datetime.now(timezone.utc)
                        continue
                    consommateur.commit(asynchronous=False)  # seulement après le dépôt réussi
                    print(f"[pont] lot {debut:%H:%M:%S} : {n_vitals} mesures, "
                          f"{n_patients} fiches, {n_labo} lignes de labo")
                lot = []
                debut = datetime.now(timezone.utc)
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()


if __name__ == "__main__":
    main()