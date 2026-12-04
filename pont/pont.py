"""Pont : lit vitals.enrichis dans Kafka, regroupe les messages toutes les 30 s
et écrit un fichier par lot (un message JSON par ligne)."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "vitals.enrichis")
GROUPE = os.environ.get("KAFKA_GROUPE", "pont")
INTERVALLE = int(os.environ.get("INTERVALLE_LOT", "30"))  # secondes entre deux lots
DOSSIER_SORTIE = Path(os.environ.get("DOSSIER_SORTIE", "sortie"))

consommateur = Consumer({
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "group.id": GROUPE,                # Kafka retient où le pont s'est arrêté
    "auto.offset.reset": "earliest",   # la toute première fois : depuis le début
    "enable.auto.commit": False,       # on valide nous-mêmes, après le dépôt
})


def deposer(lot, debut):
    """Écrit le lot dans un fichier dont le nom contient l'heure du lot."""
    DOSSIER_SORTIE.mkdir(parents=True, exist_ok=True)
    nom = f"vitals_{debut:%Y%m%dT%H%M%SZ}.jsonl"
    temporaire = DOSSIER_SORTIE / (nom + ".tmp")
    with open(temporaire, "w", encoding="utf-8") as f:
        for message in lot:
            f.write(json.dumps(message, ensure_ascii=False) + "\n")
    temporaire.replace(DOSSIER_SORTIE / nom)  # le fichier n'apparaît qu'une fois complet
    return nom


def main():
    consommateur.subscribe([KAFKA_TOPIC])
    print(f"[pont] lecture de {KAFKA_TOPIC} sur {KAFKA_BOOTSTRAP}, un lot toutes les {INTERVALLE} s")
    lot = []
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
                    except ValueError:
                        print("[pont] message illisible ignoré")
            if (datetime.now(timezone.utc) - debut).total_seconds() >= INTERVALLE:
                if lot:
                    nom = deposer(lot, debut)
                    consommateur.commit(asynchronous=False)  # seulement après le dépôt réussi
                    print(f"[pont] {len(lot)} messages -> {nom}")
                lot = []
                debut = datetime.now(timezone.utc)
    except KeyboardInterrupt:
        pass
    finally:
        consommateur.close()


if __name__ == "__main__":
    main()