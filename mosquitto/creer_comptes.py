"""Crée les comptes MQTT : un mot de passe par client, gardé dans .env, et le fichier passwd de Mosquitto.
Crée aussi PSEUDO_CLE, la clé de pseudonymisation des patient_id, si elle n'existe pas encore.
À lancer depuis la racine du projet : python mosquitto/creer_comptes.py"""
import secrets
import subprocess
from pathlib import Path

COMPTES = {
    "simulateur": "MQTT_MDP_SIMULATEUR",
    "passerelle-1": "MQTT_MDP_PASSERELLE_1",
    "passerelle-2": "MQTT_MDP_PASSERELLE_2",
    "passerelle-3": "MQTT_MDP_PASSERELLE_3",
    "passerelle-4": "MQTT_MDP_PASSERELLE_4",
    "nodered": "MQTT_MDP_NODERED",
    "sante": "MQTT_MDP_SANTE",
    "admin": "MQTT_MDP_ADMIN",
}

# 1. Un mot de passe par compte, ajouté à .env s'il n'existe pas encore
env = Path(".env")
lignes = env.read_text(encoding="utf-8-sig").splitlines() if env.exists() else []
valeurs = dict(l.split("=", 1) for l in lignes if "=" in l and not l.startswith("#"))
for var in COMPTES.values():
    if not valeurs.get(var):
        valeurs[var] = secrets.token_hex(16)
        lignes.append(f"{var}={valeurs[var]}")

# 2. La clé qui pseudonymise les patient_id avant l'envoi vers Kafka.
#    Créée une seule fois : si on la changeait, un même patient aurait un autre pseudonyme.
if not valeurs.get("PSEUDO_CLE"):
    valeurs["PSEUDO_CLE"] = secrets.token_hex(32)
    lignes.append(f"PSEUDO_CLE={valeurs['PSEUDO_CLE']}")
env.write_text("\n".join(lignes) + "\n", encoding="utf-8")

# 3. Le fichier passwd de Mosquitto (mots de passe hachés), créé avec l'outil officiel mosquitto_passwd
dossier = Path("mosquitto/config").resolve()
# On repart d'un fichier vide à chaque fois : mosquitto_passwd -c refuse d'écraser un fichier existant.
# Les mots de passe ne changent pas, ils viennent de .env.
commandes = "rm -f /m/passwd && " + " && ".join(
    f"mosquitto_passwd {'-c ' if i == 0 else ''}-b /m/passwd {nom} {valeurs[var]}"
    for i, (nom, var) in enumerate(COMPTES.items()))
# Mosquitto ne tourne pas en administrateur : les fichiers doivent appartenir à son utilisateur
commandes += " && chown mosquitto:mosquitto /m/passwd /m/acl && chmod 0700 /m/passwd /m/acl"
subprocess.run(["docker", "run", "--rm", "-v", f"{dossier}:/m", "eclipse-mosquitto:2", "sh", "-c", commandes],
               check=True)
print("Comptes créés :", ", ".join(COMPTES))