"""Configuration commune des tests.

pytest charge ce fichier automatiquement, avant tous les fichiers test_*.py du dossier.
"""
import os
import tempfile

import pytest

# 1. Réglages fixés AVANT le premier import de passerelle.py,
#    quel que soit le fichier de test chargé en premier.
os.environ.setdefault("SERVICE", "1")
os.environ["APPRENTISSAGE"] = "1"
os.environ["DOSSIER_ETAT"] = tempfile.mkdtemp(prefix="etat-test-")
os.environ["DOSSIER_TAMPON"] = tempfile.mkdtemp(prefix="tampon-test-")
os.environ.pop("KAFKA_BOOTSTRAP", None)


@pytest.fixture(autouse=True)
def memoire_vide():
    """Chaque test commence avec des lits et des séjours vides."""
    import passerelle
    passerelle.derniers.clear()
    passerelle.sejours.clear()
    yield