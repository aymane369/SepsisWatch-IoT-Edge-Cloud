"""Charge des constantes et des fonctions directement depuis un notebook Databricks du dossier databricks/.

Les notebooks lisent des tables quand on les exécute : on ne peut pas les importer tels quels. Ici on lit le fichier,
on garde SEULEMENT les constantes et les fonctions demandées, et on les exécute. Ainsi le benchmark utilise
exactement le même code que Databricks : si on modifie 03_gold.py, le benchmark en tient compte sans copie.
"""
import ast
from pathlib import Path

from pyspark.sql import functions as F
from pyspark.sql.window import Window


def charger_du_notebook(fichier, constantes=(), fonctions=()):
    fichier = Path(fichier)
    arbre = ast.parse(fichier.read_text(encoding="utf-8"))
    gardes = []
    for noeud in arbre.body:
        if isinstance(noeud, ast.Assign) and any(isinstance(c, ast.Name) and c.id in constantes
                                                 for c in noeud.targets):
            gardes.append(noeud)
        elif isinstance(noeud, ast.FunctionDef) and noeud.name in fonctions:
            gardes.append(noeud)
    espace = {"F": F, "Window": Window}
    exec(compile(ast.Module(body=gardes, type_ignores=[]), str(fichier), "exec"), espace)
    manquants = [nom for nom in (*constantes, *fonctions) if nom not in espace]
    if manquants:
        raise SystemExit(f"introuvable dans {fichier} : {manquants}")
    return espace
