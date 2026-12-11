"""Construit la présentation de l'équipe : le rôle P3 (Databricks).

Usage :  python presentation/construire_presentation.py        (nécessite : pip install python-pptx)
Écrit presentation/SepsisWatch_P3_Databricks.pptx.

La diapositive « Résultats du banc d'essai » lit resultats/benchmark_spark/synthese.csv. Tant que ce fichier n'existe pas,
elle indique que les résultats sont à insérer : relancer ce script après l'expérience suffit à la remplir.
"""
import csv
from pathlib import Path

from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, MSO_AUTO_SIZE, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.util import Inches, Pt
from lxml import etree

DOSSIER = Path(__file__).resolve().parent
SORTIE = DOSSIER / "SepsisWatch_P3_Databricks.pptx"
SYNTHESE = DOSSIER.parent / "resultats" / "benchmark_spark" / "synthese.csv"

NAVY, TEAL, TEAL_CLAIR, AMBRE = "12263F", "0F766E", "D5ECE8", "B45309"
GRIS_FOND, GRIS_LIGNE, TEXTE, DISCRET, BLANC = "F3F5F8", "D8DEE6", "1F2937", "5B6472", "FFFFFF"
BRONZE, ARGENT, OR = "A4592A", "6B7785", "B58A12"
POLICE = "Calibri"


def rgb(hexa):
    return RGBColor.from_string(hexa)


# ------------------------------------------------------------------ briques de mise en page
def remplir(cadre, paragraphes, taille=16, couleur=TEXTE, gras=False, align=PP_ALIGN.LEFT,
            ancre=MSO_ANCHOR.TOP, puces=False, espace_apres=6):
    """paragraphes : une chaîne, ou une liste de chaînes / de listes de (texte, gras[, couleur[, taille]])."""
    cadre.clear()
    cadre.word_wrap = True
    cadre.auto_size = MSO_AUTO_SIZE.NONE
    cadre.vertical_anchor = ancre
    cadre.margin_left = cadre.margin_right = Inches(0.08)
    cadre.margin_top = cadre.margin_bottom = Inches(0.04)
    if isinstance(paragraphes, str):
        paragraphes = [paragraphes]
    for i, para in enumerate(paragraphes):
        p = cadre.paragraphs[0] if i == 0 else cadre.add_paragraph()
        p.alignment = align
        p.space_after = Pt(espace_apres)
        morceaux = [(para, gras)] if isinstance(para, str) else para
        for morceau in morceaux:
            texte, en_gras = morceau[0], morceau[1]
            run = p.add_run()
            run.text = texte
            run.font.name = POLICE
            run.font.size = Pt(morceau[3] if len(morceau) > 3 else taille)
            run.font.bold = en_gras
            run.font.color.rgb = rgb(morceau[2] if len(morceau) > 2 and morceau[2] else couleur)
        if puces:
            ppr = p._p.get_or_add_pPr()
            ppr.set("marL", "285750")
            ppr.set("indent", "-285750")
            for ancien in ppr.findall(qn("a:buChar")):
                ppr.remove(ancien)
            puce = etree.SubElement(ppr, qn("a:buChar"))
            puce.set("char", "•")


def texte(diapo, x, y, w, h, paragraphes, **options):
    boite = diapo.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    remplir(boite.text_frame, paragraphes, **options)
    return boite


def boite(diapo, x, y, w, h, fond, paragraphes=None, ligne=None, forme=MSO_SHAPE.ROUNDED_RECTANGLE,
          pointille=False, **options):
    forme_ = diapo.shapes.add_shape(forme, Inches(x), Inches(y), Inches(w), Inches(h))
    if forme == MSO_SHAPE.ROUNDED_RECTANGLE:
        forme_.adjustments[0] = 0.08
    forme_.shadow.inherit = False
    if fond is None:
        forme_.fill.background()
    else:
        forme_.fill.solid()
        forme_.fill.fore_color.rgb = rgb(fond)
    if ligne:
        forme_.line.color.rgb = rgb(ligne)
        forme_.line.width = Pt(1.25)
        if pointille:
            forme_.line.dash_style = 4          # tirets
    else:
        forme_.line.fill.background()
    if paragraphes is not None:
        options.setdefault("align", PP_ALIGN.CENTER)
        options.setdefault("ancre", MSO_ANCHOR.MIDDLE)
        remplir(forme_.text_frame, paragraphes, **options)
    return forme_


def fleche(diapo, x, y, w=0.4, h=0.3, couleur=DISCRET, forme=MSO_SHAPE.RIGHT_ARROW):
    f = diapo.shapes.add_shape(forme, Inches(x), Inches(y), Inches(w), Inches(h))
    f.shadow.inherit = False
    f.fill.solid()
    f.fill.fore_color.rgb = rgb(couleur)
    f.line.fill.background()
    return f


def tuile(diapo, x, y, w, h, valeur, libelle, couleur=TEAL, taille=34):
    boite(diapo, x, y, w, h, GRIS_FOND)
    texte(diapo, x + 0.1, y + 0.08, w - 0.2, h * 0.55, [[(valeur, True, couleur, taille)]], ancre=MSO_ANCHOR.MIDDLE,
          espace_apres=0)
    texte(diapo, x + 0.1, y + h * 0.58, w - 0.2, h * 0.38, libelle, taille=13, couleur=DISCRET, espace_apres=0)


def tableau(diapo, x, y, largeurs, lignes, taille=13, hauteur=0.4, alignements=None, derniere_en_gras=False,
            hauteur_entete=None):
    hauteur_entete = hauteur_entete or hauteur
    forme = diapo.shapes.add_table(len(lignes), len(largeurs), Inches(x), Inches(y),
                                   Inches(sum(largeurs)), Inches(hauteur * (len(lignes) - 1) + hauteur_entete))
    tab = forme.table
    for j, l in enumerate(largeurs):
        tab.columns[j].width = Inches(l)
    for i, ligne in enumerate(lignes):
        tab.rows[i].height = Inches(hauteur_entete if i == 0 else hauteur)
        for j, valeur in enumerate(ligne):
            cellule = tab.cell(i, j)
            cellule.margin_left = cellule.margin_right = Inches(0.08)
            cellule.margin_top = cellule.margin_bottom = Inches(0.03)
            cellule.vertical_anchor = MSO_ANCHOR.MIDDLE
            entete = i == 0
            dernier = derniere_en_gras and i == len(lignes) - 1
            cellule.fill.solid()
            cellule.fill.fore_color.rgb = rgb(NAVY if entete else (TEAL_CLAIR if dernier else (BLANC if i % 2 else GRIS_FOND)))
            align = (alignements[j] if alignements else PP_ALIGN.LEFT)
            remplir(cellule.text_frame, [[(str(valeur), entete or dernier, BLANC if entete else TEXTE)]],
                    taille=taille, align=align, ancre=MSO_ANCHOR.MIDDLE, espace_apres=0)
            cellule.margin_left = cellule.margin_right = Inches(0.08)
    return forme


# ------------------------------------------------------------------ diapositives
def nouvelle(prs, titre, notes, fond=None, numero=None):
    diapo = prs.slides.add_slide(prs.slide_layouts[5])             # « Titre seul » : le titre reste un vrai titre
    if fond:
        diapo.background.fill.solid()
        diapo.background.fill.fore_color.rgb = rgb(fond)
    t = diapo.shapes.title
    t.left, t.top, t.width, t.height = Inches(0.6), Inches(0.4), Inches(12.1), Inches(1.05)
    remplir(t.text_frame, [[(titre, True, NAVY if not fond else BLANC, 28)]], ancre=MSO_ANCHOR.MIDDLE, espace_apres=0)
    diapo.notes_slide.notes_text_frame.text = notes
    if numero:
        texte(diapo, 0.6, 7.02, 8, 0.3, "SepsisWatch · équipe 12 · P3 Databricks", taille=11, couleur=DISCRET,
              espace_apres=0)
        texte(diapo, 11.7, 7.02, 1.0, 0.3, str(numero), taille=11, couleur=DISCRET, align=PP_ALIGN.RIGHT,
              espace_apres=0)
    return diapo


def diapo_titre(prs):
    d = nouvelle(prs, "Databricks : du fichier du pont aux variables du modèle", fond=NAVY, notes=(
        "PITCH (1 minute) : Mon rôle, P3, c'est de transformer ce que le pont envoie en variables prêtes pour le modèle de P4, "
        "dans Databricks. Les fichiers arrivent, Databricks les range sans les modifier (Bronze), les nettoie et les joint "
        "(Silver), puis calcule 109 variables sans jamais regarder le futur (Gold). Tout se relance automatiquement. "
        "J'ai aussi construit un banc d'essai local pour mesurer le passage de 1 à 2 workers Spark, répété plusieurs fois "
        "pour avoir une moyenne. Je vous montre ce qui marche, les chiffres, et ce dont j'ai besoin de vous."))
    t = d.shapes.title
    t.top, t.height, t.width = Inches(2.2), Inches(1.9), Inches(8.3)
    remplir(t.text_frame, [[("Databricks : du fichier du pont aux variables du modèle", True, BLANC, 40)]],
            ancre=MSO_ANCHOR.TOP, espace_apres=0)
    texte(d, 0.6, 4.35, 8.3, 0.5, "SepsisWatch · équipe 12 · rôle P3", taille=22, couleur="9FD8CF", espace_apres=0)
    texte(d, 0.6, 5.0, 8.3, 0.4, "Présentation à l'équipe · décembre 2026", taille=16, couleur="B6C2D1", espace_apres=0)
    for i, (couleur, nom) in enumerate([(BRONZE, "Bronze"), (ARGENT, "Silver"), (OR, "Gold")]):
        boite(d, 9.6 + 0.0, 1.9 + i * 1.5, 2.9, 1.2, couleur, [[(nom, True, BLANC, 26)]], forme=MSO_SHAPE.ROUNDED_RECTANGLE)


def diapo_position(prs, n):
    d = nouvelle(prs, "P3 reçoit les fichiers du pont et livre les variables au modèle", numero=n, notes=(
        "Voici où je me place dans la chaîne. À gauche, l'hôpital : P1 produit les mesures et les alertes, P2 les range dans Kafka "
        "et le pont les regroupe en fichiers. Un conteneur envoie ces fichiers dans Databricks. Chez moi, ils passent par trois "
        "étapes, Bronze, Silver, Gold. À la fin, P4 entraîne et applique son modèle sur la table Gold, et les prédictions "
        "reviennent vers Grafana par le pont. Trois choses à retenir : l'entrée, la sortie, et la règle d'or : jamais de futur."))
    boite(d, 0.6, 2.1, 2.5, 2.1, GRIS_FOND, [[("Hôpital (local)", True, NAVY, 17)],
                                              "P1 : capteurs, passerelles Edge", "P2 : Kafka, PostgreSQL, API labo, pont"],
          ligne=GRIS_LIGNE, taille=14)
    fleche(d, 3.2, 2.95, 0.6, 0.35, TEAL)
    texte(d, 3.0, 3.35, 1.0, 0.5, "SDK + jeton", taille=12, couleur=DISCRET, align=PP_ALIGN.CENTER)
    boite(d, 3.95, 1.8, 6.6, 2.7, TEAL_CLAIR)
    texte(d, 4.1, 1.85, 4.0, 0.4, [[("Databricks · P3", True, TEAL, 15)]])
    for i, (nom, sous, fond, txt) in enumerate([("Volume", "landing", BLANC, NAVY), ("Bronze", "brut", BRONZE, BLANC),
                                                 ("Silver", "nettoyé, joint", ARGENT, BLANC), ("Gold", "variables", OR, BLANC)]):
        x = 4.1 + i * 1.62
        boite(d, x, 2.5, 1.4, 1.6, fond, [[(nom, True, txt, 17)], [(sous, False, txt, 13)]], ligne=GRIS_LIGNE if fond == BLANC else None)
        if i < 3:
            fleche(d, x + 1.43, 3.17, 0.17, 0.26, DISCRET)
    fleche(d, 10.65, 2.95, 0.45, 0.35, TEAL)
    boite(d, 11.15, 2.1, 1.6, 2.1, GRIS_FOND, [[("P4", True, NAVY, 17)], "modèle LightGBM"], ligne=GRIS_LIGNE, taille=14)
    texte(d, 4.0, 4.6, 8.7, 0.4, "Retour : prédictions Databricks → pont (P2) → Grafana (P4)", taille=14, couleur=DISCRET)
    for i, (lib, val) in enumerate([("Entrée", "3 types de fichiers JSONL : vitals, patients, labo"),
                                    ("Sortie", "gold_features : 109 variables par patient et par heure"),
                                    ("Règle d'or", "Jamais de futur dans les variables")]):
        x = 0.6 + i * 4.1
        boite(d, x, 5.35, 3.9, 1.3, GRIS_FOND)
        texte(d, x + 0.1, 5.42, 3.7, 0.35, [[(lib, True, TEAL, 14)]], espace_apres=0)
        texte(d, x + 0.1, 5.8, 3.7, 0.8, val, taille=16, espace_apres=0)


def diapo_contrat(prs, n):
    d = nouvelle(prs, "Le contrat avec P2 : trois types de fichiers, une clé commune", numero=n, notes=(
        "Ce contrat a été fixé avec P2. Le pont dépose trois sortes de fichiers JSONL, un objet JSON par ligne : les mesures, "
        "les fiches patients, et le labo. La clé qui permet de tout relier, c'est le patient pseudonymisé et l'heure de séjour, "
        "qui est le numéro de ligne dans le fichier du patient. Deux garanties contre la fuite : l'étiquette sepsis n'est jamais "
        "envoyée, et le labo n'est donné qu'à l'heure où l'analyse est mesurée."))
    tableau(d, 0.6, 1.8, [1.5, 4.6, 3.2], [
        ["Fichier", "Contenu", "Une ligne par…"],
        ["vitals", "7 constantes, score NEWS2, risque Edge", "mesure (patient, heure)"],
        ["patients", "âge, sexe, unités, délai d'admission", "patient (renvoyée si le pont redémarre)"],
        ["labo", "26 analyses, seulement celles mesurées", "(patient, heure) avec au moins une analyse"],
    ], taille=16, hauteur=0.95, hauteur_entete=0.5)
    boite(d, 10.2, 1.8, 2.5, 3.4, TEAL_CLAIR, [[("Clé commune", True, TEAL, 15)], [("patient_id", True, NAVY, 20)],
                                                [("+", False, DISCRET, 16)], [("heure_sejour", True, NAVY, 20)],
                                                [("pseudonyme du patient · numéro de ligne dans son fichier", False, DISCRET, 12)]],
          espace_apres=4)
    texte(d, 0.6, 5.65, 12.1, 1.2, [
        [("Jamais envoyé : ", True), ("l'étiquette sepsis (pas de fuite d'information du futur).", False)],
        [("Labo sans futur : ", True), ("une analyse n'apparaît qu'à l'heure où elle est mesurée.", False)],
    ], taille=17, puces=True, espace_apres=8)


def diapo_envoi(prs, n):
    d = nouvelle(prs, "L'envoi vers Databricks tourne tout seul dans Docker", numero=n, notes=(
        "Databricks gratuit ne peut pas lire Kafka, donc c'est une machine locale qui envoie. J'utilise le SDK Databricks dans un "
        "conteneur du docker-compose. Le jeton ne donne que le droit sur les fichiers et il est dans le .env, jamais dans Git. "
        "Chaque fichier n'est envoyé qu'une fois, et si le réseau tombe, l'envoi reprend sans rien perdre ni renvoyer. "
        "Au premier passage, 39 fichiers sont partis."))
    for i, (titre_, sous) in enumerate([("sortie/", "fichiers du pont"), ("envoi-databricks", "conteneur Docker + SDK"),
                                        ("Volume landing", "vitals/  patients/  labo/")]):
        y = 1.8 + i * 1.5
        boite(d, 0.6, y, 4.4, 1.0, TEAL_CLAIR if i == 2 else GRIS_FOND,
              [[(titre_, True, NAVY, 18)], [(sous, False, DISCRET, 13)]], ligne=GRIS_LIGNE)
        if i < 2:
            fleche(d, 2.6, y + 1.05, 0.35, 0.4, TEAL, forme=MSO_SHAPE.DOWN_ARROW)
    texte(d, 5.7, 1.8, 7.0, 3.6, [
        [("Un jeton limité : ", True), ("droit Fichiers uniquement, gardé dans .env, jamais dans Git.", False)],
        [("Dans l'ordre : ", True), ("patients, puis labo, puis vitals.", False)],
        [("Une seule fois par fichier : ", True), ("la liste des fichiers envoyés est mémorisée.", False)],
        [("Résistant aux coupures : ", True), ("en cas d'erreur réseau, nouvel essai sans doublon.", False)],
    ], taille=18, puces=True, espace_apres=12)
    tuile(d, 5.8, 5.3, 3.4, 1.35, "39", "fichiers envoyés au premier passage")


def diapo_medaillon(prs, n):
    d = nouvelle(prs, "Architecture médaillon : on raffine à chaque étape sans perdre le brut", numero=n, notes=(
        "L'architecture médaillon du cahier des charges. Bronze garde les données exactement comme reçues : si une règle change, "
        "on peut tout recalculer. Silver les nettoie et les joint. Gold calcule les variables du modèle. "
        "Silver et Gold sont recalculés en entier depuis Bronze à chaque exécution, donc relancer ne crée jamais de doublon."))
    colonnes = [
        ("Bronze", BRONZE, [("Rôle", "Le brut, tel que reçu"), ("Outil", "Auto Loader"),
                            ("Tables", "bronze_vitals\nbronze_patients\nbronze_labo")]),
        ("Silver", ARGENT, [("Rôle", "Propre, sans doublon, joint"), ("Outil", "Spark"),
                            ("Tables", "silver_vitals\nsilver_patients, silver_labo\nsilver_quality, silver_vitals_rejects")]),
        ("Gold", OR, [("Rôle", "Les variables pour le modèle"), ("Outil", "Spark (fenêtres)"), ("Tables", "gold_features")]),
    ]
    for i, (nom, couleur, lignes) in enumerate(colonnes):
        x = 0.6 + i * 4.15
        boite(d, x, 1.8, 3.85, 0.75, couleur, [[(nom, True, BLANC, 22)]])
        boite(d, x, 2.65, 3.85, 3.1, GRIS_FOND)
        paragraphes = []
        for etiquette, valeur in lignes:
            paragraphes.append([(etiquette, True, TEAL, 14)])
            for l in valeur.split("\n"):
                paragraphes.append([(l, False, TEXTE, 17)])
        texte(d, x + 0.15, 2.75, 3.55, 2.95, paragraphes, espace_apres=4)
    texte(d, 0.6, 6.05, 12.1, 0.8, [[("Silver et Gold sont recalculés en entier depuis Bronze : ", True),
                                      ("relancer ne crée jamais de doublon.", False)]], taille=18)


def diapo_bronze(prs, n):
    d = nouvelle(prs, "Bronze : chaque fichier est lu une seule fois, sans rien modifier", numero=n, notes=(
        "Auto Loader repère les nouveaux fichiers du Volume et les charge, une seule fois grâce au checkpoint. Les schémas sont "
        "explicites : si le pont ajoute un champ, il atterrit dans une colonne de secours au lieu de casser le chargement. "
        "On ajoute le nom du fichier source et l'heure d'ingestion. Sur mon essai : 6 fichiers par table, soit 3 760 mesures, "
        "170 patients et 1 200 lignes de labo."))
    texte(d, 0.6, 1.8, 6.6, 4.5, [
        [("Auto Loader : ", True), ("détecte les nouveaux fichiers du Volume.", False)],
        [("Checkpoint : ", True), ("un fichier déjà lu n'est jamais relu.", False)],
        [("Schémas explicites : ", True), ("un champ inattendu va dans _rescued_data au lieu de tout casser.", False)],
        [("Traçabilité : ", True), ("colonnes _source_file et _ingest_time.", False)],
        [("availableNow : ", True), ("le calcul s'arrête quand tout est lu (économie de quota).", False)],
    ], taille=18, puces=True, espace_apres=12)
    for i, (val, lib) in enumerate([("3 760", "mesures (6 fichiers)"), ("170", "patients (6 fichiers)"),
                                    ("1 200", "lignes de labo (6 fichiers)")]):
        tuile(d, 7.8, 1.8 + i * 1.6, 4.9, 1.4, val, lib, couleur=BRONZE)


def diapo_silver(prs, n):
    d = nouvelle(prs, "Silver : nettoyage et contrôle qualité mesurables", numero=n, notes=(
        "Quatre règles. D'abord les champs obligatoires, sinon la ligne est rejetée dans une table à part avec la raison. "
        "Ensuite une seule ligne par patient et par heure. Ensuite les plages physiologiques : une valeur absurde devient NULL "
        "et est comptée. Enfin la jointure des trois sources. Les indicateurs de qualité sont écrits à chaque exécution dans "
        "silver_quality. Sur mon essai : aucun doublon, aucun rejet, trois valeurs hors plage, aucune mesure sans fiche patient. "
        "Le graphique montre que la température est mesurée rarement : deux fois sur trois elle manque. C'est normal en "
        "réanimation, et c'est pour ça que Gold calcule l'ancienneté de la dernière mesure."))
    texte(d, 0.6, 1.75, 5.6, 3.6, [
        [("1  Champs obligatoires : ", True), ("patient, heure ≥ 1, horodatage lisible, sinon rejet.", False)],
        [("2  Doublons : ", True), ("une ligne par (patient, heure).", False)],
        [("3  Plages de valeurs : ", True), ("une valeur absurde devient NULL, et on la compte.", False)],
        [("4  Jointure : ", True), ("mesures + fiche patient + labo.", False)],
    ], taille=17, espace_apres=14)
    texte(d, 6.6, 1.7, 6.1, 0.4, [[("Valeurs manquantes par constante (%)", True, NAVY, 15)]], espace_apres=0)
    donnees = [("temp", 66.2), ("dbp", 47.2), ("sbp", 17.4), ("o2sat", 11.8), ("map", 10.3), ("resp", 10.2), ("hr", 7.7)]
    cd = CategoryChartData()
    cd.categories = [c for c, _ in donnees]
    cd.add_series("Valeurs manquantes (%)", [v for _, v in donnees])
    graphique = d.shapes.add_chart(XL_CHART_TYPE.BAR_CLUSTERED, Inches(6.5), Inches(2.1), Inches(6.2), Inches(3.4), cd).chart
    graphique.has_legend = False
    graphique.has_title = False
    plot = graphique.plots[0]
    plot.gap_width = 55
    plot.has_data_labels = True
    etiquettes = plot.data_labels
    etiquettes.number_format = '0"%"'
    etiquettes.number_format_is_linked = False
    etiquettes.position = XL_LABEL_POSITION.OUTSIDE_END
    etiquettes.font.size = Pt(14)
    etiquettes.font.name = POLICE
    serie = plot.series[0]
    serie.format.fill.solid()
    serie.format.fill.fore_color.rgb = rgb(TEAL)
    point = serie.points[0]
    point.format.fill.solid()
    point.format.fill.fore_color.rgb = rgb(AMBRE)
    axe = graphique.category_axis
    axe.reverse_order = True
    axe.tick_labels.font.size = Pt(14)
    axe.tick_labels.font.name = POLICE
    axe.format.line.color.rgb = rgb(GRIS_LIGNE)
    axe.has_major_gridlines = False
    valeurs = graphique.value_axis
    valeurs.visible = False
    valeurs.has_major_gridlines = False
    valeurs.maximum_scale = 80
    valeurs.minimum_scale = 0
    for i, (val, lib) in enumerate([("0", "doublon"), ("0", "ligne rejetée"), ("3", "valeurs hors plage"),
                                    ("0", "mesure sans fiche patient")]):
        tuile(d, 0.6 + i * 3.1, 5.65, 2.9, 1.15, val, lib, couleur=TEAL, taille=30)


def diapo_gold(prs, n):
    d = nouvelle(prs, "Gold : 109 variables, calculées en regardant seulement le passé", numero=n, notes=(
        "Gold est la partie la plus importante pour le modèle. Les labos et la température sont rares, donc pour chaque variable "
        "on garde la dernière valeur connue, mais aussi depuis quand elle a été mesurée : un lactate vieux de 20 heures ne vaut pas "
        "celui d'il y a une heure. On ajoute des statistiques et des pentes sur six heures, la pire valeur sur 24 heures comme dans "
        "le score SOFA, et quelques scores cliniques classiques du sepsis. Surtout, aucune fenêtre ne dépasse l'heure courante. "
        "Un test le vérifie : on coupe les données d'un patient à l'heure t, on recalcule, et les valeurs à t doivent être identiques. "
        "Enfin, c'est la même fonction pour l'entraînement et la prédiction."))
    tableau(d, 0.6, 1.75, [3.0, 4.4, 0.7], [
        ["Groupe", "Contenu", "Nb"],
        ["Dernière valeur connue", "7 constantes + 26 analyses", "33"],
        ["Statistiques sur 6 h", "moyenne, min, max, écart-type × 6", "24"],
        ["Ancienneté de la mesure", "7 constantes + 8 analyses clés", "15"],
        ["Fréquence de mesure", "mesures sur 6 h, activité du labo", "8"],
        ["Statiques", "âge, sexe, unités, délai, heures de séjour", "6"],
        ["Pente sur 6 h", "6 constantes", "6"],
        ["Scores cliniques", "indice de choc, SIRS, qSOFA…", "6"],
        ["Informations", "patient, heure, service, lit, hôpital", "6"],
        ["Pire valeur sur 24 h", "lactate, créatinine, bilirubine, WBC, plaquettes", "5"],
        ["Total", "", "109"],
    ], taille=13.5, hauteur=0.43, alignements=[PP_ALIGN.LEFT, PP_ALIGN.LEFT, PP_ALIGN.RIGHT], derniere_en_gras=True)
    boite(d, 9.0, 1.75, 3.7, 4.75, TEAL_CLAIR)
    texte(d, 9.15, 1.85, 3.4, 0.5, [[("Aucune fuite du futur", True, TEAL, 18)]])
    texte(d, 9.15, 2.5, 3.4, 3.8, [
        "Les fenêtres s'arrêtent à l'heure courante.",
        "Test automatique : on coupe les données à l'heure t, on recalcule, les valeurs à t doivent être identiques.",
        "Même fonction pour l'entraînement et la prédiction.",
    ], taille=16, puces=True, espace_apres=12)


def diapo_job(prs, n):
    d = nouvelle(prs, "Un cycle automatique : Bronze → Silver → Gold dans un job Lakeflow", numero=n, notes=(
        "Le job Lakeflow enchaîne les trois notebooks. Un cycle complet a réussi en 2 minutes 7 secondes : une minute neuf pour "
        "Bronze, 35 secondes pour Silver, 21 secondes pour Gold. Le déclencheur est l'arrivée de fichiers dans le Volume, avec "
        "au plus un cycle toutes les 5 minutes. Avantage : si mon PC est éteint, aucun fichier n'arrive, aucun cycle ne se lance "
        "et le quota gratuit n'est pas consommé. La tâche de prédiction de P4 viendra à la suite de Gold."))
    for i, (nom, sous, duree, couleur) in enumerate([("Bronze", "Auto Loader", "1 min 9 s", BRONZE),
                                                      ("Silver", "Spark", "35 s", ARGENT),
                                                      ("Gold", "Spark (fenêtres)", "21 s", OR)]):
        x = 0.6 + i * 3.3
        boite(d, x, 1.9, 2.6, 1.7, couleur, [[(nom, True, BLANC, 22)], [(sous, False, BLANC, 14)], [(duree, True, BLANC, 20)]])
        fleche(d, x + 2.78, 2.6, 0.4, 0.3, DISCRET)
    boite(d, 10.5, 1.9, 2.2, 1.7, None, [[("predict", True, DISCRET, 20)], [("tâche de P4, à venir", False, DISCRET, 13)]],
          ligne=DISCRET, pointille=True)
    texte(d, 0.6, 4.1, 12.1, 2.6, [
        [("Déclencheur : ", True), ("arrivée de fichiers dans le Volume, au plus un cycle toutes les 5 minutes.", False)],
        [("Économe : ", True), ("PC éteint = aucun fichier = aucun cycle lancé, donc aucun quota consommé.", False)],
        [("Mesuré : ", True), ("un cycle complet réussi en 2 min 7 s sur le calcul serverless, un seul à la fois.", False)],
    ], taille=20, puces=True, espace_apres=16)


def diapo_banc(prs, n):
    d = nouvelle(prs, "Banc d'essai Spark : 1 puis 2 workers, répété plusieurs fois", numero=n, notes=(
        "Databricks gratuit ne permet pas de choisir le nombre de machines. J'ai donc monté en local un petit cluster Spark dans le "
        "docker-compose : un master et deux workers d'un cœur. Airflow orchestre : il prépare les données, fait un essai "
        "d'échauffement par volume, puis lance toutes les mesures une par une dans un ordre mélangé, et calcule la synthèse. "
        "Le calcul est exactement le même code que dans Databricks, chargé directement depuis le notebook Gold. "
        "On répète cinq fois chaque configuration pour avoir une moyenne et un écart-type."))
    noms = [("preparer_donnees", "volumes PhysioNet"), ("echauffer", "1 essai à blanc"), ("planifier", "ordre mélangé"),
            ("mesurer × N", "un essai à la fois"), ("synthese", "moyenne, écart-type")]
    for i, (nom, sous) in enumerate(noms):
        x = 0.6 + i * 2.475
        boite(d, x, 1.8, 2.2, 1.1, TEAL if i == 3 else GRIS_FOND, [[(nom, True, BLANC if i == 3 else NAVY, 15)],
                                                                   [(sous, False, BLANC if i == 3 else DISCRET, 12)]],
              ligne=None if i == 3 else GRIS_LIGNE)
        if i < 4:
            fleche(d, x + 2.23, 2.22, 0.22, 0.26, DISCRET)
    texte(d, 0.6, 3.3, 5.9, 0.4, [[("Le dispositif", True, TEAL, 17)]], espace_apres=0)
    texte(d, 0.6, 3.75, 5.9, 3.0, [
        "Cluster Docker : 1 master + 2 workers (1 cœur, 1 Go), Spark 4.0.1",
        "Même code que Databricks : build_features lue depuis 03_gold.py",
        "Airflow lance les essais un par un, pour qu'ils ne se perturbent pas",
    ], taille=16, puces=True, espace_apres=8)
    texte(d, 6.9, 3.3, 5.8, 0.4, [[("Le protocole", True, TEAL, 17)]], espace_apres=0)
    texte(d, 6.9, 3.75, 5.8, 3.0, [
        "3 volumes réels : 2 000, 10 000 et 40 336 patients (≈ 1,5 M de lignes)",
        "5 répétitions par configuration, 1 échauffement exclu des statistiques",
        "Résultats : mesures.csv (une ligne par essai) et synthese.csv",
    ], taille=16, puces=True, espace_apres=8)


def lire_synthese():
    """Renvoie les lignes de la meilleure expérience (celle qui a le plus de répétitions, la plus récente en cas d'égalité)."""
    if not SYNTHESE.exists():
        return []
    with open(SYNTHESE, encoding="utf-8") as f:
        lignes = list(csv.DictReader(f))
    if not lignes:
        return []
    par_exp = {}
    for l in lignes:
        par_exp.setdefault(l["id_experience"], []).append(l)
    meilleure = max(par_exp, key=lambda e: (sum(int(l["n_mesures"]) for l in par_exp[e]), e))
    return sorted(par_exp[meilleure], key=lambda l: (int(l["patients"]), int(l["workers"])))


def diapo_resultats(prs, n):
    lignes = lire_synthese()
    d = nouvelle(prs, "Résultats du banc d'essai : durée, accélération et efficacité", numero=n, notes=(
        "Le tableau donne, pour chaque volume et chaque nombre de workers, la durée moyenne de calcul sur toutes les répétitions, "
        "avec son écart-type. L'accélération compare à 1 worker : 2 veut dire deux fois plus vite. L'efficacité divise par le nombre "
        "de workers : 100 % serait un passage à l'échelle parfait. Sur les petits volumes, le démarrage de Spark et la "
        "planification ne se parallélisent pas, donc l'accélération est faible : c'est la loi d'Amdahl, et c'est un résultat à "
        "rapporter tel quel. Limite : les deux workers sont sur la même machine."))
    if not lignes:
        boite(d, 0.6, 1.8, 12.1, 3.2, None, [[("Résultats à insérer", True, AMBRE, 24)],
                                              [("Lancer le banc d'essai (benchmark/README.md), puis relancer "
                                                "presentation/construire_presentation.py", False, DISCRET, 16)]],
              ligne=AMBRE, pointille=True)
        tableau(d, 0.6, 5.2, [2.0, 1.6, 1.4, 3.0, 2.0, 2.1], [
            ["Patients", "Workers", "Essais", "Calcul (moyenne ± écart-type)", "Accélération", "Efficacité"],
            ["—", "—", "—", "—", "—", "—"]], taille=13, hauteur=0.5)
        return
    volumes = []
    for l in lignes:
        if l["patients_reels"] not in volumes:
            volumes.append(l["patients_reels"])
    workers = sorted({int(l["workers"]) for l in lignes})
    cd = CategoryChartData()
    cd.categories = [f"{int(v):,}".replace(",", " ") + " patients" for v in volumes]
    for w in workers:
        cd.add_series(f"{w} worker" + ("s" if w > 1 else ""),
                      [next((float(l["duree_calcul_moy_s"]) for l in lignes
                             if l["patients_reels"] == v and int(l["workers"]) == w), 0) for v in volumes])
    graphique = d.shapes.add_chart(XL_CHART_TYPE.COLUMN_CLUSTERED, Inches(0.6), Inches(2.0), Inches(5.9), Inches(4.6), cd).chart
    graphique.has_legend = True
    graphique.legend.position = XL_LEGEND_POSITION.BOTTOM
    graphique.legend.include_in_layout = False
    graphique.legend.font.size = Pt(13)
    graphique.has_title = False
    plot = graphique.plots[0]
    plot.gap_width = 70
    plot.has_data_labels = True
    plot.data_labels.number_format = '0.0'
    plot.data_labels.number_format_is_linked = False
    plot.data_labels.font.size = Pt(12)
    plot.data_labels.position = XL_LABEL_POSITION.OUTSIDE_END
    for serie, couleur in zip(plot.series, [ARGENT, TEAL, AMBRE]):
        serie.format.fill.solid()
        serie.format.fill.fore_color.rgb = rgb(couleur)
    graphique.category_axis.tick_labels.font.size = Pt(12)
    graphique.value_axis.tick_labels.font.size = Pt(12)
    graphique.value_axis.has_major_gridlines = True
    graphique.value_axis.major_gridlines.format.line.color.rgb = rgb(GRIS_LIGNE)
    texte(d, 0.6, 1.65, 5.9, 0.4, [[("Durée de calcul moyenne (secondes)", True, NAVY, 15)]], espace_apres=0)
    rangees = [["Patients", "Workers", "Essais", "Calcul (s)", "Accél.", "Effic."]]
    for l in lignes:
        acc = f"{float(l['acceleration']):.2f}×" if l["acceleration"] else "—"
        eff = f"{float(l['efficacite']):.0%}" if l["efficacite"] else "—"
        rangees.append([f"{int(l['patients_reels']):,}".replace(",", " "), l["workers"], l["n_mesures"],
                        f"{float(l['duree_calcul_moy_s']):.1f} ± {float(l['duree_calcul_std_s']):.1f}", acc, eff])
    tableau(d, 6.8, 2.0, [1.15, 0.9, 0.8, 1.65, 0.75, 0.65], rangees, taille=12, hauteur=0.45,
            alignements=[PP_ALIGN.RIGHT, PP_ALIGN.CENTER, PP_ALIGN.CENTER, PP_ALIGN.CENTER, PP_ALIGN.CENTER, PP_ALIGN.CENTER])
    texte(d, 6.8, 2.0 + 0.45 * len(rangees) + 0.2, 5.9, 1.4,
          "Les deux workers partagent la même machine : ce sont les limites de ce banc d'essai, pas celles d'un vrai cluster.",
          taille=13, couleur=DISCRET)


def diapo_reste(prs, n):
    d = nouvelle(prs, "Ce qui reste, et ce dont j'ai besoin de vous", numero=n, notes=(
        "Côté P3, il reste surtout les analyses descriptives en SQL, que le cahier des charges exige avec la définition de chaque "
        "indicateur, la formule, un exemple chiffré et l'interprétation. Il reste aussi le jeu d'entraînement historique de "
        "l'hôpital A pour P4, des indicateurs par service, et la documentation. De votre côté : P4, j'ai besoin que tu valides "
        "la liste des 109 colonnes et la cible, et que tu me donnes le modèle pour la tâche de prédiction. P2, il faut fusionner "
        "ta branche dans main pour que ma branche arrive proprement. Et pour tout le monde : l'accès au schéma Databricks, selon ce "
        "que permet la version gratuite."))
    boite(d, 0.6, 1.75, 5.9, 0.65, TEAL, [[("Il me reste (P3)", True, BLANC, 20)]])
    texte(d, 0.6, 2.55, 5.9, 4.2, [
        "Analyses descriptives en SQL, avec formule, exemple et interprétation (cahier des charges)",
        "Jeu d'entraînement historique (hôpital A) pour P4",
        "Indicateurs par service",
        "Dictionnaire des données et guide d'exécution",
        "Lancer l'expérience complète du banc d'essai",
    ], taille=18, puces=True, espace_apres=12)
    boite(d, 6.8, 1.75, 5.9, 0.65, AMBRE, [[("J'ai besoin de vous", True, BLANC, 20)]])
    texte(d, 6.8, 2.55, 5.9, 4.2, [
        [("P4 : ", True), ("valider les 109 colonnes et la cible sepsis_label ; fournir le modèle pour la tâche predict.", False)],
        [("P2 : ", True), ("fusionner p2-bus-pont dans main, pour y intégrer ma branche.", False)],
        [("Toute l'équipe : ", True), ("accès au schéma Databricks, selon ce que permet la version gratuite.", False)],
        [("Jeton Databricks : ", True), ("il expire au bout de 30 jours, à renouveler.", False)],
    ], taille=18, puces=True, espace_apres=12)


def diapo_demo(prs, n):
    d = nouvelle(prs, "Démonstration en 4 étapes", numero=n, notes=(
        "Plan de démo de trois minutes. Un : montrer les logs du conteneur d'envoi, avec les fichiers qui partent. Deux : dans "
        "Databricks, ouvrir le job et montrer le cycle Bronze, Silver, Gold. Trois : ouvrir la table silver_quality pour les "
        "indicateurs de qualité, et un échantillon de gold_features. Quatre : ouvrir Airflow, le DAG benchmark_spark, et le "
        "fichier synthese.csv. Plan B s'il n'y a pas de réseau : des captures d'écran de chaque étape."))
    etapes = [("Les fichiers partent", "docker compose logs envoi-databricks : « N fichiers envoyés »"),
              ("Le cycle tourne", "Databricks, job sepsiswatch_cycle : Bronze → Silver → Gold"),
              ("Les tables", "silver_quality (indicateurs) et un échantillon de gold_features"),
              ("Le banc d'essai", "Airflow, DAG benchmark_spark, puis synthese.csv")]
    for i, (titre_, sous) in enumerate(etapes):
        y = 1.8 + i * 1.12
        boite(d, 0.6, y, 0.8, 0.8, TEAL, [[(str(i + 1), True, BLANC, 24)]], forme=MSO_SHAPE.OVAL)
        texte(d, 1.7, y - 0.02, 10.8, 0.45, [[(titre_, True, NAVY, 20)]], espace_apres=0)
        texte(d, 1.7, y + 0.42, 10.8, 0.4, sous, taille=16, couleur=DISCRET, espace_apres=0)
    texte(d, 0.6, 6.4, 12.1, 0.4, "Plan B sans réseau : captures d'écran de chaque étape.", taille=14, couleur=DISCRET)


def main():
    prs = Presentation()
    prs.slide_width, prs.slide_height = Inches(13.333), Inches(7.5)
    diapo_titre(prs)
    for numero, construire in enumerate([diapo_position, diapo_contrat, diapo_envoi, diapo_medaillon, diapo_bronze,
                                         diapo_silver, diapo_gold, diapo_job, diapo_banc, diapo_resultats, diapo_reste,
                                         diapo_demo], start=2):
        construire(prs, numero)
    prs.save(SORTIE)
    print(f"{len(prs.slides)} diapositives écrites dans {SORTIE}")


if __name__ == "__main__":
    main()
