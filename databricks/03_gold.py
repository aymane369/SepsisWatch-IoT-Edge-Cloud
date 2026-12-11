# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Gold : variables par patient et par heure
# MAGIC Lit `silver_vitals` et produit `gold_features` : une ligne par (patient, heure) avec les variables du modèle.
# MAGIC La définition des variables est dans `GOLD_FEATURES.md`.
# MAGIC
# MAGIC **Règle d'or : aucune fenêtre ne regarde après l'heure courante** (pas de fuite du futur).
# MAGIC `build_features` est une fonction pure : la même s'applique à l'historique (entraînement) et au flux (prédiction).
# MAGIC Pour l'historique, lancer avec les paramètres `source` et `target` (voir la cellule ci-dessous).

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

CATALOG = "workspace"
SCHEMA = "sepsiswatch"


def T(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


# Par défaut : le flux en direct. Pour l'historique d'entraînement, lancer avec les paramètres
# source = silver_history et target = gold_features_train (c'est ce que fait 05_historique).
dbutils.widgets.text("source", "silver_vitals")
dbutils.widgets.text("target", "gold_features")
SOURCE = T(dbutils.widgets.get("source"))
TARGET = T(dbutils.widgets.get("target"))

VITALS = ["hr", "o2sat", "temp", "sbp", "map", "dbp", "resp"]
ROLL_VITALS = ["hr", "resp", "sbp", "map", "temp", "o2sat"]       # statistiques et pente sur 6 h
LABS = ["BaseExcess", "HCO3", "FiO2", "pH", "PaCO2", "SaO2", "AST", "BUN", "Alkalinephos",
        "Calcium", "Chloride", "Creatinine", "Bilirubin_direct", "Glucose", "Lactate",
        "Magnesium", "Phosphate", "Potassium", "Bilirubin_total", "TroponinI", "Hct", "Hgb",
        "PTT", "WBC", "Fibrinogen", "Platelets"]
LAB_AGE = ["Lactate", "Creatinine", "WBC", "Platelets", "Bilirubin_total", "pH", "PaCO2", "BUN"]
WORST_24H = {"Lactate": "max", "Creatinine": "max", "Bilirubin_total": "max",
             "WBC": "max", "Platelets": "min"}                    # pire valeur sur 24 h (esprit SOFA)
STATIC = ["age", "sexe", "unit1", "unit2", "hosp_adm_time"]
INFO = ["patient_id", "heure_sejour", "ts", "service", "lit", "hopital"]

# COMMAND ----------
# MAGIC %md
# MAGIC ## La fonction qui calcule les variables

# COMMAND ----------

def build_features(df):
    h = F.col("heure_sejour")
    base = Window.partitionBy("patient_id").orderBy("heure_sejour")
    w_cum = base.rowsBetween(Window.unboundedPreceding, Window.currentRow)   # tout le passé jusqu'à maintenant
    w6 = base.rangeBetween(-5, 0)       # heures t-5 .. t
    w24 = base.rangeBetween(-23, 0)     # heures t-23 .. t

    f = {}

    # Dernière valeur connue (passé et heure courante seulement) des constantes et des analyses
    for c in VITALS + LABS:
        f[f"{c.lower()}_last"] = F.last(F.col(c), ignorenulls=True).over(w_cum)

    # Ancienneté de la dernière mesure : 0 = mesurée cette heure
    for c in VITALS + LAB_AGE:
        derniere = F.last(F.when(F.col(c).isNotNull(), h), ignorenulls=True).over(w_cum)
        f[f"{c.lower()}_age_h"] = h - derniere

    # Intensité de surveillance
    for c in VITALS:
        f[f"{c}_n_obs_6h"] = F.count(F.col(c)).over(w6)
    f["n_labo_6h"] = F.sum(F.when(F.col("a_labo"), 1).otherwise(0)).over(w6)

    # Statistiques et pente sur 6 h (valeurs mesurées seulement)
    for c in ROLL_VITALS:
        f[f"{c}_mean_6h"] = F.avg(F.col(c)).over(w6)
        f[f"{c}_min_6h"] = F.min(F.col(c)).over(w6)
        f[f"{c}_max_6h"] = F.max(F.col(c)).over(w6)
        f[f"{c}_std_6h"] = F.stddev_samp(F.col(c)).over(w6)
        # pente par moindres carrés : cov(valeur, heure) / var(heure), calculée sur les heures mesurées
        num = F.covar_pop(F.col(c), h).over(w6)
        den = F.var_pop(F.when(F.col(c).isNotNull(), h)).over(w6)
        f[f"{c}_slope_6h"] = F.when(den > 0, num / den)

    # Pire valeur des analyses sur 24 h
    for lab, fn in WORST_24H.items():
        agg = F.max if fn == "max" else F.min
        f[f"{lab.lower()}_{fn}_24h"] = agg(F.col(lab)).over(w24)

    f["icu_los_h"] = h
    out = df.withColumns(f)

    # Variables dérivées des dernières valeurs
    def L(name):
        return F.col(f"{name}_last")

    def flag(cond):                      # condition inconnue (NULL) -> 0
        return F.when(cond, 1).otherwise(0)

    out = out.withColumns({
        "shock_index": F.when(L("sbp") > 0, L("hr") / L("sbp")),
        "pulse_pressure": L("sbp") - L("dbp"),
        "map_lt65": F.when(L("map").isNotNull(), (L("map") < 65).cast("int")),
        "o2sat_fio2_ratio": F.when(L("fio2") > 0, L("o2sat") / L("fio2")),
        "sirs_count": (flag((L("temp") > 38) | (L("temp") < 36)) + flag(L("hr") > 90)
                       + flag(L("resp") > 20) + flag((L("wbc") > 12) | (L("wbc") < 4))),
        "qsofa_partial": flag(L("resp") >= 22) + flag(L("sbp") <= 100),
    })

    # On ne garde que les variables (les valeurs brutes de l'heure sont remplacées par *_last et *_age_h)
    cols = [c for c in INFO if c in out.columns] + STATIC + [c for c in f if c != "icu_los_h"] \
        + ["icu_los_h", "shock_index", "pulse_pressure", "map_lt65", "o2sat_fio2_ratio",
           "sirs_count", "qsofa_partial"]
    if "sepsis_label" in out.columns:     # présente seulement dans l'historique d'entraînement
        cols.append("sepsis_label")
    return out.select(*cols)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Calcul et écriture

# COMMAND ----------

silver = spark.table(SOURCE)
gold = build_features(silver)
gold.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(TARGET)

g = spark.table(TARGET)
print(f"{TARGET}: {g.count()} lignes, {len(g.columns)} colonnes")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Vérification 1 : une seule ligne par (patient, heure) et autant de lignes que Silver

# COMMAND ----------

doubles = (g.groupBy("patient_id", "heure_sejour").count().filter("count > 1").count())
print("clés en double :", doubles)
print("lignes Silver  :", silver.count(), "| lignes Gold :", g.count())
assert doubles == 0 and silver.count() == g.count()

# COMMAND ----------
# MAGIC %md
# MAGIC ## Vérification 2 : test anti-fuite
# MAGIC On prend un patient et une heure *t*, on **coupe** ses données après *t*, on recalcule les variables, et on compare avec Gold à l'heure *t*.
# MAGIC Si une variable utilisait le futur, elle changerait. Il ne doit y avoir aucune différence.

# COMMAND ----------

pid = (silver.groupBy("patient_id").count().orderBy(F.desc("count")).first()["patient_id"])
heures = sorted(r["heure_sejour"] for r in silver.filter(F.col("patient_id") == pid).select("heure_sejour").collect())
t = heures[len(heures) // 2]

coupe = silver.filter((F.col("patient_id") == pid) & (F.col("heure_sejour") <= t))
a = build_features(coupe).filter(F.col("heure_sejour") == t).first().asDict()
b = g.filter((F.col("patient_id") == pid) & (F.col("heure_sejour") == t)).first().asDict()

differences = []
for k in b:
    x, y = a.get(k), b[k]
    if x is None or y is None:
        ok = x is None and y is None
    elif isinstance(x, (int, float)) and isinstance(y, (int, float)):
        ok = abs(x - y) <= 1e-6
    else:
        ok = x == y
    if not ok:
        differences.append((k, x, y))

print(f"patient {pid}, heure {t} (sur {len(heures)} heures) : {len(b)} variables comparées, {len(differences)} différences")
for d in differences:
    print("  DIFFÉRENCE", d)
assert not differences, "fuite du futur détectée"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Vérification 3 : taux de valeurs manquantes par variable (les plus manquantes d'abord)

# COMMAND ----------

taux = g.agg(*[F.avg(F.col(c).isNull().cast("double")).alias(c) for c in g.columns]).first().asDict()
manquants = sorted(taux.items(), key=lambda kv: -kv[1])
display(spark.createDataFrame([(k, float(v)) for k, v in manquants], "variable string, taux_manquant double"))

# COMMAND ----------

display(g.orderBy("patient_id", "heure_sejour").limit(20))
