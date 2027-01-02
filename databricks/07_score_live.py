# Databricks notebook source
# MAGIC %md
# MAGIC # 07 - Inférence temps réel / batch (Cloud) + SHAP + retour vers l'hôpital
# MAGIC Lit `workspace.sepsiswatch.gold_features`, charge le modèle `champion` depuis le Unity Catalog Model Registry
# MAGIC (`workspace.sepsiswatch.sepsis_lgbm@champion`), calcule :
# MAGIC 1. le risque de sepsis dans 6 h (`risque`) et le booléen d'alerte (`alerte`) ;
# MAGIC 2. les **3 principales raisons SHAP** par patient (`shap_top3`) ;
# MAGIC 3. écrit les nouvelles prédictions dans la table Delta `workspace.sepsiswatch.predictions_live` ;
# MAGIC 4. exporte un fichier JSONL dans `/Volumes/workspace/sepsiswatch/landing/predictions/` pour que le worker local
# MAGIC    `outils/recevoir_predictions.py` les insère dans **TimescaleDB → Grafana** (même jeton `files` uniquement).

# COMMAND ----------

# MAGIC %pip install --quiet lightgbm shap

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
import os
from datetime import datetime, timezone

import mlflow
import mlflow.lightgbm
import numpy as np
import pandas as pd
import shap
from pyspark.sql import functions as F

CATALOG = "workspace"
SCHEMA = "sepsiswatch"
GOLD_TABLE = f"{CATALOG}.{SCHEMA}.gold_features"
PRED_TABLE = f"{CATALOG}.{SCHEMA}.predictions_live"
MODEL_NAME = f"{CATALOG}.{SCHEMA}.sepsis_lgbm"
EXPORT_DIR = f"/Volumes/{CATALOG}/{SCHEMA}/landing/predictions"

dbutils.widgets.text("model_alias", "champion")
dbutils.widgets.text("score_all", "false")  # false = seulement les (patient_id, heure_sejour) non encore scorées
MODEL_ALIAS = dbutils.widgets.get("model_alias").strip()
SCORE_ALL = dbutils.widgets.get("score_all").strip().lower() == "true"

os.makedirs(EXPORT_DIR, exist_ok=True)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Chargement du modèle champion et de son contrat de variables

# COMMAND ----------

mlflow.set_registry_uri("databricks-uc")
client = mlflow.MlflowClient()

mv = client.get_model_version_by_alias(MODEL_NAME, MODEL_ALIAS)
run_id = mv.run_id
modele_version = f"lgbm-v{mv.version}"
threshold = float(mv.tags.get("threshold", "0.5"))

# Contrat des colonnes exactes utilisées à l'entraînement
contract_path = client.download_artifacts(run_id, "feature_contract.json")
with open(contract_path, encoding="utf-8") as f:
    contract = json.load(f)
FEATURE_COLS = contract["features"]
DRIFT_TABLE = f"{CATALOG}.{SCHEMA}.model_drift_metrics"


def build_drift_reference(df, feature_cols, n_bins=10):
    reference = {}
    for feature in feature_cols:
        values = pd.to_numeric(df[feature], errors="coerce").astype("float64").to_numpy()
        finite = values[np.isfinite(values)]
        edges = np.unique(np.quantile(finite, np.linspace(0, 1, n_bins + 1)[1:-1])).tolist() if len(finite) else []
        counts = np.bincount(np.searchsorted(edges, finite, side="right"), minlength=len(edges) + 1) if len(finite) else []
        reference[feature] = {
            "edges": [float(x) for x in edges],
            "bin_proportions": (counts / counts.sum()).tolist() if len(finite) else [],
            "missing_rate": float(1 - len(finite) / len(values)) if len(values) else 0.0,
            "min": float(finite.min()) if len(finite) else None,
            "max": float(finite.max()) if len(finite) else None,
        }
    return {"n_rows": int(len(df)), "features": reference}


def calculate_drift_rows(df, reference, model_version, scored_at, reference_source):
    rows = []
    for feature, baseline in reference["features"].items():
        values = pd.to_numeric(df[feature], errors="coerce").astype("float64").to_numpy()
        finite = values[np.isfinite(values)]
        ref_bins = np.asarray(baseline["bin_proportions"], dtype=float)
        psi = None
        if len(ref_bins):
            counts = np.bincount(np.searchsorted(baseline["edges"], finite, side="right"), minlength=len(ref_bins))
            current_bins = counts / counts.sum() if counts.sum() else np.zeros_like(ref_bins)
            eps = 1e-6
            psi = float(np.sum((current_bins - ref_bins) * np.log((current_bins + eps) / (ref_bins + eps))))
        out_of_reference = 0.0
        if len(finite) and baseline["min"] is not None:
            out_of_reference = float(((finite < baseline["min"]) | (finite > baseline["max"])).mean())
        missing_rate = float(1 - len(finite) / len(values)) if len(values) else 0.0
        rows.append({
            "scored_at": scored_at,
            "model_version": model_version,
            "feature": feature,
            "n_rows": int(len(values)),
            "psi": psi,
            "reference_missing_rate": float(baseline["missing_rate"]),
            "current_missing_rate": missing_rate,
            "missing_rate_delta": missing_rate - float(baseline["missing_rate"]),
            "out_of_reference_rate": out_of_reference,
            "reference_source": reference_source,
        })
    return rows


artifact_paths = {item.path for item in client.list_artifacts(run_id)}
if "drift_reference.json" in artifact_paths:
    drift_path = client.download_artifacts(run_id, "drift_reference.json")
    with open(drift_path, encoding="utf-8") as f:
        drift_reference = json.load(f)
    DRIFT_REFERENCE_SOURCE = "mlflow_training_artifact"
else:
    # Existing champion versions predate drift references; sample the historical labeled training table.
    reference_pdf = (spark.table(f"{CATALOG}.{SCHEMA}.gold_features_train")
                     .select(*FEATURE_COLS)
                     .sample(withReplacement=False, fraction=0.05, seed=42)
                     .limit(100000)
                     .toPandas())
    drift_reference = build_drift_reference(reference_pdf, FEATURE_COLS)
    DRIFT_REFERENCE_SOURCE = "gold_features_train_sample"

# On charge le modèle LightGBM natif pour SHAP (TreeExplainer rapide)
model = mlflow.lightgbm.load_model(f"models:/{MODEL_NAME}@{MODEL_ALIAS}")
print(f"Modèle chargé : {MODEL_NAME}@{MODEL_ALIAS} -> {modele_version} (seuil={threshold}, {len(FEATURE_COLS)} features)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Sélection des mesures pas encore scorées (idempotent)

# COMMAND ----------

gold_df = spark.table(GOLD_TABLE)

if not SCORE_ALL and spark.catalog.tableExists(PRED_TABLE):
    # Une heure déjà scorée est scorée à nouveau quand une mesure plus récente arrive (patient rejoué),
    # sinon le risque affiché à l'hôpital reste figé.
    done = (spark.table(PRED_TABLE)
            .filter(F.col("modele_version") == modele_version)
            .groupBy("patient_id", "heure_sejour")
            .agg(F.max(F.to_timestamp("time")).alias("time_scoree")))
    to_score = (gold_df.join(done, ["patient_id", "heure_sejour"], "left")
                .filter(F.col("time_scoree").isNull() | (F.to_timestamp("ts") > F.col("time_scoree")))
                .drop("time_scoree"))
else:
    to_score = gold_df

pdf = to_score.toPandas()
print(f"Lignes à scorer : {len(pdf):,}")
if pdf.empty:
    dbutils.notebook.exit("aucune nouvelle mesure à scorer")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Scoring + Top-3 SHAP par patient

# COMMAND ----------

# Sécurité : s'assurer que toutes les colonnes attendues existent (NULL sinon)
for col in FEATURE_COLS:
    if col not in pdf.columns:
        pdf[col] = np.nan

X = pdf[FEATURE_COLS]
probas = model.predict_proba(X)[:, 1]
alertes = probas >= threshold

# Explications locales SHAP (rapide sur TreeExplainer)
explainer = shap.TreeExplainer(model)
sv = explainer.shap_values(X)
if isinstance(sv, list):
    sv = sv[1]

def format_top3(row_shap, feat_names):
    """Retourne les 3 variables qui poussent le plus le risque vers le haut."""
    pos_idx = np.argsort(-row_shap)
    items = []
    for idx in pos_idx[:3]:
        val = float(row_shap[idx])
        if val <= 0:
            break
        items.append(f"{feat_names[idx]} ({val:+.2f})")
    return ", ".join(items) if items else None

shap_top3 = [format_top3(sv[i], FEATURE_COLS) for i in range(len(pdf))]

maintenant = datetime.now(timezone.utc).isoformat()
# time = horodatage de la mesure (aligné avec les courbes de TimescaleDB / Grafana)
ts_series = pd.to_datetime(pdf["ts"], utc=True, errors="coerce")
time_iso = [t.isoformat() if pd.notna(t) else maintenant for t in ts_series]

out_pdf = pd.DataFrame({
    "time": time_iso,
    "patient_id": pdf["patient_id"].astype(str),
    "service": pd.to_numeric(pdf["service"], errors="coerce").astype("Int64"),
    "lit": pd.to_numeric(pdf["lit"], errors="coerce").astype("Int64"),
    "heure_sejour": pdf["heure_sejour"].astype(int),
    "risque": np.round(probas.astype(float), 4),
    "alerte": alertes.astype(bool),
    "modele_version": modele_version,
    "shap_top3": shap_top3,
    "calcule_a": maintenant,
})

print(f"Alertes détectées : {int(out_pdf['alerte'].sum())} / {len(out_pdf)} ({100 * out_pdf['alerte'].mean():.1f} %)")
display(out_pdf.sort_values("risque", ascending=False).head(10))

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Écriture Delta (`predictions_live`) + export JSONL pour TimescaleDB / Grafana

# COMMAND ----------

# 4a) Table Delta pour l'historique Cloud et le suivi de dérive
spark_out = spark.createDataFrame(out_pdf)
(spark_out.write
 .mode("append")
 .option("mergeSchema", "true")
 .saveAsTable(PRED_TABLE))

# 4b) Export atomique JSONL dans le Volume landing/predictions/
horodatage = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
nom = f"predictions_{horodatage}.jsonl"
tmp_path = f"{EXPORT_DIR}/{nom}.tmp"
final_path = f"{EXPORT_DIR}/{nom}"

records = out_pdf.drop(columns=["calcule_a"]).to_dict(orient="records")
with open(tmp_path, "w", encoding="utf-8") as f:
    for r in records:
        # Conversion propre des Int64 / NaN pandas pour JSON strict
        clean = {
            k: (None if pd.isna(v) else (int(v) if k in ("service", "lit", "heure_sejour") else v))
            for k, v in r.items()
        }
        f.write(json.dumps(clean, ensure_ascii=False) + "\n")
os.replace(tmp_path, final_path)

print(f"Table Delta mise à jour : {PRED_TABLE} (+{len(out_pdf)} lignes)")
print(f"Fichier exporté pour le pont : {final_path}")

scored_at = datetime.now(timezone.utc).isoformat()
drift_rows = calculate_drift_rows(pdf[FEATURE_COLS], drift_reference, modele_version, scored_at, DRIFT_REFERENCE_SOURCE)
(spark.createDataFrame(pd.DataFrame(drift_rows)).write
 .mode("append")
 .option("mergeSchema", "true")
 .saveAsTable(DRIFT_TABLE))
print(f"Dérive calculée sur {len(pdf):,} lignes : {DRIFT_TABLE} ({len(drift_rows)} features)")
