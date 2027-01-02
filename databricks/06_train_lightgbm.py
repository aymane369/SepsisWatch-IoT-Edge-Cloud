# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Entraînement MLflow : Régression logistique (baseline) + LightGBM
# MAGIC Lit `workspace.sepsiswatch.gold_features_train` (créée par `05_historique.py` + `03_gold.py`).
# MAGIC
# MAGIC **Garanties méthodologiques (P4)**
# MAGIC - Aucune fuite du futur : features strictement causales calculées par `03_gold.py`.
# MAGIC - Découpage **par hôpital** (jamais par ligne) :
# MAGIC   - Expérience principale : entraînement sur **A** (validation interne par `patient_id` pour l'early stopping & le choix du seuil), test hors-distribution sur **B**.
# MAGIC   - Expérience croisée : entraînement sur **B**, test sur **A**.
# MAGIC - Métriques adaptées aux sepsis rares (~1,4–2,2 % des lignes) : **AUROC**, **AUPRC**, **score d'utilité PhysioNet 2019**, **Brier score** (calibration), rappel/précision par heure et par patient.
# MAGIC - Suivi complet dans **MLflow** (paramètres, métriques, courbes/graphiques, modèle, signature, SHAP).
# MAGIC - Enregistrement du modèle champion dans le **Unity Catalog Model Registry** (`workspace.sepsiswatch.sepsis_lgbm`).
# MAGIC
# MAGIC **Prérequis Databricks (serverless / Free Edition)**
# MAGIC - Si `lightgbm` ou `shap` ne sont pas préinstallés, la première cellule les installe via `%pip install`.

# COMMAND ----------

# MAGIC %pip install --quiet lightgbm shap scikit-learn matplotlib

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

import json
import os
import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
import mlflow
import mlflow.lightgbm
import mlflow.sklearn
from mlflow.exceptions import MlflowException
from mlflow.models import infer_signature
import lightgbm as lgb
import shap
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    brier_score_loss,
    precision_recall_curve,
    roc_auc_score,
    roc_curve,
)
from sklearn.calibration import calibration_curve
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import StandardScaler

CATALOG = "workspace"
SCHEMA = "sepsiswatch"
SOURCE_TABLE = f"{CATALOG}.{SCHEMA}.gold_features_train"
MODEL_NAME = f"{CATALOG}.{SCHEMA}.sepsis_lgbm"
EXPERIMENT_NAME = "/Shared/sepsiswatch_p4"

# Paramètres modifiables via widgets (pratique pour un Job ou DAG Airflow)
dbutils.widgets.text("source_table", SOURCE_TABLE)
dbutils.widgets.text("register_model", "true")
# Le simulateur rejoue les patients de A après les 15 000 premiers : le modèle ne doit pas les avoir vus.
dbutils.widgets.text("n_patients_A_appris", "15000")
SOURCE_TABLE = dbutils.widgets.get("source_table")
REGISTER_MODEL = dbutils.widgets.get("register_model").strip().lower() == "true"
N_PATIENTS_A_APPRIS = int(dbutils.widgets.get("n_patients_A_appris"))

# Colonnes exclues des features (métadonnées + cible + identifiant d'hôpital)
NON_FEATURE_COLS = {"patient_id", "heure_sejour", "ts", "service", "lit", "hopital", "sepsis_label"}

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1. Fonctions d'évaluation (dont score d'utilité officiel PhysioNet 2019)

# COMMAND ----------

def compute_physionet_utility(df_eval, pred_binary,
                              dt_early=-12, dt_optimal=-6, dt_late=3,
                              max_u_tp=1.0, min_u_fn=-2.0, u_fp=-0.05, u_tn=0.0):
    """Score d'utilité normalisé du PhysioNet/CinC Challenge 2019.

    df_eval doit contenir : patient_id, heure_sejour, sepsis_label (0/1).
    pred_binary : tableau 0/1 aligné avec df_eval.
    """
    tmp = df_eval[["patient_id", "heure_sejour", "sepsis_label"]].copy()
    tmp["pred"] = np.asarray(pred_binary, dtype=int)
    tmp = tmp.sort_values(["patient_id", "heure_sejour"])

    m_1 = max_u_tp / (dt_optimal - dt_early)
    b_1 = -m_1 * dt_early
    m_2 = -max_u_tp / (dt_late - dt_optimal)
    b_2 = -m_2 * dt_late
    m_3 = min_u_fn / (dt_late - dt_optimal)
    b_3 = -m_3 * dt_optimal

    def _patient_utility(labels, preds):
        n = len(labels)
        is_sepsis = int(labels.any())
        u = np.zeros(n, dtype=float)
        if is_sepsis:
            # Dans PhysioNet, SepsisLabel passe à 1 exactement 6 h avant t_sepsis (dt_optimal = -6)
            t_sepsis = int(np.argmax(labels)) - dt_optimal
            t = np.arange(n, dtype=float)
            dt = t - t_sepsis
            tp = (preds == 1) & (dt >= dt_early) & (dt <= dt_late)
            fn = (preds == 0) & (dt >= dt_optimal) & (dt <= dt_late)
            fp = (preds == 1) & (dt < dt_early)
            # Utilité TP (linéaire 0 -> 1 sur [-12, -6], puis 1 -> 0 sur [-6, +3])
            u[tp & (dt <= dt_optimal)] = m_1 * dt[tp & (dt <= dt_optimal)] + b_1
            u[tp & (dt > dt_optimal)] = m_2 * dt[tp & (dt > dt_optimal)] + b_2
            # Pénalité FN (linéaire 0 -> -2 sur [-6, +3])
            u[fn] = m_3 * dt[fn] + b_3
            # Pénalité FP précoce
            u[fp] = u_fp
        else:
            u[preds == 1] = u_fp
            u[preds == 0] = u_tn
        return float(u.sum())

    obs_u = inaction_u = optimal_u = 0.0
    for _, grp in tmp.groupby("patient_id", sort=False):
        y = grp["sepsis_label"].to_numpy(dtype=int)
        p = grp["pred"].to_numpy(dtype=int)
        zeros = np.zeros_like(y)
        obs_u += _patient_utility(y, p)
        inaction_u += _patient_utility(y, zeros)
        if y.any():
            t_sepsis = int(np.argmax(y)) - dt_optimal
            dt = np.arange(len(y)) - t_sepsis
            best = ((dt >= dt_early) & (dt <= dt_late)).astype(int)
        else:
            best = zeros
        optimal_u += _patient_utility(y, best)

    denom = optimal_u - inaction_u
    return float((obs_u - inaction_u) / denom) if denom != 0 else 0.0


def evaluate_predictions(df_eval, proba, threshold):
    """Calcule les métriques heure par heure et par patient."""
    y = df_eval["sepsis_label"].to_numpy(dtype=int)
    p = np.asarray(proba, dtype=float)
    pred = (p >= threshold).astype(int)

    auroc = float(roc_auc_score(y, p))
    auprc = float(average_precision_score(y, p))
    brier = float(brier_score_loss(y, p))
    utility = compute_physionet_utility(df_eval, pred)

    tp = int(((pred == 1) & (y == 1)).sum())
    n_pos = int((y == 1).sum())
    n_pred = int((pred == 1).sum())
    sens_h = tp / n_pos if n_pos else 0.0
    prec_h = tp / n_pred if n_pred else 0.0
    f1_h = 2 * prec_h * sens_h / (prec_h + sens_h) if prec_h + sens_h else 0.0
    alert_rate = float(pred.mean())

    pat = df_eval[["patient_id", "sepsis_label"]].copy()
    pat["pred"] = pred
    by_pat = pat.groupby("patient_id").agg(y_max=("sepsis_label", "max"), p_max=("pred", "max"))
    sepsis_pats = by_pat[by_pat["y_max"] == 1]
    clean_pats = by_pat[by_pat["y_max"] == 0]
    pat_recall = float(sepsis_pats["p_max"].mean()) if len(sepsis_pats) else 0.0
    pat_fpr = float(clean_pats["p_max"].mean()) if len(clean_pats) else 0.0

    return {
        "auroc": round(auroc, 4),
        "auprc": round(auprc, 4),
        "brier": round(brier, 5),
        "utility_physionet": round(utility, 4),
        "threshold": round(float(threshold), 4),
        "alert_rate_h": round(alert_rate, 4),
        "recall_h": round(sens_h, 4),
        "precision_h": round(prec_h, 4),
        "f1_h": round(f1_h, 4),
        "patient_recall": round(pat_recall, 4),
        "patient_fpr": round(pat_fpr, 4),
    }


def choose_best_threshold(df_val, proba, grid=None):
    """Choisit le seuil qui maximise le score d'utilité PhysioNet sur la validation."""
    if grid is None:
        grid = np.linspace(0.05, 0.90, 18)
    best_t, best_u = 0.5, -1e9
    for t in grid:
        u = compute_physionet_utility(df_val, (proba >= t).astype(int))
        if u > best_u:
            best_u, best_t = u, float(t)
    return best_t, float(best_u)


def choose_guarded_threshold(df_val, proba, baseline_metrics, grid):
    y = df_val["sepsis_label"].to_numpy(dtype=int)
    p = np.asarray(proba, dtype=float)
    best = None
    best_unconstrained = None
    for threshold in grid:
        pred = (p >= threshold).astype(int)
        tp = int(((pred == 1) & (y == 1)).sum())
        n_pred = int(pred.sum())
        precision = tp / n_pred if n_pred else 0.0
        alert_rate = float(pred.mean())
        utility = compute_physionet_utility(df_val, pred)
        candidate = {
            "threshold": float(threshold),
            "utility": utility,
            "precision_h": precision,
            "alert_rate_h": alert_rate,
        }
        if best_unconstrained is None or utility > best_unconstrained["utility"]:
            best_unconstrained = candidate
        if (precision > baseline_metrics["precision_h"]
                and alert_rate <= baseline_metrics["alert_rate_h"]
                and utility >= baseline_metrics["utility_physionet"]
                and (best is None or utility > best["utility"])):
            best = candidate
    return {"qualified": best, "best_unconstrained": best_unconstrained}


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


def split_patients(df, val_frac=0.2, seed=42):
    """Découpe un hôpital par patient_id (jamais par ligne)."""
    pats = np.array(df["patient_id"].unique(), dtype=object)
    rng = np.random.default_rng(seed)
    rng.shuffle(pats)
    n_val = max(1, int(len(pats) * val_frac))
    val_ids = set(pats[:n_val])
    mask = df["patient_id"].isin(val_ids)
    return df[~mask].reset_index(drop=True), df[mask].reset_index(drop=True)


def save_eval_plots(y_true, proba, prefix, out_dir="/tmp/sepsiswatch_plots"):
    """Sauvegarde ROC, PR et courbe de calibration pour MLflow."""
    os.makedirs(out_dir, exist_ok=True)
    paths = []

    fig, axes = plt.subplots(1, 3, figsize=(15, 4))
    # ROC
    fpr, tpr, _ = roc_curve(y_true, proba)
    axes[0].plot(fpr, tpr, label=f"AUROC = {roc_auc_score(y_true, proba):.3f}")
    axes[0].plot([0, 1], [0, 1], "--", color="grey")
    axes[0].set_title(f"{prefix} - ROC")
    axes[0].set_xlabel("FPR")
    axes[0].set_ylabel("TPR")
    axes[0].legend()

    # PR
    prec, rec, _ = precision_recall_curve(y_true, proba)
    axes[1].plot(rec, prec, label=f"AUPRC = {average_precision_score(y_true, proba):.3f}")
    axes[1].axhline(y_true.mean(), linestyle="--", color="grey", label=f"Hasard = {y_true.mean():.3f}")
    axes[1].set_title(f"{prefix} - Precision / Recall")
    axes[1].set_xlabel("Recall")
    axes[1].set_ylabel("Precision")
    axes[1].legend()

    # Calibration
    frac_pos, mean_pred = calibration_curve(y_true, proba, n_bins=10, strategy="quantile")
    axes[2].plot(mean_pred, frac_pos, "o-", label="Modèle")
    axes[2].plot([0, max(mean_pred.max(), 0.2)], [0, max(mean_pred.max(), 0.2)], "--", color="grey", label="Parfait")
    axes[2].set_title(f"{prefix} - Calibration")
    axes[2].set_xlabel("Probabilité prédite")
    axes[2].set_ylabel("Fréquence observée")
    axes[2].legend()

    plt.tight_layout()
    p = f"{out_dir}/{prefix}_eval.png"
    fig.savefig(p, dpi=120)
    plt.close(fig)
    paths.append(p)
    return paths

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2. Chargement de `gold_features_train`

# COMMAND ----------

pdf = spark.table(SOURCE_TABLE).toPandas()
# Nettoyage défensif : les CSV d'historique contiennent 4 lignes tronquées (sepsis_label/heure_sejour NULL)
n_raw = len(pdf)
pdf = pdf.dropna(subset=["patient_id", "hopital", "heure_sejour", "sepsis_label"]).copy()
pdf["heure_sejour"] = pdf["heure_sejour"].astype(int)
pdf["sepsis_label"] = pdf["sepsis_label"].astype(int)
if len(pdf) < n_raw:
    print(f"Lignes tronquées retirées (clé/cible NULL) : {n_raw - len(pdf)}")

FEATURE_COLS = sorted([c for c in pdf.columns if c not in NON_FEATURE_COLS])

print(f"Source        : {SOURCE_TABLE}")
print(f"Lignes total  : {len(pdf):,} | Patients : {pdf['patient_id'].nunique():,}")
print(f"Nb features   : {len(FEATURE_COLS)}")
print("\nRépartition par hôpital :")
print(pdf.groupby("hopital").agg(
    patients=("patient_id", "nunique"),
    lignes=("sepsis_label", "count"),
    taux_sepsis_lignes=("sepsis_label", "mean"),
))

df_A = pdf[pdf["hopital"] == "A"].reset_index(drop=True)
df_B = pdf[pdf["hopital"] == "B"].reset_index(drop=True)
assert len(df_A) > 0 and len(df_B) > 0, "Les hôpitaux A et B doivent être présents dans gold_features_train"

# Apprentissage sur A sans les patients de la démonstration (même règle que entrainement/entrainer.py).
# Le test B -> A reste sur tout l'hôpital A.
ids_A_appris = sorted(df_A["patient_id"].unique())[:N_PATIENTS_A_APPRIS]
df_A_appris = df_A[df_A["patient_id"].isin(ids_A_appris)].reset_index(drop=True)
print(f"Hôpital A : {len(ids_A_appris):,} patients pour apprendre, "
      f"{df_A['patient_id'].nunique() - len(ids_A_appris):,} réservés à la démonstration")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3. Entraînement et suivi MLflow (A → B et B → A)

# COMMAND ----------

mlflow.set_experiment(EXPERIMENT_NAME)
mlflow.set_registry_uri("databricks-uc")

def run_experiment(train_hosp_df, test_hosp_df, train_name, test_name):
    tr_df, val_df = split_patients(train_hosp_df, val_frac=0.2, seed=42)
    X_tr, y_tr = tr_df[FEATURE_COLS], tr_df["sepsis_label"].to_numpy(dtype=int)
    X_val, y_val = val_df[FEATURE_COLS], val_df["sepsis_label"].to_numpy(dtype=int)
    X_te, y_te = test_hosp_df[FEATURE_COLS], test_hosp_df["sepsis_label"].to_numpy(dtype=int)

    pos_weight = float((y_tr == 0).sum() / max(1, (y_tr == 1).sum()))
    results = {}

    # ---------- 1) Baseline : Régression logistique ----------
    with mlflow.start_run(run_name=f"logreg_{train_name}_to_{test_name}") as run:
        pipe = Pipeline([
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
            ("clf", LogisticRegression(max_iter=500, class_weight="balanced", C=0.5)),
        ])
        pipe.fit(X_tr, y_tr)
        p_val = pipe.predict_proba(X_val)[:, 1]
        p_te = pipe.predict_proba(X_te)[:, 1]
        best_t, val_u = choose_best_threshold(val_df, p_val)
        m_val = evaluate_predictions(val_df, p_val, best_t)
        m_te = evaluate_predictions(test_hosp_df, p_te, best_t)

        mlflow.log_params({
            "model_type": "logistic_regression",
            "train_hospital": train_name,
            "test_hospital": test_name,
            "n_features": len(FEATURE_COLS),
            "n_train_rows": len(X_tr),
            "n_test_rows": len(X_te),
            "class_weight": "balanced",
            "best_threshold": round(best_t, 4),
        })
        mlflow.log_metrics({f"val_{k}": v for k, v in m_val.items()})
        mlflow.log_metrics({f"test_{k}": v for k, v in m_te.items()})
        for p in save_eval_plots(y_te, p_te, f"logreg_{train_name}_to_{test_name}"):
            mlflow.log_artifact(p, artifact_path="plots")
        mlflow.sklearn.log_model(
            pipe, artifact_path="model",
            signature=infer_signature(X_val.iloc[:20], p_val[:20]),
        )
        results["logreg"] = {"run_id": run.info.run_id, "val": m_val, "test": m_te, "threshold": best_t}

    # ---------- 2) Modèle principal : LightGBM ----------
    with mlflow.start_run(run_name=f"lgbm_{train_name}_to_{test_name}") as run:
        # scale_pos_weight=1.0 keeps probabilities calibrated; only validation data chooses the candidate.
        base_params = {
            "n_estimators": 800,
            "learning_rate": 0.03,
            "num_leaves": 31,
            "max_depth": 6,
            "min_child_samples": 100,
            "subsample": 0.8,
            "subsample_freq": 1,
            "colsample_bytree": 0.7,
            "reg_alpha": 1.0,
            "reg_lambda": 5.0,
            "scale_pos_weight": 1.0,
            "metric": "average_precision",
            "random_state": 42,
            "n_jobs": -1,
            "verbose": -1,
        }
        param_candidates = {
            "current": base_params,
            "regularized": {
                **base_params,
                "num_leaves": 15,
                "max_depth": 5,
                "min_child_samples": 200,
                "reg_alpha": 2.0,
                "reg_lambda": 10.0,
            },
        }
        threshold_grid = np.linspace(0.01, 0.25, 25)
        baseline_metrics = None
        selected = None
        comparison = []

        for candidate_name, candidate_params in param_candidates.items():
            candidate_model = lgb.LGBMClassifier(**candidate_params)
            candidate_model.fit(
                X_tr, y_tr,
                eval_set=[(X_val, y_val)],
                eval_metric="average_precision",
                callbacks=[lgb.early_stopping(stopping_rounds=50, first_metric_only=True, verbose=False)],
            )
            candidate_p_val = candidate_model.predict_proba(X_val)[:, 1]

            if candidate_name == "current":
                candidate_threshold, _ = choose_best_threshold(val_df, candidate_p_val, grid=threshold_grid)
                candidate_metrics = evaluate_predictions(val_df, candidate_p_val, candidate_threshold)
                baseline_metrics = candidate_metrics
                selected = {
                    "name": candidate_name,
                    "model": candidate_model,
                    "params": candidate_params,
                    "threshold": candidate_threshold,
                    "val": candidate_metrics,
                }
                comparison.append({"candidate": candidate_name, "threshold": candidate_threshold, "val": candidate_metrics})
                continue

            guarded = choose_guarded_threshold(val_df, candidate_p_val, baseline_metrics, threshold_grid)
            if guarded["qualified"] is None:
                comparison.append({
                    "candidate": candidate_name,
                    "qualified": False,
                    "best_unconstrained": guarded["best_unconstrained"],
                })
                continue

            candidate_threshold = guarded["qualified"]["threshold"]
            candidate_metrics = evaluate_predictions(val_df, candidate_p_val, candidate_threshold)
            comparison.append({"candidate": candidate_name, "qualified": True, "threshold": candidate_threshold, "val": candidate_metrics})
            if (candidate_metrics["utility_physionet"] > selected["val"]["utility_physionet"]
                    or (candidate_metrics["utility_physionet"] == selected["val"]["utility_physionet"]
                        and candidate_metrics["precision_h"] > selected["val"]["precision_h"])):
                selected = {
                    "name": candidate_name,
                    "model": candidate_model,
                    "params": candidate_params,
                    "threshold": candidate_threshold,
                    "val": candidate_metrics,
                }

        model = selected["model"]
        params = selected["params"]
        best_t = selected["threshold"]
        m_val = selected["val"]
        p_val = model.predict_proba(X_val)[:, 1]
        p_te = model.predict_proba(X_te)[:, 1]
        m_te = evaluate_predictions(test_hosp_df, p_te, best_t)

        mlflow.log_params({
            **params,
            "model_type": "lightgbm",
            "selected_candidate": selected["name"],
            "train_hospital": train_name,
            "test_hospital": test_name,
            "n_features": len(FEATURE_COLS),
            "n_train_rows": len(X_tr),
            "n_test_rows": len(X_te),
            "best_iteration": int(model.best_iteration_ or params["n_estimators"]),
            "best_threshold": round(best_t, 4),
        })
        mlflow.log_metrics({f"val_{k}": v for k, v in m_val.items()})
        mlflow.log_metrics({f"test_{k}": v for k, v in m_te.items()})
        mlflow.log_dict({"candidates": comparison, "selected": selected["name"]}, "candidate_selection.json")
        mlflow.log_dict({"features": FEATURE_COLS, "threshold": best_t}, "feature_contract.json")
        mlflow.log_dict(build_drift_reference(X_tr, FEATURE_COLS), "drift_reference.json")

        for p in save_eval_plots(y_te, p_te, f"lgbm_{train_name}_to_{test_name}"):
            mlflow.log_artifact(p, artifact_path="plots")

        # Importance globale SHAP sur un échantillon stratifié du jeu de test
        sample_idx = np.random.default_rng(42).choice(len(X_te), size=min(2000, len(X_te)), replace=False)
        X_sample = X_te.iloc[sample_idx]
        explainer = shap.TreeExplainer(model)
        sv = explainer.shap_values(X_sample)
        if isinstance(sv, list):  # compatibilité anciennes versions de shap
            sv = sv[1]
        os.makedirs("/tmp/sepsiswatch_plots", exist_ok=True)
        plt.figure(figsize=(10, 6))
        shap.summary_plot(sv, X_sample, max_display=20, show=False)
        shap_path = f"/tmp/sepsiswatch_plots/lgbm_{train_name}_to_{test_name}_shap.png"
        plt.tight_layout()
        plt.savefig(shap_path, dpi=120, bbox_inches="tight")
        plt.close()
        mlflow.log_artifact(shap_path, artifact_path="plots")

        # Top 20 variables moyennes |SHAP| en JSON
        mean_abs = np.abs(sv).mean(axis=0)
        top_shap = sorted(zip(FEATURE_COLS, mean_abs.tolist()), key=lambda kv: -kv[1])[:20]
        mlflow.log_dict({"top_20_shap": [{"feature": f, "mean_abs_shap": round(v, 5)} for f, v in top_shap]},
                        "shap_global.json")

        mlflow.lightgbm.log_model(
            model, artifact_path="model",
            signature=infer_signature(X_val.iloc[:20], p_val[:20]),
        )
        results["lgbm"] = {
            "run_id": run.info.run_id,
            "val": m_val,
            "test": m_te,
            "threshold": best_t,
            "top_shap": top_shap[:10],
        }
    return results


res_AB = run_experiment(df_A_appris, df_B, "A", "B")
res_BA = run_experiment(df_B, df_A, "B", "A")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 4. Synthèse comparative (à reporter dans le rapport P4)

# COMMAND ----------

rows = []
for direction, res in [("A -> B", res_AB), ("B -> A", res_BA)]:
    for m_name in ("logreg", "lgbm"):
        t = res[m_name]["test"]
        rows.append({"split": direction, "model": m_name, **t})
summary = pd.DataFrame(rows)
display(summary)

# COMMAND ----------
# MAGIC %md
# MAGIC ## 5. Enregistrement du modèle champion dans Unity Catalog Model Registry
# MAGIC On retient le run LightGBM `A -> B` (référence : hôpital A d'entraînement, hôpital B jamais vu en test),
# MAGIC avec promotion de l'alias `champion` seulement si son score d'utilité test est >= à l'actuel champion (s'il existe).

# COMMAND ----------

champion_run_id = res_AB["lgbm"]["run_id"]
champion_utility = res_AB["lgbm"]["test"]["utility_physionet"]
champion_threshold = res_AB["lgbm"]["threshold"]

print(f"Candidat : run_id={champion_run_id}, utility_B={champion_utility}, threshold={champion_threshold:.3f}")

if REGISTER_MODEL:
    client = mlflow.MlflowClient()
    mv = mlflow.register_model(f"runs:/{champion_run_id}/model", MODEL_NAME)
    client.set_model_version_tag(MODEL_NAME, mv.version, "utility_B", str(champion_utility))
    client.set_model_version_tag(MODEL_NAME, mv.version, "precision_B", str(res_AB["lgbm"]["test"]["precision_h"]))
    client.set_model_version_tag(MODEL_NAME, mv.version, "alert_rate_B", str(res_AB["lgbm"]["test"]["alert_rate_h"]))
    client.set_model_version_tag(MODEL_NAME, mv.version, "threshold", str(round(champion_threshold, 4)))
    client.set_model_version_tag(MODEL_NAME, mv.version, "split", "A_to_B")
    client.set_model_version_tag(MODEL_NAME, mv.version, "n_patients_A_appris", str(len(ids_A_appris)))

    promote = True
    try:
        current = client.get_model_version_by_alias(MODEL_NAME, "champion")
        previous_metrics = client.get_run(current.run_id).data.metrics
        prev_u_raw = current.tags.get("utility_B", previous_metrics.get("test_utility_physionet"))
        prev_precision_raw = current.tags.get("precision_B", previous_metrics.get("test_precision_h"))
        prev_alert_rate_raw = current.tags.get("alert_rate_B", previous_metrics.get("test_alert_rate_h"))
        if None in (prev_u_raw, prev_precision_raw, prev_alert_rate_raw):
            print(f"Champion actuel v{current.version} conservé : métriques de garde-fou absentes.")
            promote = False
        else:
            prev_u = float(prev_u_raw)
            prev_precision = float(prev_precision_raw)
            prev_alert_rate = float(prev_alert_rate_raw)
            candidate_precision = res_AB["lgbm"]["test"]["precision_h"]
            candidate_alert_rate = res_AB["lgbm"]["test"]["alert_rate_h"]
            if (champion_utility < prev_u or candidate_precision <= prev_precision
                    or candidate_alert_rate > prev_alert_rate):
                print(
                    f"Champion actuel (v{current.version}) conservé : "
                    f"utility {prev_u:.4f}, précision/h {prev_precision:.4f}, alertes/h {prev_alert_rate:.4f}."
                )
                promote = False
    except MlflowException as exc:
        if getattr(exc, "error_code", None) in {"RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"}:
            print("Aucun champion précédent : première promotion.")
        else:
            raise

    if promote:
        client.set_registered_model_alias(MODEL_NAME, "champion", mv.version)
        print(f"Modèle {MODEL_NAME} v{mv.version} promu avec l'alias 'champion' !")
