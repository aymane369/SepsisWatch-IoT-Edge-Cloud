# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Analyses descriptives (SQL)
# MAGIC 12 indicateurs calculés en SQL sur les tables Silver. Chaque cellule est une requête indépendante, rejouable à tout moment.
# MAGIC La définition de chaque indicateur (signification, formule, données, exemple chiffré, interprétation, limites) est dans
# MAGIC `INDICATEURS.md`, avec le même identifiant (A1, B2, ...).
# MAGIC
# MAGIC | Groupe | Indicateurs |
# MAGIC |---|---|
# MAGIC | A. Qualité des données | A1 valeurs manquantes · A2 couverture du labo · A3 qualité du dernier cycle |
# MAGIC | B. Activité par service | B1 charge de surveillance · B2 niveau NEWS2 · B3 alertes du modèle Edge · B4 patients à haute priorité |
# MAGIC | C. Clinique | C1 constantes par âge · C2 hyperlactatémie · C3 délai avant le premier lactate |
# MAGIC | D. Chaîne de traitement | D1 latence réseau · D2 heures perdues |

# COMMAND ----------
# MAGIC %md
# MAGIC ## A1 · Taux de valeurs manquantes par constante

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT constante, ROUND(100 * manquants / total, 1) AS manquant_pct
# MAGIC FROM (
# MAGIC   SELECT 'hr' AS constante, SUM(CASE WHEN hr IS NULL THEN 1 ELSE 0 END) AS manquants, COUNT(*) AS total FROM workspace.sepsiswatch.silver_vitals
# MAGIC   UNION ALL SELECT 'o2sat', SUM(CASE WHEN o2sat IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM workspace.sepsiswatch.silver_vitals
# MAGIC   UNION ALL SELECT 'temp', SUM(CASE WHEN temp IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM workspace.sepsiswatch.silver_vitals
# MAGIC   UNION ALL SELECT 'sbp', SUM(CASE WHEN sbp IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM workspace.sepsiswatch.silver_vitals
# MAGIC   UNION ALL SELECT 'map', SUM(CASE WHEN map IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM workspace.sepsiswatch.silver_vitals
# MAGIC   UNION ALL SELECT 'dbp', SUM(CASE WHEN dbp IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM workspace.sepsiswatch.silver_vitals
# MAGIC   UNION ALL SELECT 'resp', SUM(CASE WHEN resp IS NULL THEN 1 ELSE 0 END), COUNT(*) FROM workspace.sepsiswatch.silver_vitals
# MAGIC )
# MAGIC ORDER BY manquant_pct DESC

# COMMAND ----------
# MAGIC %md
# MAGIC ## A2 · Couverture du labo

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT COUNT(*) AS heures_patient,
# MAGIC        ROUND(100 * AVG(CASE WHEN a_labo THEN 1.0 ELSE 0.0 END), 1) AS avec_labo_pct,
# MAGIC        ROUND(100 * AVG(CASE WHEN Lactate IS NOT NULL THEN 1.0 ELSE 0.0 END), 1) AS avec_lactate_pct
# MAGIC FROM workspace.sepsiswatch.silver_vitals

# COMMAND ----------
# MAGIC %md
# MAGIC ## A3 · Qualité du dernier cycle (table silver_quality)

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT metric, value
# MAGIC FROM workspace.sepsiswatch.silver_quality
# MAGIC WHERE run_time = (SELECT MAX(run_time) FROM workspace.sepsiswatch.silver_quality)
# MAGIC   AND (metric LIKE 'vitals_%' OR metric LIKE 'out_of_range_%')
# MAGIC ORDER BY metric

# COMMAND ----------
# MAGIC %md
# MAGIC ## B1 · Charge de surveillance par service

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT service,
# MAGIC        COUNT(DISTINCT patient_id) AS patients,
# MAGIC        COUNT(*) AS mesures,
# MAGIC        ROUND(COUNT(*) * 1.0 / COUNT(DISTINCT patient_id), 1) AS mesures_par_patient
# MAGIC FROM workspace.sepsiswatch.silver_vitals
# MAGIC GROUP BY service
# MAGIC ORDER BY service

# COMMAND ----------
# MAGIC %md
# MAGIC ## B2 · Répartition du niveau NEWS2 par service

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT service,
# MAGIC        ROUND(100 * AVG(CASE WHEN niveau = 'faible' THEN 1.0 ELSE 0.0 END), 1) AS faible_pct,
# MAGIC        ROUND(100 * AVG(CASE WHEN niveau = 'moyen' THEN 1.0 ELSE 0.0 END), 1) AS moyen_pct,
# MAGIC        ROUND(100 * AVG(CASE WHEN niveau = 'eleve' THEN 1.0 ELSE 0.0 END), 1) AS eleve_pct,
# MAGIC        ROUND(100 * AVG(CASE WHEN niveau = 'indetermine' THEN 1.0 ELSE 0.0 END), 1) AS indetermine_pct
# MAGIC FROM workspace.sepsiswatch.silver_vitals
# MAGIC GROUP BY service
# MAGIC ORDER BY service

# COMMAND ----------
# MAGIC %md
# MAGIC ## B3 · Alertes du modèle Edge par service

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT service,
# MAGIC        ROUND(100 * AVG(CASE WHEN risque_alerte THEN 1.0 ELSE 0.0 END), 1) AS heures_en_alerte_pct,
# MAGIC        ROUND(AVG(risque_edge), 3) AS risque_edge_moyen
# MAGIC FROM workspace.sepsiswatch.silver_vitals
# MAGIC GROUP BY service
# MAGIC ORDER BY service

# COMMAND ----------
# MAGIC %md
# MAGIC ## B4 · Patients ayant atteint une priorité urgente ou critique

# COMMAND ----------
# MAGIC %sql
# MAGIC WITH par_patient AS (
# MAGIC   SELECT service, patient_id,
# MAGIC          MAX(CASE priorite WHEN 'critique' THEN 3 WHEN 'urgente' THEN 2 WHEN 'vigilance' THEN 1 ELSE 0 END) AS niveau_max
# MAGIC   FROM workspace.sepsiswatch.silver_vitals
# MAGIC   GROUP BY service, patient_id
# MAGIC )
# MAGIC SELECT service,
# MAGIC        COUNT(*) AS patients,
# MAGIC        SUM(CASE WHEN niveau_max >= 2 THEN 1 ELSE 0 END) AS patients_urgents_ou_critiques,
# MAGIC        ROUND(100 * AVG(CASE WHEN niveau_max >= 2 THEN 1.0 ELSE 0.0 END), 1) AS part_pct
# MAGIC FROM par_patient
# MAGIC GROUP BY service
# MAGIC ORDER BY service

# COMMAND ----------
# MAGIC %md
# MAGIC ## C1 · Constantes moyennes par tranche d'âge

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT CASE WHEN age < 40 THEN '< 40 ans' WHEN age < 60 THEN '40-59 ans' WHEN age < 80 THEN '60-79 ans' ELSE '80 ans et plus' END AS tranche_age,
# MAGIC        COUNT(DISTINCT patient_id) AS patients,
# MAGIC        ROUND(AVG(hr), 1) AS frequence_cardiaque_moy,
# MAGIC        ROUND(AVG(resp), 1) AS frequence_respiratoire_moy,
# MAGIC        ROUND(AVG(sbp), 1) AS pression_systolique_moy
# MAGIC FROM workspace.sepsiswatch.silver_vitals
# MAGIC WHERE age IS NOT NULL
# MAGIC GROUP BY CASE WHEN age < 40 THEN '< 40 ans' WHEN age < 60 THEN '40-59 ans' WHEN age < 80 THEN '60-79 ans' ELSE '80 ans et plus' END
# MAGIC ORDER BY MIN(age)

# COMMAND ----------
# MAGIC %md
# MAGIC ## C2 · Part des patients en hyperlactatémie (lactate > 2)

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT COUNT(DISTINCT CASE WHEN Lactate IS NOT NULL THEN patient_id END) AS patients_avec_lactate,
# MAGIC        COUNT(DISTINCT CASE WHEN Lactate > 2 THEN patient_id END) AS patients_lactate_sup_2,
# MAGIC        ROUND(100 * COUNT(DISTINCT CASE WHEN Lactate > 2 THEN patient_id END)
# MAGIC              / NULLIF(COUNT(DISTINCT CASE WHEN Lactate IS NOT NULL THEN patient_id END), 0), 1) AS part_pct
# MAGIC FROM workspace.sepsiswatch.silver_vitals

# COMMAND ----------
# MAGIC %md
# MAGIC ## C3 · Délai avant le premier lactate (en heures de séjour)

# COMMAND ----------
# MAGIC %sql
# MAGIC WITH premier AS (
# MAGIC   SELECT patient_id, MIN(heure_sejour) AS heure_premier_lactate
# MAGIC   FROM workspace.sepsiswatch.silver_vitals
# MAGIC   WHERE Lactate IS NOT NULL
# MAGIC   GROUP BY patient_id
# MAGIC )
# MAGIC SELECT COUNT(*) AS patients,
# MAGIC        ROUND(AVG(heure_premier_lactate), 1) AS moyenne_h,
# MAGIC        percentile_approx(heure_premier_lactate, 0.5) AS mediane_h
# MAGIC FROM premier

# COMMAND ----------
# MAGIC %md
# MAGIC ## D1 · Latence réseau par passerelle

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT passerelle,
# MAGIC        COUNT(*) AS mesures,
# MAGIC        percentile_approx(latence_reseau_ms, 0.5) AS p50_ms,
# MAGIC        percentile_approx(latence_reseau_ms, 0.95) AS p95_ms,
# MAGIC        ROUND(MAX(latence_reseau_ms), 1) AS max_ms
# MAGIC FROM workspace.sepsiswatch.silver_vitals
# MAGIC GROUP BY passerelle
# MAGIC ORDER BY passerelle

# COMMAND ----------
# MAGIC %md
# MAGIC ## D2 · Heures perdues par service

# COMMAND ----------
# MAGIC %sql
# MAGIC SELECT service,
# MAGIC        COUNT(*) AS mesures,
# MAGIC        SUM(heures_manquantes) AS heures_manquantes,
# MAGIC        ROUND(100 * SUM(heures_manquantes) / NULLIF(COUNT(*) + SUM(heures_manquantes), 0), 1) AS heures_perdues_pct
# MAGIC FROM workspace.sepsiswatch.silver_vitals
# MAGIC GROUP BY service
# MAGIC ORDER BY service
