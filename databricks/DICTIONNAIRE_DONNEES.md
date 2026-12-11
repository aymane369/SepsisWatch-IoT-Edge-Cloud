# Dictionnaire des données (Databricks, P3)

Schéma Unity Catalog : `workspace.sepsiswatch`. Les noms et les types ci-dessous sont générés à partir des notebooks `01_bronze.py` et `02_silver.py`.
La définition des variables du modèle (table Gold) est dans `GOLD_FEATURES.md`.

## 1. Sources et limites (cahier des charges, §5.2)

| Source | Nature | Volume utilisé | Accès | Limites de représentativité |
|---|---|---|---|---|
| Constantes vitales | Rejeu de vrais patients PhysioNet (Challenge 2019) par un simulateur, avec une horloge accélérée | 40 336 patients, 1 552 210 heures de séjour (hôpital A : 20 336 patients, B : 20 000) | Fichiers `.psv` PhysioNet, hors Git | Données de réanimation étrangères, pas marocaines ; l'horloge et les horodatages sont simulés |
| Dossier patient | Première ligne de chaque fichier PhysioNet, rangée dans PostgreSQL | 40 336 fiches | Base PostgreSQL du pont | Âge, sexe, unités et délai d'admission seulement |
| Labo | API FastAPI qui ne renvoie que les analyses mesurées à l'heure demandée | 26 analyses | API `labo` du pont | Les valeurs viennent du même fichier que les constantes : le découpage en trois sources est une simulation |
| Cible | Colonne `SepsisLabel` de PhysioNet | Historique d'entraînement seulement | Fichier `historique_A/B.csv` | Jamais envoyée dans le flux. Hôpital A : 8,8 % des patients ont un sepsis (2,17 % des lignes) ; hôpital B : 5,7 % des patients (1,41 % des lignes) |

Pseudonymisation : l'identifiant du patient est remplacé par un HMAC-SHA256 avec une clé secrète avant l'envoi dans Kafka ; Databricks ne voit jamais le vrai identifiant.
Valeurs étranges connues : l'unité du lactate dans le jeu PhysioNet est documentée autrement, mais les valeurs ont l'ordre de grandeur du mmol/L (médiane 2,0) ;
la FiO2 peut dépasser 1 (jusqu'à 10) ; seules les constantes vitales ont des plages de valeurs dans Silver, pas les analyses de labo.

## 2. Zone d'arrivée (Volume)

`/Volumes/workspace/sepsiswatch/landing/` contient `vitals/`, `patients/` et `labo/` (fichiers JSONL déposés par le pont), `history/` (fichiers CSV de l'historique)
et `_checkpoints/` (mémoire d'Auto Loader : ne pas toucher).

## 3. Bronze : le brut, sans modification

Chaque table Bronze a les colonnes du fichier, plus trois colonnes techniques : `_rescued_data`, `_source_file`, `_ingest_time`.

### bronze_vitals (une ligne par mesure reçue)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `heure_sejour` | bigint | Numéro de l'heure dans le séjour en réanimation (numéro de ligne dans le fichier du patient, à partir de 1) |
| `timestamp` | string | Moment où le simulateur a publié la mesure (texte ISO 8601, horloge accélérée) |
| `service` | bigint | Service de soins, de 1 à 4 (20 lits chacun) |
| `lit` | bigint | Numéro du lit, de 1 à 80 |
| `passerelle` | bigint | Numéro de la passerelle Edge qui a traité la mesure |
| `hr` | double | Fréquence cardiaque (battements par minute) |
| `o2sat` | double | Saturation en oxygène (%) |
| `temp` | double | Température (°C) |
| `sbp` | double | Pression artérielle systolique (mmHg) |
| `map` | double | Pression artérielle moyenne (mmHg) |
| `dbp` | double | Pression artérielle diastolique (mmHg) |
| `resp` | double | Fréquence respiratoire (cycles par minute) |
| `news2` | bigint | Score NEWS2 partiel calculé par la passerelle (somme des points des paramètres disponibles) |
| `news2_nb_params` | bigint | Nombre de paramètres utilisés dans le score (moins de 3 : niveau indéterminé) |
| `news2_nb_reprises` | bigint | Nombre de ces paramètres repris d'une heure précédente (6 h au plus) |
| `niveau` | string | Niveau de gravité NEWS2 : faible, moyen, eleve ou indetermine |
| `priorite` | string | Priorité d'alerte (grille NEWS2 et modèle Edge) : aucune, vigilance, urgente ou critique |
| `alerte` | string | Événement d'alerte de l'heure : nouvelle, rappel ou fin (vide sinon) |
| `alerte_niveau` | string | Niveau de l'alerte en cours pour le patient |
| `valeurs_rejetees` | array<string> | Constantes rejetées par la passerelle parce qu'hors bornes |
| `incoherences` | array<string> | Incohérences détectées par la passerelle (par exemple entre les pressions) |
| `heures_manquantes` | bigint | Nombre d'heures sans message depuis la mesure précédente du patient |
| `modele` | string | Modèle Edge utilisé : en_ligne (apprend pendant le fonctionnement) ou fixe |
| `modele_nb_patients` | bigint | Nombre de patients déjà appris par le modèle en ligne |
| `risque_edge` | double | Risque de sepsis calculé par le modèle Edge, de 0 à 1 |
| `risque_alerte` | boolean | Vrai si le risque dépasse le seuil d'alerte du modèle Edge |
| `risque_explication` | array<string> | Variables qui font le plus monter le risque |
| `latence_reseau_ms` | double | Délai entre l'émission par le simulateur et la réception par la passerelle (ms) |
| `traitement_ms` | double | Durée du traitement dans la passerelle (ms) |
| `schema_version` | bigint | Version du format du message |
| `ingestion_ts` | string | Moment où le pont a écrit la ligne dans un fichier (texte ISO 8601) |
| `_rescued_data` | string | Champs inattendus du fichier, conservés en JSON au lieu de faire échouer le chargement |
| `_source_file` | string | Chemin du fichier d'où vient la ligne |
| `_ingest_time` | timestamp | Moment où Auto Loader a chargé la ligne |

### bronze_patients (une ligne par fiche reçue, renvoyée si le pont redémarre)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `hopital` | string | Hôpital d'origine dans PhysioNet : A ou B |
| `age` | double | Âge (années) |
| `sexe` | bigint | 0 = femme, 1 = homme |
| `unit1` | bigint | 1 si le patient est en réanimation médicale (vide si inconnu) |
| `unit2` | bigint | 1 si le patient est en réanimation chirurgicale (vide si inconnu) |
| `hosp_adm_time` | double | Heures entre l'arrivée à l'hôpital et l'entrée en réanimation (négatif) |
| `ingestion_ts` | string | Moment où le pont a écrit la ligne dans un fichier (texte ISO 8601) |
| `_rescued_data` | string | Champs inattendus du fichier, conservés en JSON au lieu de faire échouer le chargement |
| `_source_file` | string | Chemin du fichier d'où vient la ligne |
| `_ingest_time` | timestamp | Moment où Auto Loader a chargé la ligne |

### bronze_labo (une ligne par heure avec au moins une analyse)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `heure_sejour` | bigint | Numéro de l'heure dans le séjour en réanimation (numéro de ligne dans le fichier du patient, à partir de 1) |
| `BaseExcess` | double | Analyse de labo : excès de base (NULL si non mesurée cette heure-là) |
| `HCO3` | double | Analyse de labo : bicarbonate (NULL si non mesurée cette heure-là) |
| `FiO2` | double | Analyse de labo : fraction d'oxygène inspiré (NULL si non mesurée cette heure-là) |
| `pH` | double | Analyse de labo : pH sanguin (NULL si non mesurée cette heure-là) |
| `PaCO2` | double | Analyse de labo : pression partielle de CO2 (NULL si non mesurée cette heure-là) |
| `SaO2` | double | Analyse de labo : saturation artérielle en oxygène (NULL si non mesurée cette heure-là) |
| `AST` | double | Analyse de labo : transaminase (ASAT) (NULL si non mesurée cette heure-là) |
| `BUN` | double | Analyse de labo : urée sanguine (NULL si non mesurée cette heure-là) |
| `Alkalinephos` | double | Analyse de labo : phosphatases alcalines (NULL si non mesurée cette heure-là) |
| `Calcium` | double | Analyse de labo : calcium (NULL si non mesurée cette heure-là) |
| `Chloride` | double | Analyse de labo : chlorure (NULL si non mesurée cette heure-là) |
| `Creatinine` | double | Analyse de labo : créatinine (NULL si non mesurée cette heure-là) |
| `Bilirubin_direct` | double | Analyse de labo : bilirubine directe (NULL si non mesurée cette heure-là) |
| `Glucose` | double | Analyse de labo : glucose (NULL si non mesurée cette heure-là) |
| `Lactate` | double | Analyse de labo : lactate (NULL si non mesurée cette heure-là) |
| `Magnesium` | double | Analyse de labo : magnésium (NULL si non mesurée cette heure-là) |
| `Phosphate` | double | Analyse de labo : phosphate (NULL si non mesurée cette heure-là) |
| `Potassium` | double | Analyse de labo : potassium (NULL si non mesurée cette heure-là) |
| `Bilirubin_total` | double | Analyse de labo : bilirubine totale (NULL si non mesurée cette heure-là) |
| `TroponinI` | double | Analyse de labo : troponine I (NULL si non mesurée cette heure-là) |
| `Hct` | double | Analyse de labo : hématocrite (NULL si non mesurée cette heure-là) |
| `Hgb` | double | Analyse de labo : hémoglobine (NULL si non mesurée cette heure-là) |
| `PTT` | double | Analyse de labo : temps de céphaline (PTT) (NULL si non mesurée cette heure-là) |
| `WBC` | double | Analyse de labo : globules blancs (NULL si non mesurée cette heure-là) |
| `Fibrinogen` | double | Analyse de labo : fibrinogène (NULL si non mesurée cette heure-là) |
| `Platelets` | double | Analyse de labo : plaquettes (NULL si non mesurée cette heure-là) |
| `ingestion_ts` | string | Moment où le pont a écrit la ligne dans un fichier (texte ISO 8601) |
| `_rescued_data` | string | Champs inattendus du fichier, conservés en JSON au lieu de faire échouer le chargement |
| `_source_file` | string | Chemin du fichier d'où vient la ligne |
| `_ingest_time` | timestamp | Moment où Auto Loader a chargé la ligne |

## 4. Silver : nettoyé, sans doublon, joint

Règles : champs obligatoires (`patient_id`, `heure_sejour` ≥ 1, horodatage lisible) sinon rejet ; une ligne par (`patient_id`, `heure_sejour`) ;
une constante hors plage devient NULL (hr 20-250, o2sat 50-100, temp 25-45, sbp 40-300, map 20-200, dbp 10-200, resp 4-60).
Silver est recalculé en entier depuis Bronze à chaque exécution.

### silver_vitals (une ligne par patient et par heure : mesures + fiche patient + labo)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `heure_sejour` | bigint | Numéro de l'heure dans le séjour en réanimation (numéro de ligne dans le fichier du patient, à partir de 1) |
| `ts` | timestamp | Horodatage de la mesure (timestamp, converti depuis `timestamp`) |
| `service` | bigint | Service de soins, de 1 à 4 (20 lits chacun) |
| `lit` | bigint | Numéro du lit, de 1 à 80 |
| `passerelle` | bigint | Numéro de la passerelle Edge qui a traité la mesure |
| `hr` | double | Fréquence cardiaque (battements par minute) |
| `o2sat` | double | Saturation en oxygène (%) |
| `temp` | double | Température (°C) |
| `sbp` | double | Pression artérielle systolique (mmHg) |
| `map` | double | Pression artérielle moyenne (mmHg) |
| `dbp` | double | Pression artérielle diastolique (mmHg) |
| `resp` | double | Fréquence respiratoire (cycles par minute) |
| `news2` | bigint | Score NEWS2 partiel calculé par la passerelle (somme des points des paramètres disponibles) |
| `news2_nb_params` | bigint | Nombre de paramètres utilisés dans le score (moins de 3 : niveau indéterminé) |
| `niveau` | string | Niveau de gravité NEWS2 : faible, moyen, eleve ou indetermine |
| `priorite` | string | Priorité d'alerte (grille NEWS2 et modèle Edge) : aucune, vigilance, urgente ou critique |
| `risque_edge` | double | Risque de sepsis calculé par le modèle Edge, de 0 à 1 |
| `risque_alerte` | boolean | Vrai si le risque dépasse le seuil d'alerte du modèle Edge |
| `nb_valeurs_rejetees_edge` | int | Nombre de constantes rejetées par la passerelle (taille de `valeurs_rejetees`) |
| `heures_manquantes` | bigint | Nombre d'heures sans message depuis la mesure précédente du patient |
| `latence_reseau_ms` | double | Délai entre l'émission par le simulateur et la réception par la passerelle (ms) |
| `ingestion_ts` | string | Moment où le pont a écrit la ligne dans un fichier (texte ISO 8601) |
| `hopital` | string | Hôpital d'origine dans PhysioNet : A ou B |
| `age` | double | Âge (années) |
| `sexe` | bigint | 0 = femme, 1 = homme |
| `unit1` | bigint | 1 si le patient est en réanimation médicale (vide si inconnu) |
| `unit2` | bigint | 1 si le patient est en réanimation chirurgicale (vide si inconnu) |
| `hosp_adm_time` | double | Heures entre l'arrivée à l'hôpital et l'entrée en réanimation (négatif) |
| `BaseExcess` | double | Analyse de labo : excès de base (NULL si non mesurée cette heure-là) |
| `HCO3` | double | Analyse de labo : bicarbonate (NULL si non mesurée cette heure-là) |
| `FiO2` | double | Analyse de labo : fraction d'oxygène inspiré (NULL si non mesurée cette heure-là) |
| `pH` | double | Analyse de labo : pH sanguin (NULL si non mesurée cette heure-là) |
| `PaCO2` | double | Analyse de labo : pression partielle de CO2 (NULL si non mesurée cette heure-là) |
| `SaO2` | double | Analyse de labo : saturation artérielle en oxygène (NULL si non mesurée cette heure-là) |
| `AST` | double | Analyse de labo : transaminase (ASAT) (NULL si non mesurée cette heure-là) |
| `BUN` | double | Analyse de labo : urée sanguine (NULL si non mesurée cette heure-là) |
| `Alkalinephos` | double | Analyse de labo : phosphatases alcalines (NULL si non mesurée cette heure-là) |
| `Calcium` | double | Analyse de labo : calcium (NULL si non mesurée cette heure-là) |
| `Chloride` | double | Analyse de labo : chlorure (NULL si non mesurée cette heure-là) |
| `Creatinine` | double | Analyse de labo : créatinine (NULL si non mesurée cette heure-là) |
| `Bilirubin_direct` | double | Analyse de labo : bilirubine directe (NULL si non mesurée cette heure-là) |
| `Glucose` | double | Analyse de labo : glucose (NULL si non mesurée cette heure-là) |
| `Lactate` | double | Analyse de labo : lactate (NULL si non mesurée cette heure-là) |
| `Magnesium` | double | Analyse de labo : magnésium (NULL si non mesurée cette heure-là) |
| `Phosphate` | double | Analyse de labo : phosphate (NULL si non mesurée cette heure-là) |
| `Potassium` | double | Analyse de labo : potassium (NULL si non mesurée cette heure-là) |
| `Bilirubin_total` | double | Analyse de labo : bilirubine totale (NULL si non mesurée cette heure-là) |
| `TroponinI` | double | Analyse de labo : troponine I (NULL si non mesurée cette heure-là) |
| `Hct` | double | Analyse de labo : hématocrite (NULL si non mesurée cette heure-là) |
| `Hgb` | double | Analyse de labo : hémoglobine (NULL si non mesurée cette heure-là) |
| `PTT` | double | Analyse de labo : temps de céphaline (PTT) (NULL si non mesurée cette heure-là) |
| `WBC` | double | Analyse de labo : globules blancs (NULL si non mesurée cette heure-là) |
| `Fibrinogen` | double | Analyse de labo : fibrinogène (NULL si non mesurée cette heure-là) |
| `Platelets` | double | Analyse de labo : plaquettes (NULL si non mesurée cette heure-là) |
| `a_labo` | boolean | Vrai si au moins une analyse de labo a été mesurée cette heure-là |

### silver_patients (une ligne par patient, la fiche la plus récente)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `hopital` | string | Hôpital d'origine dans PhysioNet : A ou B |
| `age` | double | Âge (années) |
| `sexe` | bigint | 0 = femme, 1 = homme |
| `unit1` | bigint | 1 si le patient est en réanimation médicale (vide si inconnu) |
| `unit2` | bigint | 1 si le patient est en réanimation chirurgicale (vide si inconnu) |
| `hosp_adm_time` | double | Heures entre l'arrivée à l'hôpital et l'entrée en réanimation (négatif) |

### silver_labo (une ligne par patient et par heure)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `heure_sejour` | bigint | Numéro de l'heure dans le séjour en réanimation (numéro de ligne dans le fichier du patient, à partir de 1) |
| `BaseExcess` | double | Analyse de labo : excès de base (NULL si non mesurée cette heure-là) |
| `HCO3` | double | Analyse de labo : bicarbonate (NULL si non mesurée cette heure-là) |
| `FiO2` | double | Analyse de labo : fraction d'oxygène inspiré (NULL si non mesurée cette heure-là) |
| `pH` | double | Analyse de labo : pH sanguin (NULL si non mesurée cette heure-là) |
| `PaCO2` | double | Analyse de labo : pression partielle de CO2 (NULL si non mesurée cette heure-là) |
| `SaO2` | double | Analyse de labo : saturation artérielle en oxygène (NULL si non mesurée cette heure-là) |
| `AST` | double | Analyse de labo : transaminase (ASAT) (NULL si non mesurée cette heure-là) |
| `BUN` | double | Analyse de labo : urée sanguine (NULL si non mesurée cette heure-là) |
| `Alkalinephos` | double | Analyse de labo : phosphatases alcalines (NULL si non mesurée cette heure-là) |
| `Calcium` | double | Analyse de labo : calcium (NULL si non mesurée cette heure-là) |
| `Chloride` | double | Analyse de labo : chlorure (NULL si non mesurée cette heure-là) |
| `Creatinine` | double | Analyse de labo : créatinine (NULL si non mesurée cette heure-là) |
| `Bilirubin_direct` | double | Analyse de labo : bilirubine directe (NULL si non mesurée cette heure-là) |
| `Glucose` | double | Analyse de labo : glucose (NULL si non mesurée cette heure-là) |
| `Lactate` | double | Analyse de labo : lactate (NULL si non mesurée cette heure-là) |
| `Magnesium` | double | Analyse de labo : magnésium (NULL si non mesurée cette heure-là) |
| `Phosphate` | double | Analyse de labo : phosphate (NULL si non mesurée cette heure-là) |
| `Potassium` | double | Analyse de labo : potassium (NULL si non mesurée cette heure-là) |
| `Bilirubin_total` | double | Analyse de labo : bilirubine totale (NULL si non mesurée cette heure-là) |
| `TroponinI` | double | Analyse de labo : troponine I (NULL si non mesurée cette heure-là) |
| `Hct` | double | Analyse de labo : hématocrite (NULL si non mesurée cette heure-là) |
| `Hgb` | double | Analyse de labo : hémoglobine (NULL si non mesurée cette heure-là) |
| `PTT` | double | Analyse de labo : temps de céphaline (PTT) (NULL si non mesurée cette heure-là) |
| `WBC` | double | Analyse de labo : globules blancs (NULL si non mesurée cette heure-là) |
| `Fibrinogen` | double | Analyse de labo : fibrinogène (NULL si non mesurée cette heure-là) |
| `Platelets` | double | Analyse de labo : plaquettes (NULL si non mesurée cette heure-là) |

### silver_vitals_rejects (lignes refusées)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `heure_sejour` | bigint | Numéro de l'heure dans le séjour en réanimation (numéro de ligne dans le fichier du patient, à partir de 1) |
| `timestamp` | string | Moment où le simulateur a publié la mesure (texte ISO 8601, horloge accélérée) |
| `_motif` | string | Raison du rejet de la ligne |
| `_source_file` | string | Chemin du fichier d'où vient la ligne |
| `_ingest_time` | timestamp | Moment où Auto Loader a chargé la ligne |

Motifs : `patient_id manquant`, `heure_sejour manquante ou < 1`, `timestamp illisible`.

### silver_quality (indicateurs de qualité, format long : une ligne par indicateur et par exécution)

| Colonne | Type | Signification |
|---|---|---|
| `run_time` | timestamp | Moment de l'exécution de Silver |
| `metric` | string | Nom de l'indicateur |
| `value` | double | Valeur |

Indicateurs : `patients_bronze_rows`, `patients_silver_rows`, `labo_bronze_rows`, `labo_silver_rows`, `vitals_bronze_rows`, `vitals_rejected_rows`, `vitals_duplicates_removed`, `vitals_silver_rows`, `vitals_invalid_rate`, `vitals_without_patient_record`, `vitals_with_lab_values`, `out_of_range_<constante>` (valeurs mises à NULL) et `missing_rate_<constante>` (part de NULL après nettoyage), pour les 7 constantes vitales.

## 5. Gold : les variables du modèle

`gold_features` : une ligne par patient et par heure, 109 colonnes (voir `GOLD_FEATURES.md`). Conventions de nom :
`<x>_last` (dernière valeur connue), `<x>_age_h` (heures depuis cette mesure), `<x>_n_obs_6h` (nombre de mesures sur 6 h),
`<x>_mean_6h`, `_min_6h`, `_max_6h`, `_std_6h`, `_slope_6h` (statistiques et pente sur 6 h), `<analyse>_max_24h` / `_min_24h` (pire valeur sur 24 h),
`icu_los_h` (heures depuis l'arrivée en réanimation), `shock_index`, `pulse_pressure`, `map_lt65`, `o2sat_fio2_ratio`, `sirs_count`, `qsofa_partial`, `n_labo_6h`.
Aucune variable ne regarde après l'heure courante.

## 6. Historique d'entraînement

### silver_history (hôpitaux A et B, séjours complets avec la cible)
| Colonne | Type | Signification |
|---|---|---|
| `patient_id` | string | Identifiant pseudonymisé du patient : « x » suivi de 16 caractères hexadécimaux (HMAC-SHA256 avec une clé secrète) |
| `heure_sejour` | bigint | Numéro de l'heure dans le séjour en réanimation (numéro de ligne dans le fichier du patient, à partir de 1) |
| `hr` | double | Fréquence cardiaque (battements par minute) |
| `o2sat` | double | Saturation en oxygène (%) |
| `temp` | double | Température (°C) |
| `sbp` | double | Pression artérielle systolique (mmHg) |
| `map` | double | Pression artérielle moyenne (mmHg) |
| `dbp` | double | Pression artérielle diastolique (mmHg) |
| `resp` | double | Fréquence respiratoire (cycles par minute) |
| `hopital` | string | Hôpital d'origine dans PhysioNet : A ou B |
| `age` | double | Âge (années) |
| `sexe` | bigint | 0 = femme, 1 = homme |
| `unit1` | bigint | 1 si le patient est en réanimation médicale (vide si inconnu) |
| `unit2` | bigint | 1 si le patient est en réanimation chirurgicale (vide si inconnu) |
| `hosp_adm_time` | double | Heures entre l'arrivée à l'hôpital et l'entrée en réanimation (négatif) |
| `BaseExcess` | double | Analyse de labo : excès de base (NULL si non mesurée cette heure-là) |
| `HCO3` | double | Analyse de labo : bicarbonate (NULL si non mesurée cette heure-là) |
| `FiO2` | double | Analyse de labo : fraction d'oxygène inspiré (NULL si non mesurée cette heure-là) |
| `pH` | double | Analyse de labo : pH sanguin (NULL si non mesurée cette heure-là) |
| `PaCO2` | double | Analyse de labo : pression partielle de CO2 (NULL si non mesurée cette heure-là) |
| `SaO2` | double | Analyse de labo : saturation artérielle en oxygène (NULL si non mesurée cette heure-là) |
| `AST` | double | Analyse de labo : transaminase (ASAT) (NULL si non mesurée cette heure-là) |
| `BUN` | double | Analyse de labo : urée sanguine (NULL si non mesurée cette heure-là) |
| `Alkalinephos` | double | Analyse de labo : phosphatases alcalines (NULL si non mesurée cette heure-là) |
| `Calcium` | double | Analyse de labo : calcium (NULL si non mesurée cette heure-là) |
| `Chloride` | double | Analyse de labo : chlorure (NULL si non mesurée cette heure-là) |
| `Creatinine` | double | Analyse de labo : créatinine (NULL si non mesurée cette heure-là) |
| `Bilirubin_direct` | double | Analyse de labo : bilirubine directe (NULL si non mesurée cette heure-là) |
| `Glucose` | double | Analyse de labo : glucose (NULL si non mesurée cette heure-là) |
| `Lactate` | double | Analyse de labo : lactate (NULL si non mesurée cette heure-là) |
| `Magnesium` | double | Analyse de labo : magnésium (NULL si non mesurée cette heure-là) |
| `Phosphate` | double | Analyse de labo : phosphate (NULL si non mesurée cette heure-là) |
| `Potassium` | double | Analyse de labo : potassium (NULL si non mesurée cette heure-là) |
| `Bilirubin_total` | double | Analyse de labo : bilirubine totale (NULL si non mesurée cette heure-là) |
| `TroponinI` | double | Analyse de labo : troponine I (NULL si non mesurée cette heure-là) |
| `Hct` | double | Analyse de labo : hématocrite (NULL si non mesurée cette heure-là) |
| `Hgb` | double | Analyse de labo : hémoglobine (NULL si non mesurée cette heure-là) |
| `PTT` | double | Analyse de labo : temps de céphaline (PTT) (NULL si non mesurée cette heure-là) |
| `WBC` | double | Analyse de labo : globules blancs (NULL si non mesurée cette heure-là) |
| `Fibrinogen` | double | Analyse de labo : fibrinogène (NULL si non mesurée cette heure-là) |
| `Platelets` | double | Analyse de labo : plaquettes (NULL si non mesurée cette heure-là) |
| `a_labo` | boolean | Vrai si au moins une analyse de labo a été mesurée cette heure-là |
| `sepsis_label` | bigint | Cible : 1 à partir de 6 h avant le début clinique du sepsis, 0 sinon (historique d'entraînement seulement) |

`gold_features_train` : mêmes variables que `gold_features` sans `ts`, `service` et `lit` (absents de PhysioNet), avec `sepsis_label` et `hopital` : 107 colonnes.
Découpage conseillé : entraînement sur l'hôpital A, test sur l'hôpital B, puis l'inverse ; jamais de découpage par ligne.
