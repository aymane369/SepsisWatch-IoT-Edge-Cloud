# Gold : proposition de variables pour le modèle (P3 -> P4)

Table : `workspace.sepsiswatch.gold_features`
Grain : **une ligne par (patient_id, heure_sejour)**. Recalculée en entier depuis Silver à chaque exécution.
Notebook : `databricks/03_gold.py` (la fonction `build_features` est la seule source de vérité des variables).

P4 : dis-moi ce qu'il faut ajouter, retirer ou renommer. Tout ce qui est ci-dessous est déjà implémenté.

## 1. Règles qui protègent le modèle

1. **Aucune fuite du futur.** Chaque fenêtre se termine à l'heure courante (`heure_sejour` incluse), jamais après. Un test automatique le vérifie : recalculer avec les données coupées à l'heure *t* donne exactement les mêmes variables à *t* (cellule « test anti-fuite » du notebook).
2. **Même code pour l'entraînement et la prédiction.** `build_features` s'applique à l'historique (entraînement) et au flux en direct (prédiction). Pas de décalage entre les deux.
3. **Fenêtres en heures de séjour, pas en nombre de lignes.** Si une heure manque, la fenêtre « 6 h » reste de 6 h.
4. **Les valeurs manquantes restent NULL.** LightGBM les gère. On ajoute à la place des variables qui disent *depuis quand* une valeur a été mesurée (`*_age_h`) et *combien* de mesures existent (`*_n_obs_6h`) : la fréquence des mesures est elle-même un signal clinique.
5. **Variables exclues volontairement :**
   - sorties de l'Edge (`news2`, `risque_edge`, `priorite`) : elles n'existent pas dans l'historique d'entraînement, donc elles créeraient un décalage. Elles servent à la **comparaison** (modèle vs Edge), pas d'entrée ;
   - `hopital` : gardé comme colonne d'information pour le découpage A/B, jamais comme variable.

## 2. Cible

`sepsis_label` = colonne `SepsisLabel` de PhysioNet. Elle vaut déjà 1 à partir de 6 h avant le début clinique du sepsis, donc **prédire le label de la ligne courante = prédire un sepsis dans les 6 h**, sans autre décalage (à confirmer par P4).
La cible n'est jamais envoyée par le pont : elle n'existe que dans les données d'entraînement. En direct, la colonne est absente.

## 3. Colonnes

| Groupe | Colonnes | Nb | Pourquoi |
|---|---|---|---|
| Clés et infos | `patient_id`, `heure_sejour`, `ts`, `service`, `lit`, `hopital` | 6 | jointure avec les prédictions et Grafana |
| Statiques | `age`, `sexe`, `unit1`, `unit2`, `hosp_adm_time`, `icu_los_h` | 6 | terrain du patient ; `icu_los_h` = heures depuis l'arrivée en réanimation |
| Dernière valeur connue des constantes | `hr_last`, `o2sat_last`, `temp_last`, `sbp_last`, `map_last`, `dbp_last`, `resp_last` | 7 | état actuel (valeur de l'heure, sinon la plus récente) |
| Ancienneté de la mesure | `<constante>_age_h` pour les 7 constantes | 7 | 0 = mesurée cette heure ; grand = vieille valeur |
| Nombre de mesures sur 6 h | `<constante>_n_obs_6h` pour les 7 constantes | 7 | intensité de surveillance |
| Statistiques sur 6 h | `mean`, `min`, `max`, `std` de `hr`, `resp`, `sbp`, `map`, `temp`, `o2sat` | 24 | niveau et instabilité récents |
| Tendance sur 6 h | `<x>_slope_6h` pour `hr`, `resp`, `sbp`, `map`, `temp`, `o2sat` | 6 | pente (unité par heure) : la dégradation compte plus que la valeur |
| Dérivées cliniques | `shock_index` (FC/PAS), `pulse_pressure` (PAS-PAD), `map_lt65`, `sirs_count` (0 à 4), `qsofa_partial` (0 à 2), `o2sat_fio2_ratio` | 6 | scores connus du sepsis, calculés à partir des dernières valeurs |
| Dernière valeur des 26 analyses | `<analyse>_last` (lactate, créatinine, WBC, plaquettes, pH, PaCO2…) | 26 | les labos sont rares : on reporte la dernière valeur connue (passé seulement) |
| Ancienneté de 8 analyses clés | `lactate_age_h`, `creatinine_age_h`, `wbc_age_h`, `platelets_age_h`, `bilirubin_total_age_h`, `ph_age_h`, `paco2_age_h`, `bun_age_h` | 8 | une lactate de 20 h n'a pas la valeur d'une lactate d'il y a 1 h |
| Pires valeurs sur 24 h | `lactate_max_24h`, `creatinine_max_24h`, `bilirubin_total_max_24h`, `wbc_max_24h`, `platelets_min_24h` | 5 | esprit du score SOFA : on retient la pire valeur |
| Activité du labo | `n_labo_6h` | 1 | nombre d'heures avec des analyses sur 6 h |
| Cible (historique seulement) | `sepsis_label` | 1 | |

Au total **109 colonnes** dans le direct. L'historique d'entraînement n'a pas `ts`, `service` ni `lit` (absents de PhysioNet) et a en plus la cible `sepsis_label` : 107 colonnes. Toutes les statistiques ignorent les valeurs NULL.

## 4. Découpage pour l'évaluation (proposition)

- Découper **par patient**, jamais par ligne (sinon les heures d'un même patient se retrouvent dans les deux jeux et le score est faux).
- Entraînement : hôpital A. Test : hôpital B, plus l'inversion (B -> A), comme prévu dans le plan.
- Sepsis rare (~7 %) : pondérer la classe positive, évaluer en AUPRC, AUROC et score d'utilité PhysioNet.

## 5. Point à décider ensemble : l'historique d'entraînement

Le flux en direct ne contient que quelques patients à la fois. Pour **entraîner**, il faut le jeu complet de l'hôpital A dans Databricks, en lot : une table `silver_history` avec les mêmes colonnes que `silver_vitals` plus `sepsis_label`. Il suffit alors de lancer `build_features` dessus (`SOURCE` / `TARGET` en haut du notebook) pour obtenir `gold_features_train`. C'est ce qui garantit la même définition des variables à l'entraînement et en direct.

Questions pour toi, P4 :
1. Des variables à ajouter (ex. durée depuis la dernière lactate > 2, plus de fenêtres 12 h / 24 h) ou à retirer ?
2. Tu préfères une fenêtre 6 h seulement, ou aussi 12 h et 24 h pour les constantes ?
3. La cible : `SepsisLabel` tel quel, ou tu veux un autre horizon ?
4. Le nom des colonnes te convient (minuscules, `_last`, `_6h`, `_24h`) ?
