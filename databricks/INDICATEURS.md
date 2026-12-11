# Indicateurs de l'analyse descriptive

Les requêtes sont dans le notebook `04_analyses.py` (une cellule SQL par indicateur, même identifiant). Pour chaque indicateur :
signification, formule, données utilisées, exemple chiffré, interprétation métier et limites (cahier des charges, §10.2 et §11).

## Jeu d'exemple

Les exemples chiffrés ci-dessous viennent de **l'exécution des requêtes du notebook** (Spark 4.0.1, mode ANSI comme sur Databricks serverless)
sur ce petit jeu de 8 lignes de `silver_vitals`, que l'on peut recalculer à la main. `NULL` = non mesuré.

| patient | heure | service | âge | hr | resp | sbp | temp | niveau | priorité | alerte modèle | latence (ms) | heures manq. | lactate |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| A | 1 | 1 | 35 | 80 | 16 | 120 | NULL | faible | aucune | non | 10 | 0 | NULL |
| A | 2 | 1 | 35 | NULL | 18 | 118 | 36,8 | faible | aucune | non | 14 | 0 | 1,5 |
| A | 3 | 1 | 35 | 95 | 22 | 110 | NULL | faible | aucune | non | 12 | 0 | NULL |
| B | 1 | 1 | 72 | 110 | 24 | 95 | 38,5 | élevé | urgente | oui | 20 | 0 | 3,1 |
| B | 2 | 1 | 72 | 118 | 26 | 90 | NULL | élevé | critique | oui | 25 | 0 | NULL |
| C | 1 | 2 | 61 | 70 | 14 | 130 | NULL | faible | aucune | non | 8 | 0 | NULL |
| C | 3 | 2 | 61 | 75 | NULL | 128 | NULL | indéterminé | aucune | non | 9 | 1 | 2,4 |
| D | 1 | 2 | 84 | 100 | 20 | 105 | 37,9 | moyen | vigilance | oui | 30 | 0 | NULL |

Les autres colonnes utilisées (`o2sat`, `map`, `dbp`) sont toujours présentes dans ce jeu. Le patient C n'a pas de ligne à l'heure 2 : son heure 3 a donc `heures_manquantes = 1`.
Les alertes du modèle (`risque_alerte`) et le `risque_edge` (0,05, 0,06, 0,10, 0,45, 0,60, 0,02, 0,03, 0,30 dans l'ordre des lignes) viennent de la passerelle Edge.

---

## A. Qualité des données

### A1 · Taux de valeurs manquantes par constante
- **Signification** : part des lignes où une constante vitale n'a pas été mesurée.
- **Formule** : `manquant_pct(c) = 100 × (lignes où c est NULL) ÷ (lignes au total)`.
- **Données** : `silver_vitals` : `hr`, `o2sat`, `temp`, `sbp`, `map`, `dbp`, `resp`.
- **Exemple** : `temp` est NULL sur 5 lignes sur 8 : 100 × 5 ÷ 8 = **62,5 %** ; `hr` et `resp` : 1 ÷ 8 = **12,5 %** ; les 4 autres : 0 %.
  Sur nos données réelles (essai du 6 décembre 2026, 3 760 mesures) : temp 66,2 %, dbp 47,2 %, sbp 17,4 %, o2sat 11,8 %, map 10,3 %, resp 10,2 %, hr 7,7 %.
- **Interprétation** : une constante très souvent absente (la température) ne peut pas être utilisée telle quelle par le modèle ; c'est pourquoi Gold garde la dernière valeur connue et son ancienneté.
- **Limites** : un manquant n'est pas une erreur (la mesure n'est pas faite chaque heure) ; le taux dépend de l'heure du séjour observée.

### A2 · Couverture du labo
- **Signification** : part des heures-patients pour lesquelles au moins une analyse de labo existe, et part avec un lactate.
- **Formule** : `avec_labo_pct = 100 × (lignes avec a_labo vrai) ÷ (lignes au total)` ; idem avec `Lactate IS NOT NULL`.
- **Données** : `silver_vitals` : `a_labo`, `Lactate`.
- **Exemple** : `a_labo` est vrai aux lignes A2, B1 et C3 : 100 × 3 ÷ 8 = **37,5 %** ; le lactate est mesuré aux mêmes lignes : **37,5 %**.
- **Interprétation** : les analyses sont rares ; un modèle ne peut pas compter sur une valeur de labo à chaque heure.
- **Limites** : dans nos données une analyse n'apparaît qu'à l'heure où elle est mesurée (jamais reportée) : c'est voulu, pour éviter toute fuite du futur.

### A3 · Qualité du dernier cycle
- **Signification** : les indicateurs de qualité écrits par Silver à chaque exécution (lignes reçues, rejetées, doublons, valeurs hors plage…).
- **Formule** : `vitals_invalid_rate = lignes rejetées ÷ lignes reçues` ; les autres sont des comptages. On lit la dernière exécution de `silver_quality`.
- **Données** : `silver_quality` (`run_time`, `metric`, `value`).
- **Exemple** (essai réel du 6 décembre 2026) : 3 760 lignes reçues, 0 rejet, 0 doublon, taux d'invalidité **0**, 1 200 mesures avec labo, 0 mesure sans fiche patient, valeurs hors plage : `resp` 2 et `sbp` 1.
- **Interprétation** : un taux d'invalidité qui monte, ou des mesures sans fiche patient, signalent un problème en amont (format, clé de pseudonymisation).
- **Limites** : les plages de valeurs admissibles sont des choix cliniques larges ; une valeur absurde mais dans la plage n'est pas détectée.

## B. Activité par service

### B1 · Charge de surveillance par service
- **Signification** : nombre de patients et de mesures par service, et mesures par patient.
- **Formule** : `mesures_par_patient = mesures ÷ patients distincts`.
- **Données** : `silver_vitals` : `service`, `patient_id`.
- **Exemple** : service 1 : 5 mesures, 2 patients (A, B) : 5 ÷ 2 = **2,5** ; service 2 : 3 mesures, 2 patients (C, D) : **1,5**.
- **Interprétation** : repère les services les plus chargés, ou ceux où la surveillance est la moins continue.
- **Limites** : dépend de la durée observée et du nombre de lits suivis.

### B2 · Répartition du niveau NEWS2 par service
- **Signification** : part des heures-patients à chaque niveau de gravité NEWS2 (faible, moyen, élevé, indéterminé quand moins de 3 paramètres sont utilisables).
- **Formule** : `niveau_pct = 100 × (lignes du niveau) ÷ (lignes du service)`.
- **Données** : `silver_vitals` : `service`, `niveau`.
- **Exemple** : service 1 : 3 lignes faibles et 2 élevées sur 5 : **60 %** faible, **40 %** élevé ; service 2 : 1 faible, 1 moyenne, 1 indéterminée sur 3 : **33,3 %** chacune.
- **Interprétation** : un service avec beaucoup d'heures « élevé » concentre les patients qui se dégradent.
- **Limites** : le NEWS2 est calculé sur des valeurs parfois reprises des heures précédentes (6 h au plus).

### B3 · Alertes du modèle Edge par service
- **Signification** : part des heures où le modèle léger de la passerelle déclenche une alerte, et risque moyen.
- **Formule** : `heures_en_alerte_pct = 100 × (lignes avec risque_alerte vrai) ÷ (lignes du service)` ; `risque_edge_moyen = moyenne de risque_edge`.
- **Données** : `silver_vitals` : `service`, `risque_alerte`, `risque_edge`.
- **Exemple** : service 1 : 2 alertes sur 5 : **40 %**, risque moyen (0,05 + 0,06 + 0,10 + 0,45 + 0,60) ÷ 5 = **0,252** ; service 2 : 1 sur 3 : **33,3 %**, risque moyen **0,117**.
- **Interprétation** : donne le volume d'alertes que les soignants devraient traiter par service (fatigue d'alerte).
- **Limites** : le modèle Edge est simple ; ce taux n'est pas une prévalence de sepsis.

### B4 · Patients ayant atteint une priorité urgente ou critique
- **Signification** : part des patients d'un service qui, au moins une fois, ont eu la priorité « urgente » ou « critique » (grille NEWS2 + modèle).
- **Formule** : `part_pct = 100 × (patients dont la priorité maximale ≥ urgente) ÷ (patients du service)`.
- **Données** : `silver_vitals` : `service`, `patient_id`, `priorite`.
- **Exemple** : service 1 : B atteint « critique », A reste « aucune » : 1 patient sur 2 = **50 %** ; service 2 : C « aucune », D « vigilance » : **0 %**.
- **Interprétation** : mesure combien de patients ont eu une situation grave, indépendamment de la durée.
- **Limites** : un patient suivi plus longtemps a plus de chances d'atteindre un niveau élevé.

## C. Clinique

### C1 · Constantes moyennes par tranche d'âge
- **Signification** : fréquence cardiaque, fréquence respiratoire et pression systolique moyennes par tranche d'âge.
- **Formule** : moyenne des valeurs mesurées (les NULL sont ignorés) par tranche : moins de 40, 40-59, 60-79, 80 ans et plus.
- **Données** : `silver_vitals` : `age`, `hr`, `resp`, `sbp`.
- **Exemple** : moins de 40 ans (patient A) : `hr` moyen (80 + 95) ÷ 2 = **87,5** (la valeur NULL est ignorée) ; 60-79 ans (patients B et C) : `hr` moyen (110 + 118 + 70 + 75) ÷ 4 = **93,3**.
- **Interprétation** : vérifie que les constantes sont cohérentes avec l'âge ; utile pour choisir les seuils d'alerte.
- **Limites** : moyenne par ligne, donc un patient suivi longtemps pèse plus.

### C2 · Part des patients en hyperlactatémie
- **Signification** : parmi les patients dont le lactate a été mesuré, part de ceux dont une valeur dépasse 2 (marqueur de gravité du sepsis).
- **Formule** : `part_pct = 100 × (patients avec un lactate > 2) ÷ (patients avec un lactate mesuré)`.
- **Données** : `silver_vitals` : `patient_id`, `Lactate`.
- **Exemple** : lactate mesuré chez A (1,5), B (3,1) et C (2,4) : 3 patients ; supérieur à 2 chez B et C : 100 × 2 ÷ 3 = **66,7 %**.
- **Interprétation** : approxime la part des patients en situation sévère parmi ceux qu'on a jugé utile de tester.
- **Limites** : biais de sélection (on mesure le lactate surtout chez les patients inquiétants : dans PhysioNet, environ la moitié des mesures dépassent 2) ; le seuil de 2 est conventionnel (2 mmol/L). L'unité du jeu PhysioNet est documentée autrement, mais les valeurs observées ont l'ordre de grandeur du mmol/L (médiane 2,0 ; 95e centile 9,1 sur 2 185 mesures de l'hôpital A) : le seuil reste donc pertinent, avec cette réserve.

### C3 · Délai avant le premier lactate
- **Signification** : heure du séjour à laquelle le lactate est mesuré pour la première fois.
- **Formule** : par patient, `MIN(heure_sejour)` où `Lactate IS NOT NULL` ; puis moyenne et médiane.
- **Données** : `silver_vitals` : `patient_id`, `heure_sejour`, `Lactate`.
- **Exemple** : premier lactate à l'heure 2 pour A, 1 pour B, 3 pour C : moyenne (2 + 1 + 3) ÷ 3 = **2,0** h, médiane **2** h.
- **Interprétation** : un délai long peut retarder la détection du sepsis ; indicateur de pratique de surveillance.
- **Limites** : les patients sans lactate ne sont pas comptés.

## D. Chaîne de traitement

### D1 · Latence réseau par passerelle
- **Signification** : délai entre l'émission d'une mesure par le simulateur et sa réception par la passerelle.
- **Formule** : médiane (p50), 95e centile (p95) et maximum de `latence_reseau_ms`, par passerelle.
- **Données** : `silver_vitals` : `passerelle`, `latence_reseau_ms`.
- **Exemple** : passerelle 1 : latences 10, 12, 14, 20, 25 ms : p50 **14**, p95 **25**, max **25** ; passerelle 2 : 8, 9, 30 ms : p50 **9**, p95 **30**.
- **Interprétation** : une passerelle dont le p95 monte est un point de congestion du réseau.
- **Limites** : mesure sur un réseau local simulé, pas sur un vrai réseau hospitalier.

### D2 · Heures perdues par service
- **Signification** : part des heures de séjour pour lesquelles aucun message n'est arrivé.
- **Formule** : `heures_perdues_pct = 100 × SUM(heures_manquantes) ÷ (mesures + SUM(heures_manquantes))`.
- **Données** : `silver_vitals` : `service`, `heures_manquantes`.
- **Exemple** : service 2 : 3 mesures et 1 heure manquante (patient C) : 100 × 1 ÷ (3 + 1) = **25 %** ; service 1 : **0 %**.
- **Interprétation** : mesure la fiabilité de la chaîne ; un taux élevé signale des pertes de messages ou des pannes.
- **Limites** : ne dit pas si l'heure perdue était calme ou anormale.
