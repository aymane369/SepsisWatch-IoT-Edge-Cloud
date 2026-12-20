-- Dossier patient : une ligne par patient, avec ce qui ne change pas pendant le séjour.
-- patient_id est écrit exactement comme le nom du fichier PhysioNet (p000001, p100001).
CREATE TABLE IF NOT EXISTS patients (
    patient_id     TEXT PRIMARY KEY,
    hopital        CHAR(1) NOT NULL,   -- A ou B
    age            REAL,
    sexe           SMALLINT,           -- 0 = femme, 1 = homme
    unit1          SMALLINT,           -- 1 = réanimation médicale (vide si inconnu)
    unit2          SMALLINT,           -- 1 = réanimation chirurgicale (vide si inconnu)
    hosp_adm_time  REAL                -- heures entre l'arrivée à l'hôpital et en réanimation
);