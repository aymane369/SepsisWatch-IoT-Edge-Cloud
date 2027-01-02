-- Base de supervision pour Grafana : les mesures (chemin rapide) et les prédictions (retour du Cloud).
CREATE EXTENSION IF NOT EXISTS timescaledb;

-- Une ligne par mesure reçue d'une passerelle (via Kafka et le pont)
CREATE TABLE IF NOT EXISTS mesures (
    time          TIMESTAMPTZ NOT NULL,              -- moment où le simulateur a publié la mesure
    patient_id    TEXT        NOT NULL,              -- identifiant déguisé (x + 16 caractères)
    service       SMALLINT,
    lit           SMALLINT,
    heure_sejour  INTEGER     NOT NULL,
    hr            REAL,
    o2sat         REAL,
    temp          REAL,
    sbp           REAL,
    map           REAL,
    dbp           REAL,
    resp          REAL,
    news2         SMALLINT,
    niveau        TEXT,
    risque_edge   REAL,
    priorite      TEXT,
    ecrit_a       TIMESTAMPTZ NOT NULL DEFAULT now(), -- moment de l'écriture (pour mesurer la latence)
    UNIQUE (patient_id, heure_sejour, time)           -- un même message reçu deux fois n'est gardé qu'une fois
);
SELECT create_hypertable('mesures', by_range('time'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS mesures_lit_time ON mesures (lit, time DESC);

-- Une ligne par prédiction du modèle (rapportée de Databricks par le pont)
CREATE TABLE IF NOT EXISTS predictions (
    time            TIMESTAMPTZ NOT NULL,            -- moment du calcul par le modèle
    patient_id      TEXT        NOT NULL,
    service         SMALLINT,
    lit             SMALLINT,
    heure_sejour    INTEGER     NOT NULL,
    risque          REAL,                            -- risque de sepsis dans 6 h, de 0 à 1
    alerte          BOOLEAN,
    modele_version  TEXT,
    shap_top3       TEXT,                            -- top 3 des variables SHAP (explications locales P4)
    recu_a          TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (patient_id, heure_sejour, modele_version, time)
);
SELECT create_hypertable('predictions', by_range('time'), if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS predictions_lit_time ON predictions (lit, time DESC);
ALTER TABLE predictions ADD COLUMN IF NOT EXISTS shap_top3 TEXT;