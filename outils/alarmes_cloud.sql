-- Alarmes Cloud pour Grafana : une couleur à partir de NEWS2 et de LightGBM, avec la même mémoire
-- d'alarme que les passerelles (priorite et decider_alerte dans passerelle/passerelle.py, réglages par défaut).
--   rouge  = NEWS2 élevé (>= 7) et alerte du modèle
--   orange = NEWS2 élevé seul
--   jaune  = alerte du modèle seule
-- Alarme « nouvelle » à l'apparition ou à l'aggravation, « rappel » toutes les 6 h tant que ça reste anormal,
-- « fin » après 3 heures calmes (un NEWS2 moyen n'est pas une heure calme).
-- La couleur reste au niveau le plus haut atteint jusqu'à la fin de l'alarme.

-- État d'un patient : {niveau en cours 0..3, heure de la dernière alarme, heures calmes, dernière heure vue, évènement}
-- Évènement : 0 aucun, 1 nouvelle, 2 rappel, 3 fin
CREATE OR REPLACE FUNCTION suivre_alarme(etat integer[], prio integer, heure integer, news2_moyen boolean)
RETURNS integer[] LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    niveau integer := etat[1];
    depuis integer := etat[2];
    calmes integer := etat[3];
BEGIN
    IF heure - etat[4] > 1 THEN          -- des heures manquent : la série d'heures calmes repart de zéro
        calmes := 0;
    END IF;
    IF prio > niveau THEN
        RETURN ARRAY[prio, heure, 0, heure, 1];
    END IF;
    IF niveau = 0 THEN
        RETURN ARRAY[0, depuis, calmes, heure, 0];
    END IF;
    IF prio = 0 AND NOT news2_moyen THEN
        calmes := calmes + 1;
        IF calmes >= 3 THEN
            RETURN ARRAY[0, depuis, 0, heure, 3];
        END IF;
        RETURN ARRAY[niveau, depuis, calmes, heure, 0];
    END IF;
    IF heure - depuis >= 6 THEN
        RETURN ARRAY[niveau, heure, 0, heure, 2];
    END IF;
    RETURN ARRAY[niveau, depuis, 0, heure, 0];
END $$;

CREATE OR REPLACE AGGREGATE suivi_alarme(integer, integer, boolean) (
    SFUNC = suivre_alarme, STYPE = integer[], INITCOND = '{0,0,0,NULL,0}'
);

-- Une ligne par heure de séjour scorée par le modèle
CREATE OR REPLACE VIEW alarmes_cloud AS
WITH heures AS (
    SELECT DISTINCT ON (patient_id, heure_sejour)
           time, patient_id, service, lit, heure_sejour, risque, alerte, shap_top3
    FROM predictions
    ORDER BY patient_id, heure_sejour, recu_a DESC, time DESC
), avec_news2 AS (
    SELECT h.*, m.news2, m.niveau AS niveau_news2,
           CASE WHEN m.niveau = 'eleve' THEN CASE WHEN h.alerte THEN 3 ELSE 2 END
                ELSE CASE WHEN h.alerte THEN 1 ELSE 0 END END AS prio
    FROM heures h
    LEFT JOIN LATERAL (
        SELECT news2, niveau FROM mesures
        WHERE mesures.patient_id = h.patient_id AND mesures.heure_sejour = h.heure_sejour
        ORDER BY mesures.time DESC LIMIT 1
    ) m ON true
), suivi AS (
    SELECT a.*,
           suivi_alarme(a.prio, a.heure_sejour, a.niveau_news2 IS NOT DISTINCT FROM 'moyen')
               OVER (PARTITION BY a.patient_id ORDER BY a.heure_sejour) AS etat
    FROM avec_news2 a
)
SELECT time, patient_id, service, lit, heure_sejour, news2, niveau_news2, risque, alerte, shap_top3,
       (ARRAY['aucune', 'jaune', 'orange', 'rouge'])[etat[1] + 1] AS couleur,
       (ARRAY[NULL, 'nouvelle', 'rappel', 'fin'])[etat[5] + 1] AS evenement
FROM suivi;
