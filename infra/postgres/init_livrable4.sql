-- Livrable 4 : stockage des prédictions temps réel

CREATE TABLE IF NOT EXISTS predictions (
    encounter_id          BIGINT PRIMARY KEY,
    patient_nbr           BIGINT NOT NULL,
    p1                    DOUBLE PRECISION NOT NULL,
    prediction            SMALLINT NOT NULL,
    niveau_risque         TEXT NOT NULL
        CHECK (niveau_risque IN ('faible', 'moyen', 'eleve')),
    action_recommandee    TEXT NOT NULL,
    version_modele        TEXT NOT NULL,
    age                   TEXT,
    time_in_hospital      INT,
    number_inpatient      INT,
    readmitted_reel       TEXT,
    horodatage_kafka      TIMESTAMP NOT NULL,
    horodatage_prediction TIMESTAMP NOT NULL DEFAULT now()
);

-- Spark écrit ici ; le trigger transfère ensuite vers predictions.
CREATE TABLE IF NOT EXISTS predictions_lot (
    encounter_id          BIGINT,
    patient_nbr           BIGINT NOT NULL,
    p1                    DOUBLE PRECISION NOT NULL,
    prediction            SMALLINT NOT NULL,
    niveau_risque         TEXT NOT NULL,
    action_recommandee    TEXT NOT NULL,
    version_modele        TEXT NOT NULL,
    age                   TEXT,
    time_in_hospital      INT,
    number_inpatient      INT,
    readmitted_reel       TEXT,
    horodatage_kafka      TIMESTAMP NOT NULL,
    horodatage_prediction TIMESTAMP NOT NULL DEFAULT now()
);

-- Fonction appelée à chaque insertion dans predictions_lot.
CREATE OR REPLACE FUNCTION transferer_prediction_lot()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO predictions (
        encounter_id,
        patient_nbr,
        p1,
        prediction,
        niveau_risque,
        action_recommandee,
        version_modele,
        age,
        time_in_hospital,
        number_inpatient,
        readmitted_reel,
        horodatage_kafka,
        horodatage_prediction
    )
    VALUES (
        NEW.encounter_id,
        NEW.patient_nbr,
        NEW.p1,
        NEW.prediction,
        NEW.niveau_risque,
        NEW.action_recommandee,
        NEW.version_modele,
        NEW.age,
        NEW.time_in_hospital,
        NEW.number_inpatient,
        NEW.readmitted_reel,
        NEW.horodatage_kafka,
        NEW.horodatage_prediction
    )
    ON CONFLICT (encounter_id) DO NOTHING;

    -- La ligne ne reste pas dans predictions_lot.
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trigger_predictions_lot ON predictions_lot;

CREATE TRIGGER trigger_predictions_lot
BEFORE INSERT ON predictions_lot
FOR EACH ROW
EXECUTE FUNCTION transferer_prediction_lot();

-- Pour le dashboard : nombre et pourcentage par niveau de risque.
CREATE OR REPLACE VIEW v_niveaux AS
SELECT
    niveau_risque,
    COUNT(*) AS nombre_predictions,
    ROUND(
        100.0 * COUNT(*) / NULLIF(SUM(COUNT(*)) OVER (), 0),
        2
    ) AS part_pourcent
FROM predictions
GROUP BY niveau_risque
ORDER BY CASE niveau_risque
    WHEN 'eleve' THEN 1
    WHEN 'moyen' THEN 2
    WHEN 'faible' THEN 3
END;

-- Patients à risque élevé des dernières 24 heures.
-- DROP d'abord : PostgreSQL refuse de renommer une colonne de vue avec CREATE OR REPLACE.
DROP VIEW IF EXISTS v_patients_a_suivre;
CREATE VIEW v_patients_a_suivre AS
SELECT
    encounter_id,
    patient_nbr,
    ROUND(p1::numeric, 3) AS probabilite_readmission,
    niveau_risque,
    action_recommandee,
    age,
    time_in_hospital,
    number_inpatient,
    horodatage_prediction
FROM predictions
WHERE niveau_risque = 'eleve'
  AND horodatage_prediction >= NOW() - INTERVAL '24 hours'
ORDER BY p1 DESC;

-- Débit de prédictions par minute.
CREATE OR REPLACE VIEW v_debit_minute AS
SELECT
    date_trunc('minute', horodatage_prediction) AS minute,
    COUNT(*) AS nb_predictions
FROM predictions
GROUP BY date_trunc('minute', horodatage_prediction)
ORDER BY minute;

-- Latence entre Kafka et l'obtention de la prédiction.
CREATE OR REPLACE VIEW v_latence AS
SELECT
    ROUND(
        AVG(EXTRACT(EPOCH FROM horodatage_prediction - horodatage_kafka))::numeric,
        3
    ) AS latence_moyenne_secondes,
    ROUND(
        MAX(EXTRACT(EPOCH FROM horodatage_prediction - horodatage_kafka))::numeric,
        3
    ) AS latence_max_secondes
FROM predictions;

-- Qualité du modèle calculée sur les événements dont on connaît déjà la vérité.
CREATE OR REPLACE VIEW v_performance_direct AS
WITH mesures AS (
    SELECT
        COUNT(*) FILTER (
            WHERE prediction = 1 AND readmitted_reel = '<30'
        ) AS vrais_positifs,

        COUNT(*) FILTER (
            WHERE prediction = 1 AND readmitted_reel <> '<30'
        ) AS faux_positifs,

        COUNT(*) FILTER (
            WHERE prediction = 0 AND readmitted_reel = '<30'
        ) AS faux_negatifs,

        COUNT(*) FILTER (
            WHERE prediction = 0 AND readmitted_reel <> '<30'
        ) AS vrais_negatifs,

        COUNT(*) AS total
    FROM predictions
    WHERE readmitted_reel IS NOT NULL
)
SELECT
    ROUND(
        vrais_positifs::numeric / NULLIF(vrais_positifs + faux_positifs, 0),
        3
    ) AS precision,

    ROUND(
        vrais_positifs::numeric / NULLIF(vrais_positifs + faux_negatifs, 0),
        3
    ) AS rappel,

    ROUND(
        2.0 * vrais_positifs /
        NULLIF(2.0 * vrais_positifs + faux_positifs + faux_negatifs, 0),
        3
    ) AS f1,

    -- Matrice de confusion complète
    vrais_positifs,
    faux_positifs,
    faux_negatifs,
    vrais_negatifs,

    -- Exactitude = bonnes réponses / total. Elle est trompeuse ici (11 % de réadmis) :
    -- un modèle qui répond toujours « non » obtient exactitude_toujours_non sans détecter personne.
    ROUND((vrais_positifs + vrais_negatifs)::numeric / NULLIF(total, 0), 3) AS exactitude,
    ROUND((faux_positifs + vrais_negatifs)::numeric / NULLIF(total, 0), 3) AS exactitude_toujours_non
FROM mesures;