-- =====================================================================
-- Livrable 4 — contrat PostgreSQL de l'inférence temps réel
-- =====================================================================
-- Tables de réception des prédictions écrites par streaming/inference_streaming.py
-- (COLONNES_SORTIE) et recopie dans `predictions` sans doublon.
--
-- Application (une seule fois) :
--   docker exec -i postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB' \
--     < infra/postgres/init_livrable4.sql
--
-- `predictions_lot` est une table de transit : le trigger BEFORE renvoie NULL,
-- donc aucune ligne n'y reste stockée. `predictions` est la table finale,
-- clée sur encounter_id : un micro-lot rejoué après reprise sur checkpoint
-- ne crée pas de doublon.
-- =====================================================================

BEGIN;

-- ---------------------------------------------------------------- table de transit
CREATE TABLE IF NOT EXISTS predictions_lot (
    encounter_id         bigint       NOT NULL,
    patient_nbr          bigint       NOT NULL,
    p1                   double precision NOT NULL,
    prediction           smallint     NOT NULL CHECK (prediction IN (0, 1)),
    niveau_risque        text         NOT NULL CHECK (niveau_risque IN ('faible', 'moyen', 'eleve')),
    action_recommandee   text,
    version_modele       text         NOT NULL,
    age                  text,
    time_in_hospital     integer,
    number_inpatient     integer,
    readmitted_reel      text,
    horodatage_kafka     timestamp,
    horodatage_prediction timestamp   NOT NULL DEFAULT now()
);

COMMENT ON TABLE predictions_lot IS
    'Livrable 4 — transit JDBC des micro-lots (vidée par le trigger BEFORE).';

-- ---------------------------------------------------------------- table finale
-- LIKE ... INCLUDING ALL reprend les colonnes, types, défauts et contraintes.
CREATE TABLE IF NOT EXISTS predictions (
    LIKE predictions_lot INCLUDING ALL
);

-- Clé de déduplication : un séjour = une ligne, même si le lot est rejoué.
CREATE UNIQUE INDEX IF NOT EXISTS predictions_encounter_id_key
    ON predictions (encounter_id);

COMMENT ON TABLE predictions IS
    'Livrable 4 — prédictions finales, une ligne par encounter_id.';

-- ---------------------------------------------------------------- trigger de recopie
-- BEFORE INSERT + RETURN NULL : la ligne n'est jamais insérée dans predictions_lot,
-- elle est directement déversée dans predictions. ON CONFLICT rend l'écriture idempotente.
CREATE OR REPLACE FUNCTION copier_prediction() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO predictions (
        encounter_id, patient_nbr, p1, prediction, niveau_risque, action_recommandee,
        version_modele, age, time_in_hospital, number_inpatient, readmitted_reel,
        horodatage_kafka, horodatage_prediction
    ) VALUES (
        NEW.encounter_id, NEW.patient_nbr, NEW.p1, NEW.prediction, NEW.niveau_risque,
        NEW.action_recommandee, NEW.version_modele, NEW.age, NEW.time_in_hospital,
        NEW.number_inpatient, NEW.readmitted_reel, NEW.horodatage_kafka,
        NEW.horodatage_prediction
    )
    ON CONFLICT (encounter_id) DO NOTHING;
    RETURN NULL;  -- aucune ligne conservée dans la table de transit
END;
$$;

DROP TRIGGER IF EXISTS predictions_lot_deverser ON predictions_lot;
CREATE TRIGGER predictions_lot_deverser
    BEFORE INSERT ON predictions_lot
    FOR EACH ROW EXECUTE FUNCTION copier_prediction();

-- ---------------------------------------------------------------- contrôles rapides
-- SELECT count(*) AS lignes, count(DISTINCT encounter_id) AS sejours FROM predictions;
-- SELECT count(*) FROM predictions_lot;  -- doit rester à 0
-- SELECT count(*), niveau_risque FROM predictions GROUP BY niveau_risque;

COMMIT;
