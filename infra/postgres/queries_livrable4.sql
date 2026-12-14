-- Nombre total de prédictions.
SELECT COUNT(*) AS nombre_predictions
FROM predictions;

-- Vérifie qu'il n'y a aucun doublon.
SELECT
    COUNT(*) AS total_lignes,
    COUNT(DISTINCT encounter_id) AS sejours_distincts,
    COUNT(*) - COUNT(DISTINCT encounter_id) AS doublons
FROM predictions;

-- Répartition des risques.
SELECT *
FROM v_niveaux;

-- Liste des patients à contacter en priorité.
SELECT *
FROM v_patients_a_suivre;

-- Débit des prédictions minute par minute.
SELECT *
FROM v_debit_minute;

-- Latence du traitement.
SELECT *
FROM v_latence;

-- Qualité du modèle en direct.
SELECT *
FROM v_performance_direct;

-- Vérifie que predictions_lot est vide :
-- c'est normal, le trigger transfère immédiatement les lignes.
SELECT COUNT(*) AS lignes_dans_lot
FROM predictions_lot;