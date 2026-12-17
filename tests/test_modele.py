"""Contrat du modèle versionné et de l'inférence (seuil, niveaux, actions)."""
import ast

from conftest import source


def _litteral(chemin, nom):
    arbre = ast.parse(source(chemin))
    for noeud in ast.walk(arbre):
        if isinstance(noeud, ast.Assign) and any(
            isinstance(c, ast.Name) and c.id == nom for c in noeud.targets
        ):
            return ast.literal_eval(noeud.value)
    raise AssertionError(f"{nom} introuvable dans {chemin}")


def _cles_metadata():
    arbre = ast.parse(source("batch/ml_modele_final.py"))
    for noeud in ast.walk(arbre):
        if isinstance(noeud, ast.Assign) and any(
            isinstance(c, ast.Name) and c.id == "metadata" for c in noeud.targets
        ):
            return {ast.literal_eval(cle) for cle in noeud.value.keys}
    raise AssertionError("metadata introuvable")


def test_metadata_contient_seuil_niveaux_et_actions():
    cles = _cles_metadata()
    assert {"version", "seuil", "metriques_test", "niveaux", "actions",
            "jeux", "variables_brutes"} <= cles
    actions = _litteral("batch/ml_modele_final.py", "ACTIONS")
    assert set(actions) == {"faible", "moyen", "eleve"}
    assert "standard" in actions["faible"].lower()
    assert "30 jours" in actions["moyen"]
    assert "7 jours" in actions["eleve"]
    assert _litteral("batch/ml_modele_final.py", "QUANTILE_ELEVE") == 0.90
    assert "seuil_eleve = max(quantile, seuil)" in source("batch/ml_modele_final.py")


def test_colonnes_du_contrat_d_inference():
    colonnes = _litteral("streaming/inference_streaming.py", "COLONNES_SORTIE")
    assert colonnes == [
        "encounter_id", "patient_nbr", "p1", "prediction", "niveau_risque",
        "action_recommandee", "version_modele", "age", "time_in_hospital",
        "number_inpatient", "readmitted_reel", "horodatage_kafka",
    ]
    assert "readmitted" not in colonnes          # seule la vérité terrain renommée sort
    assert "horodatage_prediction" not in colonnes  # DEFAULT now() côté PostgreSQL


def test_prediction_derivee_de_p1_et_niveaux_ordonnes():
    texte = source("streaming/inference_streaming.py")
    assert 'withColumnRenamed("readmitted", "readmitted_reel")' in texte
    assert 'F.col("p1") >= F.lit(seuil_moyen)' in texte
    assert ">= F.lit(seuil_eleve)" in texte and ">= F.lit(seuil_moyen)" in texte
    assert "seuil_eleve = max(seuil_eleve, seuil_moyen)" in texte
    actions = _litteral("streaming/inference_streaming.py", "ACTIONS_DEFAUT")
    assert actions == _litteral("batch/ml_modele_final.py", "ACTIONS")


def test_reprise_et_rechargement_du_modele():
    texte = source("streaming/inference_streaming.py")
    assert 'option("checkpointLocation", CHECKPOINT)' in texte
    assert "foreachBatch(traiter_lot)" in texte
    assert "version_latest(spark)" in texte
    assert "signal.signal(signal.SIGTERM" in texte
