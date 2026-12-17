"""Contrat du schéma d'événement : producteur Python == parsing Spark."""
import ast

from conftest import RACINE, source
from schema import EVENT_TYPE, INT_COLUMNS, MISSING_MARKERS, NON_FEATURE_COLUMNS, to_event


def _litteral(chemin, nom):
    """Extrait une affectation littérale d'un module (sans l'importer : il importe pyspark)."""
    arbre = ast.parse(source(chemin))
    for noeud in arbre.body:
        if isinstance(noeud, ast.Assign) and any(
            isinstance(cible, ast.Name) and cible.id == nom for cible in noeud.targets
        ):
            return ast.literal_eval(noeud.value)
    raise AssertionError(f"{nom} introuvable dans {chemin}")


def test_marqueurs_manquants_deviennent_null():
    """'.' ?' du CSV UCI ne doit jamais arriver dans Kafka comme chaîne."""
    for marqueur in sorted(MISSING_MARKERS):
        evenement = to_event(
            {"encounter_id": "2278392", "race": marqueur, "A1Cresult": " " + marqueur + " "},
            seq=1, event_time="2026-11-06T12:00:00Z", source="test",
        )
        assert evenement["race"] is None
        assert evenement["A1Cresult"] is None


def test_typage_et_cle_de_partition():
    evenement = to_event(
        {"encounter_id": "2278392", "patient_nbr": "7148227", "time_in_hospital": " 3 ",
         "race": "  Caucasian  "},
        seq=42, event_time="2026-11-06T12:00:00Z", source="test",
    )
    assert evenement["event_id"] == "2278392"
    assert evenement["event_type"] == EVENT_TYPE
    assert evenement["seq"] == 42
    assert evenement["source"] == "test"
    assert evenement["encounter_id"] == 2278392 and isinstance(evenement["encounter_id"], int)
    assert evenement["patient_nbr"] == 7148227 and isinstance(evenement["patient_nbr"], int)
    assert evenement["time_in_hospital"] == 3
    assert evenement["race"] == "Caucasian"


def test_colonnes_jamais_utilisees_comme_variables():
    assert NON_FEATURE_COLUMNS == ["encounter_id", "patient_nbr", "readmitted"]


def test_parite_producteur_et_streaming():
    """Le job d'inférence doit lire exactement les colonnes entières du producteur."""
    colonnes_streaming = _litteral("streaming/evenements.py", "INT_COLUMNS")
    assert colonnes_streaming == INT_COLUMNS
    textes = _litteral("streaming/evenements.py", "STRING_COLUMNS")
    assert "readmitted" in textes          # étiquette transportée pour l'évaluation en ligne
    assert "encounter_id" not in textes
    assert "patient_nbr" not in textes
    # EVENT_SCHEMA : 5 champs techniques explicites + 2 compréhensions (entiers / textes)
    arbre = ast.parse(source("streaming/evenements.py"))
    schema = next(n for n in arbre.body if isinstance(n, ast.Assign)
                  and any(isinstance(c, ast.Name) and c.id == "EVENT_SCHEMA" for c in n.targets))
    champs = [n for n in ast.walk(schema.value) if isinstance(n, ast.Call)
              and isinstance(n.func, ast.Name) and n.func.id == "StructField"]
    assert len(champs) == 5 + 2
    extrait = ast.get_source_segment(source("streaming/evenements.py"), schema.value)
    assert "for c in INT_COLUMNS" in extrait and "for c in STRING_COLUMNS" in extrait
    assert (RACINE / "ingestion/schema.py").is_file()
