"""Configuration partagée des tests.

Les tests « rapides » lisent le code source et importent uniquement les modules
sans dépendance (ingestion/schema.py). Ils tournent donc sans Spark, sans Docker
et sans PostgreSQL. Les tests d'intégration importent PySpark et sont ignorés
automatiquement s'il n'est pas installé (voir tests/README.md).

Les chemins des jobs sont ajoutés au sys.path pour pouvoir importer
``ml_commun``, ``inference_streaming``, etc. comme sous spark-submit.
"""
import os
import sys
from pathlib import Path

RACINE = Path(__file__).resolve().parents[1]
CHEMINS_JOBS = (RACINE / "batch", RACINE / "ingestion", RACINE / "streaming")


def pytest_configure(config):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    for chemin in CHEMINS_JOBS:
        sys.path.insert(0, str(chemin))
    config.addinivalue_line(
        "markers", "integration: test PySpark local (nécessite pyspark==4.1.3)"
    )


def source(chemin_relatif):
    """Texte source d'un fichier du dépôt (pour les tests de contrat statiques)."""
    return (RACINE / chemin_relatif).read_text(encoding="utf-8")
