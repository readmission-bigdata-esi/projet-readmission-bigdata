"""Contrat PostgreSQL du livrable 4 (dépend de la partie B d'Ines)."""
import ast

import pytest

from conftest import RACINE, source

SQL_L4 = RACINE / "infra/postgres/init_livrable4.sql"
CAPTURES_L4 = list((RACINE / "docs/captures").glob("4a_*.png"))


def test_fichier_sql_present():
    """Le contrat PostgreSQL du livrable 4 est livré (adossé à COLONNES_SORTIE)."""
    assert SQL_L4.is_file()


def test_doc_et_script_attendent_le_contrat():
    """Le job et son script refusent de démarrer sans les tables : garder ce garde-fou."""
    assert "init_livrable4.sql" in source("docs/livrable4_inference.md")
    script = source("scripts/start_inference.ps1")
    assert "predictions_lot" in script
    assert "Table predictions_lot absente" in script


def test_colonnes_du_job_dans_le_sql_quand_il_existe():
    if not SQL_L4.is_file():
        pytest.skip("init_livrable4.sql absent (partie B)")
    arbre = ast.parse(source("streaming/inference_streaming.py"))
    colonnes = next(
        ast.literal_eval(n.value) for n in arbre.body
        if isinstance(n, ast.Assign) and any(
            isinstance(c, ast.Name) and c.id == "COLONNES_SORTIE" for c in n.targets
        )
    )
    sql = SQL_L4.read_text(encoding="utf-8").lower()
    assert "create table" in sql
    assert "predictions_lot" in sql and "predictions" in sql
    for colonne in colonnes:
        assert colonne.lower() in sql, f"colonne {colonne} absente du contrat SQL"
    # Idempotence : un micro-lot rejoué ne doit pas créer de doublon.
    assert "trigger" in sql and ("on conflict" in sql or "where not exists" in sql
                                 or "unique" in sql)


def test_captures_inference_sur_cluster():
    attendues = {
        "4a_spark_ui_inference.png",
        "4a_console_microlots.png",
        "4a_niveaux_postgres.png",
    }
    assert attendues <= {capture.name for capture in CAPTURES_L4}
