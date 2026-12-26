"""Orchestration Airflow : DAG présent, jobs existants, service déclaré (sans installer Airflow)."""
import ast

from conftest import RACINE, source

DAG = "orchestration/dags/pipeline_batch_readmission.py"


def test_dag_lance_des_jobs_existants_dans_l_ordre():
    texte = source(DAG)
    ast.parse(texte)
    jobs = ["qualite.py", "preparation.py", "indicateurs.py", "export_postgres.py",
            "ml_decoupage.py", "ml_modele_final.py"]
    for job in jobs:
        assert f'"{job}"' in texte, job
        assert (RACINE / "batch" / job).is_file(), job
    assert "hdfs >> qualite >> preparation >> [indicateurs, decoupage]" in texte
    assert "decoupage >> modele >> latest" in texte


def test_service_airflow_dans_le_profil_orchestration():
    compose = source("docker-compose.yml")
    assert "container_name: airflow" in compose
    assert 'profiles: ["orchestration"]' in compose
    assert "./orchestration/dags:/opt/airflow/dags" in compose
