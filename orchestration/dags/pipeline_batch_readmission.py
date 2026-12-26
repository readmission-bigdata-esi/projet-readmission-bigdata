"""Orchestration Airflow de la chaîne batch : préparation (L2) puis ré-entraînement du modèle (L3-L4).

Le DAG enchaîne les mêmes jobs que scripts\\demo_livrable2.ps1 et scripts\\demo_livrable3.ps1, dans le même
ordre, sur le cluster Spark du projet. Chaque tâche exécute `spark-submit` dans le conteneur spark-master
(comme `docker exec spark-master ...`) grâce au socket Docker monté dans le conteneur Airflow.

Planification mensuelle : chaque exécution produit une nouvelle version du modèle (v3, v4, ...) et met à jour
/models/readmission/LATEST ; le job d'inférence en streaming la charge au micro-lot suivant, sans redémarrage.
Le réglage par validation croisée (ml_tuning_rf.py, 30 à 60 min) n'est pas relancé : ml_modele_final.py
réutilise les paramètres déjà enregistrés dans HDFS.
"""
import logging
import re
from datetime import datetime, timedelta

import docker
import requests
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.python import PythonOperator

log = logging.getLogger(__name__)

SPARK_MASTER = "spark-master"
NAMENODE = "namenode"
SPARK_UI_JSON = "http://spark-master:8080/json/"
EXECUTOR_PAR_DEFAUT = 1024   # Mo, comme spark-defaults.conf (spark.executor.memory 1g)
EXECUTOR_REDUIT = 512        # Mo, quand l'archivage et l'inférence occupent déjà la mémoire des workers

# Lignes de journal Spark sans intérêt dans les logs Airflow
BRUIT = re.compile(r" INFO | WARN |^\s*$|Ivy|^:: |incubator|jars for the packages|added as a dependency|log4j"
                   r"|\[Stage \d+")


def _client():
    return docker.DockerClient(base_url="unix://var/run/docker.sock")


def _executer(conteneur, commande):
    """Équivalent de `docker exec <conteneur> <commande>` : journal dans Airflow, échec si code retour != 0."""
    client = _client()
    cible = client.containers.get(conteneur)
    exec_id = client.api.exec_create(cible.id, commande)["Id"]
    reste = ""
    for morceau in client.api.exec_start(exec_id, stream=True):
        texte = reste + morceau.decode("utf-8", errors="replace")
        *lignes, reste = texte.split("\n")
        for ligne in lignes:
            if not BRUIT.search(ligne):
                log.info(ligne)
    if reste and not BRUIT.search(reste):
        log.info(reste)
    code = client.api.exec_inspect(exec_id)["ExitCode"]
    if code != 0:
        raise AirflowException(f"{' '.join(commande)} : code retour {code}")


def memoire_executor():
    """1 Go par executor si les workers ont la place, sinon 512 Mo (archivage et inférence déjà lancés)."""
    try:
        etat = requests.get(SPARK_UI_JSON, timeout=10).json()
        libres = [w["memory"] - w["memoryused"] for w in etat["workers"] if w.get("state") == "ALIVE"]
    except (requests.RequestException, KeyError, ValueError) as erreur:
        log.warning("État du master Spark illisible (%s) : 512 Mo par executor", erreur)
        return f"{EXECUTOR_REDUIT}m"
    if not libres:
        raise AirflowException("Aucun worker Spark actif : démarrer le cluster (docker compose up -d)")
    memoire = EXECUTOR_PAR_DEFAUT if min(libres) >= EXECUTOR_PAR_DEFAUT else EXECUTOR_REDUIT
    log.info("Mémoire libre par worker : %s Mo -> executors de %s Mo", libres, memoire)
    return f"{memoire}m"


def attendre_hdfs():
    _executer(NAMENODE, ["/opt/hadoop/bin/hdfs", "dfsadmin", "-safemode", "wait"])


def spark_submit(job):
    _executer(SPARK_MASTER, [
        "/opt/spark/bin/spark-submit",
        "--name", f"airflow-{job.removesuffix('.py')}",
        "--conf", f"spark.executor.memory={memoire_executor()}",
        f"/opt/app/batch/{job}",
    ])


def afficher_modele_actif():
    _executer(NAMENODE, ["/opt/hadoop/bin/hdfs", "dfs", "-cat", "/models/readmission/LATEST"])


with DAG(
    dag_id="pipeline_batch_readmission",
    description="Préparation des données (L2) puis ré-entraînement du Random Forest (L3-L4)",
    start_date=datetime(2026, 12, 1),
    schedule="@monthly",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["readmission", "spark", "batch"],
    doc_md=__doc__,
) as dag:
    hdfs = PythonOperator(task_id="attendre_hdfs", python_callable=attendre_hdfs)

    # Livrable 2 : qualité, préparation, indicateurs Spark SQL, export PostgreSQL
    qualite = PythonOperator(task_id="qualite", python_callable=spark_submit, op_args=["qualite.py"])
    preparation = PythonOperator(task_id="preparation", python_callable=spark_submit, op_args=["preparation.py"])
    indicateurs = PythonOperator(task_id="indicateurs", python_callable=spark_submit, op_args=["indicateurs.py"])
    export = PythonOperator(task_id="export_postgres", python_callable=spark_submit,
                            op_args=["export_postgres.py"])

    # Livrables 3-4 : découpage par patient, modèle final versionné (vN + LATEST)
    decoupage = PythonOperator(task_id="ml_decoupage", python_callable=spark_submit, op_args=["ml_decoupage.py"])
    modele = PythonOperator(task_id="ml_modele_final", python_callable=spark_submit,
                            op_args=["ml_modele_final.py"])
    latest = PythonOperator(task_id="modele_actif", python_callable=afficher_modele_actif)

    hdfs >> qualite >> preparation >> [indicateurs, decoupage]
    indicateurs >> export
    decoupage >> modele >> latest
