# Orchestration avec Apache Airflow

Airflow enchaîne automatiquement la chaîne batch du projet : préparation des données (livrable 2) puis ré-entraînement du modèle (livrables 3 et 4). Les jobs sont les mêmes que dans `scripts\demo_livrable2.ps1` et `scripts\demo_livrable3.ps1` ; Airflow les lance dans le bon ordre, garde l'historique des exécutions et relance une tâche qui échoue.

## Ce qui tourne

| Élément | Choix |
|---|---|
| Image | `apache/airflow:2.10.5-python3.11`, mode `standalone` (serveur web + ordonnanceur, base SQLite) |
| Service | `airflow` dans `docker-compose.yml`, profil `orchestration` : il ne démarre pas avec le reste du cluster |
| Interface | http://localhost:8089 (`admin` / `admin`, modifiable avec `AIRFLOW_ADMIN_PASSWORD`) |
| DAG | [`orchestration/dags/pipeline_batch_readmission.py`](../orchestration/dags/pipeline_batch_readmission.py) |
| Planification | `@monthly`, sans rattrapage (`catchup=False`), une exécution à la fois |
| Exécution des jobs | `spark-submit` dans le conteneur `spark-master` via le socket Docker, comme `docker exec spark-master ...` |

## Le DAG `pipeline_batch_readmission`

```
attendre_hdfs → qualite → preparation ─┬→ indicateurs → export_postgres
                                       └→ ml_decoupage → ml_modele_final → modele_actif
```

| Tâche | Job | Rôle |
|---|---|---|
| `attendre_hdfs` | `hdfs dfsadmin -safemode wait` | attendre que HDFS accepte les écritures |
| `qualite` | `batch/qualite.py` | rapport de qualité des données brutes |
| `preparation` | `batch/preparation.py` | nettoyage et label 0/1 → `/data/clean` |
| `indicateurs` | `batch/indicateurs.py` | indicateurs Spark SQL → `/data/indicators` |
| `export_postgres` | `batch/export_postgres.py` | indicateurs → PostgreSQL (tableau de bord L2) |
| `ml_decoupage` | `batch/ml_decoupage.py` | découpage par patient 70 / 10 / 20 |
| `ml_modele_final` | `batch/ml_modele_final.py` | entraînement, seuils, niveaux, nouvelle version `vN` + `LATEST` |
| `modele_actif` | `hdfs dfs -cat /models/readmission/LATEST` | afficher la version active |

Chaque exécution mensuelle produit une nouvelle version du modèle (`v3`, `v4`, …) sans écraser les précédentes. Le job d'inférence relit `LATEST` à chaque micro-lot : il passe à la nouvelle version sans redémarrage. Le réglage par validation croisée (`ml_tuning_rf.py`, 30 à 60 minutes) n'est pas relancé : `ml_modele_final.py` réutilise les paramètres enregistrés dans HDFS.

**Ressources.** Avec l'archivage et l'inférence en cours, chaque worker n'a plus que 512 Mo de libre. Avant chaque `spark-submit`, le DAG lit l'état du master Spark et demande des executors de 1 Go si la place existe, sinon de 512 Mo.

## Lancement

Cluster démarré (HDFS, Spark, PostgreSQL), depuis la racine du projet :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1             # démarrer Airflow
powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1 -Executer   # démarrer et lancer le DAG
powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1 -Arreter    # arrêter Airflow
```

Airflow demande environ 1,5 Go de mémoire en plus du cluster. Si les tâches échouent avec `Permission denied` sur `/var/run/docker.sock`, ajouter `AIRFLOW_UID=0` dans `.env` puis relancer.
