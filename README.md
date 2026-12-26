# Prédiction des réadmissions hospitalières des patients diabétiques à l'aide d'une architecture Big Data

[![Tests](https://github.com/readmission-bigdata-esi/projet-readmission-bigdata/actions/workflows/tests.yml/badge.svg)](https://github.com/readmission-bigdata-esi/projet-readmission-bigdata/actions/workflows/tests.yml)
![Spark](https://img.shields.io/badge/Spark-4.1.3-E25A1C?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-4.2.2_KRaft-231F20?logo=apachekafka&logoColor=white)
![Hadoop](https://img.shields.io/badge/HDFS-3.4.2-66CCFF?logo=apachehadoop&logoColor=black)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-10.4-F46800?logo=grafana&logoColor=white)
![Airflow](https://img.shields.io/badge/Airflow-2.10.5-017CEE?logo=apacheairflow&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-cluster-2496ED?logo=docker&logoColor=white)

Projet **Big Data Plateformes / Big Data Analytics** — ESI Rabat, 3A ISITD, 2026-2027
Encadrante : **Pr. El Ghali Btihal** · Équipe : BENRBIB Aymen, AMIRACHE Zaid, ZIANE Marya, KARAM Ines

> **Livrables finaux** — [Rapport final (PDF)](docs/rapport_final.pdf) · [Architecture](#3-architecture-et-services-du-cluster) · [Lancement](#4-démarrage-rapide) · [Résultats en temps réel](#83-résultats-de-lexécution-sur-le-cluster)

![Tableau de bord Grafana : prédictions en temps réel](docs/captures/40_l4_dashboard_vue_generale.png)

*Tableau de bord Grafana alimenté en continu : chaque sortie d'hôpital reçoit une probabilité de réadmission, un niveau de risque et une action de suivi.*

---

## Sommaire

1. [Le projet en bref](#1-le-projet-en-bref)
2. [État des livrables](#2-état-des-livrables)
3. [Architecture et services du cluster](#3-architecture-et-services-du-cluster)
4. [Démarrage rapide](#4-démarrage-rapide)
5. [Livrable 1 — Cluster et couche d'ingestion](#5-livrable-1--cluster-et-couche-dingestion)
6. [Livrable 2 — Analyse batch](#6-livrable-2--analyse-batch)
7. [Livrable 3 — Pipeline ML](#7-livrable-3--pipeline-ml)
8. [Livrable 4 — Inférence en temps réel et analyse prescriptive](#8-livrable-4--inférence-en-temps-réel-et-analyse-prescriptive)
9. [Documentation](#9-documentation)
10. [Organisation du dépôt](#10-organisation-du-dépôt)
11. [Équipe et contributions](#11-équipe-et-contributions)
12. [Tests automatisés](#12-tests-automatisés)

---

## 1. Le projet en bref

| | |
|---|---|
| **Problème** | À la sortie d'hôpital d'un patient diabétique, prédire s'il sera **réhospitalisé dans les 30 jours**. |
| **Tâche ML** | Classification binaire — Random Forest (Spark MLlib), comparée à deux autres techniques. |
| **Données** | *Diabetes 130-US Hospitals for Years 1999–2008* (UCI, **101 766 séjours**, licence CC BY 4.0). Détails : [docs/donnees.md](docs/donnees.md). |
| **Pipeline** | Kafka (ingestion) → Spark Structured Streaming → HDFS (stockage, voie froide) → Spark SQL / MLlib (analyse et modèle) ; en parallèle, Spark Structured Streaming note chaque événement Kafka avec le modèle (voie chaude) → PostgreSQL → Grafana (restitution). Airflow relance la chaîne batch chaque mois. |
| **Résultat** | Random Forest `v2` : rappel **0,539**, précision 0,190, F1 0,281 sur le test ; 3 niveaux de risque, chacun avec une action de suivi ; latence moyenne Kafka → PostgreSQL **14,6 s**. |

---

## 2. État des livrables

| Livrable | Contenu | État | Section |
|---|---|---|---|
| **1** | Cluster Docker, figure d'architecture, couche d'ingestion Kafka → HDFS | ✅ terminé | [§ 5](#5-livrable-1--cluster-et-couche-dingestion) |
| **2** | Kafka → Spark → HDFS → analyse batch (préparation des données, indicateurs Spark SQL, export PostgreSQL) | ✅ terminé | [§ 6](#6-livrable-2--analyse-batch) |
| **3** | Pipeline ML : découpage par patient, référence simple, 3 modèles comparés (5 dans le notebook de comparaison), tuning du Random Forest, modèle versionné | ✅ terminé | [§ 7](#7-livrable-3--pipeline-ml) |
| **4** | Modèle v2, inférence temps réel → PostgreSQL → tableau de bord Grafana | ✅ terminé | [§ 8](#8-livrable-4--inférence-en-temps-réel-et-analyse-prescriptive) |
| Complément | Orchestration Airflow : chaîne batch et ré-entraînement mensuel | ✅ terminé | [§ 8.4](#84-orchestration-avec-airflow) |

---

## 3. Architecture et services du cluster

![Architecture](docs/architecture.png)

*Source de la figure : [docs/architecture.tex](docs/architecture.tex) (TikZ), version PDF vectorielle : [docs/architecture.pdf](docs/architecture.pdf).*

**Lecture de la figure** (les numéros suivent un événement) :

| Étape | Couche | Ce qui se passe |
|---|---|---|
| ① | Ingestion | `producer` lit le CSV et publie chaque sortie d'hôpital dans le topic `hospital-discharges` (clé `patient_nbr`, `acks=all`, idempotent ; lignes invalides → `hospital-discharges-dlq`). |
| ② | Voie froide | Job A (`streaming/archive_to_hdfs.py`) lit Kafka en micro-lots et écrit en Parquet dans HDFS. |
| ③ | Stockage | HDFS : `/data/raw` (archive), `/data/clean` (données préparées), `/models/readmission/vN` + `LATEST` (modèles versionnés), `/checkpoints` (reprise). |
| ④ | Traitement batch | Job B (`batch/`) : qualité, préparation, indicateurs Spark SQL, découpage par patient, entraînement et versionnage du modèle. |
| ⑤ | Voie chaude | Job C (`streaming/inference_streaming.py`) relit le même topic, charge le modèle pointé par `LATEST` et calcule probabilité, niveau et action. |
| ⑥ | Restitution | PostgreSQL (`indicateurs`, `predictions`, vues SQL) → Grafana, actualisé toutes les 10 s. |
| ⑦ | Orchestration | Airflow déclenche chaque mois la chaîne batch (job B) et le ré-entraînement : nouvelle version `vN`, prise en compte par le job C sans redémarrage. |

| Conteneur | Image (version fixée) | Rôle | Accès hôte |
|---|---|---|---|
| `namenode` | `apache/hadoop:3.4.2` | NameNode HDFS (métadonnées) | http://localhost:9870 |
| `datanode1`, `datanode2` | `apache/hadoop:3.4.2` | DataNodes, **réplication 2**, volumes distincts | — |
| `spark-master` | `apache/spark:4.1.3` (+ numpy) | Master Spark standalone, soumission des jobs | http://localhost:8080 · :4040 |
| `spark-worker-1`, `spark-worker-2` | idem | Workers (executors) | http://localhost:18081 · :18082 |
| `kafka` | `apache/kafka:4.2.2` | Broker Kafka en mode KRaft (sans ZooKeeper) | `localhost:29092` |
| `kafka-init` | `apache/kafka:4.2.2` | Crée les topics `hospital-discharges` (3 partitions) et `hospital-discharges-dlq`, puis s'arrête | — |
| `kafka-ui` | `provectuslabs/kafka-ui:v0.7.2` | Interface d'observation des topics et messages | http://localhost:8090 |
| `producer` | `python:3.11.11-slim` + `confluent-kafka 2.6.1` | Rejoue le CSV dans Kafka (profil `ingestion`) | — |
| `postgres` | `postgres:16.6-alpine` | Base de restitution (profil `restitution`) | :5432 |
| `kafka-exporter` | `danielqsj/kafka-exporter:latest` | Métriques Kafka pour Prometheus (profil `monitoring`) | :9308 |
| `prometheus` | `prom/prometheus:v2.52.0` | Collecte des métriques (profil `monitoring`) | http://localhost:9090 |
| `grafana` | `grafana/grafana:10.4.3` | Tableau de bord de supervision (profil `monitoring`) | http://localhost:3000 |
| `airflow` | `apache/airflow:2.10.5-python3.11` | Orchestration de la chaîne batch et ré-entraînement mensuel (profil `orchestration`) | http://localhost:8089 |

---

## 4. Démarrage rapide

**Prérequis**
- Docker Desktop (Windows / macOS) ou Docker Engine + Compose v2.24 ou plus récent.
- **8 Go de RAM** alloués à Docker, 4 cœurs, environ 6 Go de disque.
- Ports libres : 9870, 8080 (ou 8085), 18081, 18082, 8090, 4040, 29092, 5432, 9308, 3000, 9090, 8089 (modifiables dans `.env` ou par un override). Arrêter d'abord les clusters des TP précédents.

**Commandes** (depuis la racine du dépôt, PowerShell ; les scripts `.sh` sont les équivalents Linux) :

```powershell
Copy-Item .env.example .env                                              # configuration (aucun secret commité)
powershell -ExecutionPolicy Bypass -File scripts\download_dataset.ps1    # dataset UCI dans ./data
docker compose build spark-master                                        # image Spark du projet

powershell -ExecutionPolicy Bypass -File scripts\demo_livrable1.ps1      # L1 : cluster + ingestion Kafka → HDFS
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable2.ps1      # L2 : qualité, préparation, indicateurs, export PostgreSQL
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable3.ps1      # L3 : découpage, modèles, comparaison, modèle v1
powershell -ExecutionPolicy Bypass -File scripts\lancer_modele_v2.ps1    # L4 : modèle v2 (≈ 20 min, une seule fois)
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable4.ps1      # L4 : inférence temps réel → PostgreSQL → Grafana
powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1 -Executer   # orchestration Airflow (http://localhost:8089)
```

**Arrêt :** `docker compose --profile ingestion --profile monitoring --profile restitution --profile orchestration down` arrête tout et **conserve les données** (volumes HDFS, Kafka, PostgreSQL). Ajouter `-v` pour repartir de zéro.

**Ports déjà occupés :** si 5432 ou 8080 sont pris par un autre service, poser un `docker-compose.override.yml` à la racine du dépôt :

```yaml
services:
  postgres:
    ports: !reset
      - "15432:5432"          # hôte ; le réseau Docker reste sur postgres:5432
  spark-master:
    ports: !reset
      - "8085:8080"           # UI du master : port interne 8080, port hôte libre
      - "4040:4040"
```

`!reset` (Compose ≥ 2.24) remplace la liste au lieu de l'ajouter. `scripts/healthcheck.py` interroge le master **depuis le conteneur** (`docker exec … localhost:8080`) : il fonctionne donc quel que soit le port publié sur l'hôte.

---

## 5. Livrable 1 — Cluster et couche d'ingestion

**Attendu :** cluster créé, figure d'architecture, couche d'ingestion avec Kafka, le tout sur GitHub. ✅

### 5.1 Ce qui a été réalisé

1. **Cluster Docker** : HDFS (1 NameNode + 2 DataNodes, réplication 2), Spark standalone (1 master + 2 workers), Kafka KRaft — versions fixées (§ 3).
2. **Producteur** (`ingestion/producer.py`) : lit `diabetic_data.csv` et publie **un événement JSON par sortie d'hôpital** dans le topic `hospital-discharges`.
   - **Clé :** `patient_nbr` → les séjours d'un même patient vont dans la même partition et restent ordonnés.
   - **Livraison fiable :** `acks=all` + producteur idempotent → pas de perte ni de doublon.
   - **Contenu :** `event_id`, `event_time` (UTC), `seq` et les 50 colonnes du séjour, typées, avec les `?` remplacés par `null`.
   - **Dead Letter Queue :** une ligne invalide part dans `hospital-discharges-dlq` (lisible avec `ingestion/dlq_consumer.py`) au lieu d'arrêter le flux.
3. **Topic Kafka** `hospital-discharges` : 3 partitions, rétention 7 jours, créé par `kafka-init`.
4. **Archivage (voie froide)** (`streaming/archive_to_hdfs.py`) : job **Spark Structured Streaming** sur le cluster.
   - **Source :** Kafka · **Sortie :** Parquet dans `hdfs://namenode:8020/data/raw/hospital_discharges`, partitionné par `ingest_date`.
   - **Reprise :** checkpoint dans HDFS → redémarrage exactement là où le job s'était arrêté.
5. **Supervision** (profil `monitoring`) : Prometheus + Grafana + kafka-exporter.

La cible `readmitted` voyage dans l'événement **uniquement** pour l'entraînement et l'évaluation : elle n'est connue que 30 jours après la sortie et **n'est jamais une variable explicative**.

### 5.2 Lancement pas à pas

> Raccourci : `scripts\demo_livrable1.ps1` enchaîne toutes les étapes et termine par la vérification.

```powershell
docker compose up -d                                                     # cluster : HDFS, Spark, Kafka, Kafka UI
powershell -ExecutionPolicy Bypass -File scripts\start_archive.ps1       # archivage Kafka -> HDFS (Structured Streaming)
docker compose --profile ingestion up -d producer                        # producteur : rejoue le CSV (20 évts/s)
docker compose logs -f producer                                          # suivi (Ctrl+C pour quitter)
powershell -ExecutionPolicy Bypass -File scripts\verify_livrable1.ps1    # vérification de toute la chaîne
python scripts\healthcheck.py                                            # état HDFS / Kafka / Spark (code 0 = OK)
docker compose --profile monitoring up -d                                # supervision : http://localhost:3000 (admin / admin)
```

Réglages du producteur dans `.env` : `EVENTS_PER_SECOND=0` (vitesse maximale), `MAX_EVENTS=5000` (5 000 premiers séjours), `LOOP=true` (flux continu).

### 5.3 Vérification

| Contrôle | Résultat | Détail |
|---|---|---|
| Lignes archivées dans HDFS | **101 766** / 101 766 | [docs/verification_output_livrable1.md](docs/verification_output_livrable1.md) |
| Doublons sur `encounter_id` | **0** | idem |
| Schéma (59 colonnes) | ✅ conforme | idem |
| Valeurs `?` résiduelles | **0** | idem |
| Réplication HDFS / santé du système de fichiers | 2,0 / HEALTHY | [docs/verification_livrable1.txt](docs/verification_livrable1.txt) |

> **Rejeu du producteur :** sur le cluster de test, `/data/raw/hospital_discharges` contient **215 320** lignes, soit exactement 2 × 101 766 : le producteur a été lancé deux fois avec le même jeu. `batch/preparation.py` déduplique sur `encounter_id` (101 766 séjours uniques, puis 99 343 après exclusions), donc tous les résultats L2/L3 sont corrects. Le chiffre « 101 766 archivés » du tableau compte les **séjours uniques**, pas les lignes physiques.

### 5.4 Captures — livrable 1

| | |
|---|---|
| ![](docs/captures/01_hdfs_overview.png) | ![](docs/captures/02_hdfs_datanodes.png) |
| **L1 · HDFS – NameNode** (localhost:9870) : cluster actif, 2 DataNodes vivants. | **L1 · HDFS – DataNodes** : `datanode1` et `datanode2` *In Service*. |
| ![](docs/captures/03_hdfs_archive_parquet.png) | ![](docs/captures/04_spark_master_workers.png) |
| **L1 · HDFS – archive brute** : fichiers Parquet dans `/data/raw/hospital_discharges`, réplication 2. | **L1 · Spark master** (localhost:8080) : 2 workers ALIVE, application `archive-kafka-to-hdfs` RUNNING. |
| ![](docs/captures/05_spark_streaming_query.png) | ![](docs/captures/06_spark_streaming_stats.png) |
| **L1 · Structured Streaming** (localhost:4040) : requête `archive_raw` active. | **L1 · Statistiques de la requête** : débit d'entrée et durée des micro-batchs. |
| ![](docs/captures/07_kafka_topic.png) | ![](docs/captures/08_kafka_messages.png) |
| **L1 · Kafka UI** (localhost:8090) : topic `hospital-discharges`, 3 partitions, 101 766 messages. | **L1 · Kafka UI – messages** : événements JSON, clé `patient_nbr`. |
| ![](docs/captures/09_grafana_dashboard.png) | ![](docs/captures/10_grafana_dashboard_live.png) |
| **L1 · Grafana** : tableau de bord de supervision du pipeline. | **L1 · Grafana en direct** : débit d'ingestion et panneaux DLQ pendant un envoi. |

**Panneaux Grafana :** messages ingérés par seconde (par partition), taille des topics `hospital-discharges` et `hospital-discharges-dlq`, brokers actifs, messages rejetés vers la DLQ (débit et total). Le retard de lecture de Spark se lit dans l'onglet Structured Streaming (localhost:4040), car Spark garde ses offsets dans son checkpoint et non dans un *consumer group* Kafka.

---

## 6. Livrable 2 — Analyse batch

**Attendu :** démonstration **Kafka → Spark → HDFS → analyse batch → PostgreSQL**. ✅ terminé (chaîne complète exécutée sur le cluster le 20/11/2026)

Les jobs batch lisent l'historique archivé dans HDFS et s'exécutent **sur le cluster** (`spark://spark-master:7077`). Détails : [batch/README.md](batch/README.md).

### 6.1 Chaîne de traitement

| Ordre | Étape | Script | Entrée (HDFS) | Sortie | État |
|---|---|---|---|---|---|
| 1 | Qualité des données | `batch/qualite.py` | `/data/raw/hospital_discharges` | `/data/quality/` | ✅ |
| 2 | Préparation | `batch/preparation.py` | `/data/raw/hospital_discharges` | `/data/clean/readmission` | ✅ |
| 3 | Indicateurs Spark SQL | `batch/indicateurs.py` | `/data/clean/readmission` | `/data/indicators/<indicateur>/` | ✅ |
| 4 | Restitution | `batch/export_postgres.py` | `/data/indicators/` | table `indicateurs` (PostgreSQL) | ✅ |

### 6.2 Lancement

Toute la démonstration en une commande (cluster → archivage → producteur → jobs batch dans l'ordre) :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable2.ps1                 # 5 000 événements à 200/s
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable2.ps1 -Events 20000 -Rate 500
```

> **Après un `git pull` :** l'image Spark embarque `infra/spark/spark-defaults.conf` (driver PostgreSQL ajouté au livrable 2). Le script de démo la reconstruit (`--build`) ; à la main : `docker compose --profile restitution up -d --build`.

Ou job par job, une fois le cluster et l'archivage démarrés :

```powershell
docker compose --profile restitution up -d --build        # cluster + PostgreSQL, image Spark à jour
docker exec postgres psql -U readmission -d readmission -f /docker-entrypoint-initdb.d/init.sql   # table indicateurs (idempotent)
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/qualite.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/preparation.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/indicateurs.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/export_postgres.py
```

**Vérification dans PostgreSQL** (table `indicateurs` définie dans `infra/postgres/init.sql` ; ce script ne s'exécute automatiquement qu'à la première création du volume, d'où la commande ci-dessus) :

```powershell
docker exec postgres psql -U readmission -d readmission -c "SELECT indicateur, dimension, taux_readmission FROM indicateurs ORDER BY taux_readmission DESC LIMIT 15;"
```

Requêtes complémentaires (top 15, résumé par indicateur, nombre de lignes exportées) : [`infra/postgres/queries.sql`](infra/postgres/queries.sql).

**Emplacement des résultats :** données nettoyées `/data/clean/readmission` (HDFS) · indicateurs `/data/indicators/` (HDFS) · table `indicateurs` (PostgreSQL).

### 6.3 Résultats

**Préparation des données** (`preparation.py`, exécutée sur le cluster le 19/11/2026) :

| Étape | Séjours |
|---|---|
| Séjours lus dans HDFS | 101 766 |
| Après suppression des doublons (`encounter_id`) | 101 766 |
| Après exclusion des décès / hospices | **99 343** (−2 423) |
| Réadmis < 30 jours (`label = 1`) | 11 314 (**11,39 %**) |

- Les patients décédés ou partis en hospice (`discharge_disposition_id` 11, 13, 14, 19, 20, 21) ne peuvent pas être réadmis : ils sont exclus pour ne pas fausser la cible.
- La classe positive ne représente que **11,39 %** des séjours : au livrable 3, on évaluera avec la précision, le rappel et le F1, pas l'exactitude seule.
- `weight` (≈ 97 % de valeurs manquantes) et les colonnes techniques Kafka sont retirées ; les valeurs texte manquantes deviennent `Unknown`.

**Qualité des données** (`qualite.py`, détail et interprétation dans [batch/README.md](batch/README.md)) : 101 766 lignes, **0 doublon** ; `weight` vide à 96,9 %, `medical_specialty` à 49,1 %, `payer_code` à 39,6 % ; 71 518 patients dont **23,45 %** ont plusieurs séjours (jusqu'à 40) → au livrable 3, le découpage train/test se fera **par patient** (`patient_nbr`) pour éviter les fuites.

**Indicateurs Spark SQL** (`indicateurs.py`, 99 343 séjours, 48 lignes écrites dans `/data/indicators/`) :

| Indicateur | Taux de réadmission < 30 jours | Lecture |
|---|---|---|
| Global | **11,39 %** | référence |
| Hospitalisations l'année précédente (`number_inpatient`) | 0 : 8,59 % · 1 : 13,25 % · 2 : 17,93 % · **3+ : 26,40 %** | facteur le plus discriminant (×3 entre 0 et 3+) |
| Durée du séjour | 1–3 j : 9,86 % · 4–7 j : 12,42 % · 8–14 j : **13,85 %** | plus le séjour est long, plus le risque monte |
| Diagnostic principal (`diag_1`) | **Diabète : 13,10 %** · Blessure : 12,40 % · Respiratoire : 10,06 % · Musculo-squelettique : 9,54 % | diabète déséquilibré = séjour le plus à risque |
| Insuline | **Down : 14,22 %** · Up : 13,33 % · Steady : 11,37 % · No : 10,21 % | un ajustement de dose signale un diabète instable |
| HbA1c (`A1Cresult`) | non mesurée : 11,68 % · mesurée : 9,77 – 10,15 % | mesurer l'HbA1c est associé à moins de réadmissions |
| Âge | [20-30) : 14,31 % · [80-90) : 12,57 % · [70-80) : 12,06 % · [40-50) : 10,66 % | sujets âgés plus à risque (le groupe 20-30 ans est petit : 1 649 séjours) |
| Changement de traitement (`change`) | Ch : 12,02 % · No : 10,84 % | effet modéré |
| Sexe / type d'admission | F 11,46 % · H 11,30 % ; types 1 à 6 entre 10,5 et 11,8 % | peu discriminants |

**Action de prévention proposée :** cibler en priorité les patients ayant **au moins 2 hospitalisations dans l'année** ou dont l'insuline a été ajustée pendant le séjour (appel ou consultation de suivi dans les 30 jours), et mesurer systématiquement l'HbA1c avant la sortie.

### 6.4 Fiabilité du démarrage

Au démarrage du cluster, le NameNode HDFS reste quelques secondes en *safe mode* (lecture seule) : un job lancé trop tôt échouait avec `SafeModeException`. `scripts/start_archive.ps1` attend désormais la sortie du safe mode (`hdfs dfsadmin -safemode wait`) avant de soumettre le job d'archivage.

### 6.5 Captures — livrable 2

| | |
|---|---|
| ![](docs/captures/11_l2_preparation_resultat.png) | ![](docs/captures/12_l2_spark_jobs.png) |
| **L2 · Préparation des données** : `preparation.py` sur le cluster, 101 766 → 99 343 séjours, 11,39 % de `label = 1`. | **L2 · Spark master** : `preparation-donnees` FINISHED (36 s) pendant que l'archivage `archive-kafka-to-hdfs` tourne. |
| ![](docs/captures/13_l2_hdfs_clean.png) | ![](docs/captures/14_l2_safemode_erreur.png) |
| **L2 · HDFS – données propres** : `/data/clean/readmission`, Parquet, réplication 2. | **L2 · Avant correction** : l'archivage échouait au démarrage (`SafeModeException`, NameNode en safe mode). |
| ![](docs/captures/15_l2_archive_apres_correction.png) | |
| **L2 · Après correction** : l'archivage redémarre normalement (« Archivage démarré »). | |

| ![](docs/captures/16_l2_qualite_rapport.png) | ![](docs/captures/17_l2_indicateurs_global_age.png) |
|---|---|
| **L2 · Rapport qualité** (`qualite.py`) : 0 doublon, 23,45 % de patients multi-séjours, répartition de la cible. | **L2 · Indicateurs** : taux global (11,39 %) et par tranche d'âge. |
| ![](docs/captures/18_l2_indicateurs_cliniques.png) | ![](docs/captures/19_l2_indicateurs_traitement_diagnostic.png) |
| **L2 · Indicateurs cliniques** : sexe, hospitalisations antérieures, durée de séjour, HbA1c. | **L2 · Indicateurs traitement et diagnostic** : insuline, changement de traitement, type d'admission, diagnostic principal. |
| ![](docs/captures/20_l2_export_postgres.png) | ![](docs/captures/21_l2_postgres_indicateurs.png) |
| **L2 · Export JDBC** (`export_postgres.py`) : 48 lignes écrites dans la table `indicateurs`. | **L2 · PostgreSQL** : 15 taux les plus élevés et `count(*) = 48` ; `calcule_le` rempli par `init.sql`. |

### 6.6 Base PostgreSQL de restitution

Les indicateurs calculés par Spark sont stockés dans PostgreSQL pour être interrogés en SQL. Le service `postgres` fait partie du profil `restitution`, qui n'est pas lancé par défaut (commandes de démarrage et de chargement en § 6.2).

**Table `indicateurs`** (créée par `infra/postgres/init.sql`, monté dans `/docker-entrypoint-initdb.d/`) :

| Colonne | Type | Contenu |
|---|---|---|
| `indicateur` | TEXT | nom de l'indicateur (`age`, `number_inpatient`, `insulin`...) |
| `dimension` | TEXT | modalité (`[80-90)`, `3+`, `Steady`...) |
| `nb_sejours` | INT | nombre de séjours |
| `nb_readmis` | INT | nombre de réadmis à moins de 30 jours |
| `taux_readmission` | DOUBLE PRECISION | taux en % |
| `calcule_le` | TIMESTAMP | date de calcul (défaut : `now()`) |

> `init.sql` ne s'exécute automatiquement qu'à la première création du volume `postgres-data`. Pour recréer la table sans perdre les données, rejouer le fichier avec `psql -f` (commande en § 6.2). Pour repartir de zéro : `docker compose --profile restitution down -v`.

**Vérifier la table** :

```powershell
docker exec postgres psql -U readmission -d readmission -c "\d indicateurs"
Get-Content infra/postgres/queries.sql | docker exec -i postgres psql -U readmission -d readmission
```

`infra/postgres/queries.sql` regroupe trois requêtes de vérification : les 15 dimensions au taux de réadmission le plus élevé, un résumé par indicateur (nombre de dimensions, total de séjours et de réadmis, taux moyen) et le nombre total de lignes exportées avec la date du dernier calcul.

**Capture :**

| |
|---|
| [![](docs/captures/22_l2_postgres_schema.png)](docs/captures/22_l2_postgres_schema.png) |
| **L2 · PostgreSQL – schéma** : structure de la table `indicateurs` (`\d indicateurs`). |

---


### 6.7 Tableau de bord Grafana — indicateurs PostgreSQL

Un dashboard Grafana lit directement la table PostgreSQL `indicateurs` et affiche le taux global de réadmission ainsi que des graphiques en barres par indicateur : âge, insuline, diagnostic, nombre d’hospitalisations antérieures, durée de séjour, etc.

Démarrage :

```powershell
docker compose --profile monitoring --profile restitution up -d grafana postgres
```

Le dashboard est disponible sur [http://localhost:3000](http://localhost:3000) avec les identifiants `admin` / `admin`.

| | |
|---|---|
| ![](docs/captures/23_l2_grafana_indicators_overview.png) | ![](docs/captures/24_l2_grafana_indicators_details.png) |
| **L2 · Dashboard PostgreSQL** : taux global et indicateurs principaux. | **L2 · Dashboard PostgreSQL** : indicateurs cliniques et hospitalisations antérieures. |


## 7. Livrable 3 — Pipeline ML

**Attendu :** modèle **évalué, versionné et prêt pour l'inférence**. ✅ terminé

Tâche : **classification binaire** — `label = 1` si le patient est réhospitalisé dans les 30 jours (11,4 % des séjours). Jobs PySpark lancés sur le cluster, détails dans [batch/README.md](batch/README.md).

**Règles suivies (exigences de la fiche) :**
- **Découpage par patient** : 23 % des patients ont plusieurs séjours ; un même `patient_nbr` est toujours dans un seul jeu (pas de fuite entre entraînement et test).
- **Transformations apprises sur l'entraînement uniquement** : nettoyage, encodage et assemblage des variables sont des étapes du `Pipeline` Spark ML, ajustées sur le jeu d'entraînement puis enregistrées avec le modèle — le streaming du livrable 4 appliquera le même pipeline aux événements Kafka bruts.
- **Seules les variables connues à la sortie du patient** (`docs/donnees.md`) ; `encounter_id`, `patient_nbr` et `readmitted` n'entrent jamais dans le modèle.
- **Déséquilibre des classes** : poids de classe à l'entraînement, seuil de décision choisi sur la **validation** (F1 maximal), métriques calculées sur le **test** seulement.
- **Référence simple** avant les modèles, puis **3 techniques** comparées et **tuning** du Random Forest.

### 7.1 Chaîne de traitement

| Ordre | Étape | Script | Sortie (HDFS) | État |
|---|---|---|---|---|
| — | Variables, préparation, métriques communes | `batch/ml_commun.py` | — | ✅ |
| 1 | Découpage par patient : 70 % entraînement, 10 % validation, 20 % test | `batch/ml_decoupage.py` | `/data/ml/{train,validation,test}` | ✅ |
| 2 | Références simples + régression logistique (technique 1) | `batch/ml_reference.py` | `/data/ml/resultats/` | ✅ |
| 3 | Random Forest et Gradient-Boosted Trees (techniques 2 et 3), comparaison, compromis selon le seuil | `batch/ml_comparaison.py` | `/data/ml/resultats/` | ✅ |
| 4 | Tuning du Random Forest (L3 : grille évaluée sur la validation ; L4 : `CrossValidator` 3 plis par patient, voir [modèle v2](docs/livrable4_modele_v2.md)) | `batch/ml_tuning_rf.py` | `/data/ml/resultats/random_forest_tuning` | ✅ |
| 5 | Modèle final versionné, test de rechargement et d'inférence (L4 : niveaux de risque dans `metadata.json`) | `batch/ml_modele_final.py` | `/models/readmission/v1`, `v2` (`LATEST`) | ✅ |
| 6 | Analyse des faux positifs et faux négatifs du modèle final | `batch/ml_erreurs.py` | `/data/ml/resultats/analyse_erreurs` | ✅ |

### 7.2 Lancement

Prérequis : livrable 2 exécuté (`/data/clean/readmission` présent dans HDFS).

```powershell
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_decoupage.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_reference.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_comparaison.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_tuning_rf.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_modele_final.py
docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_erreurs.py
```

### 7.3 Variables du modèle

| Famille | Variables | Traitement |
|---|---|---|
| Séjour et historique | `time_in_hospital`, `num_lab_procedures`, `num_procedures`, `num_medications`, `number_diagnoses`, `number_outpatient`, `number_emergency`, `number_inpatient` | numériques (manquant → 0) |
| Dérivées | âge (`[70-80)` → 75), visites de l'année précédente (somme), nombre d'antidiabétiques rares prescrits, nombre de doses modifiées (Up / Down) | numériques |
| Admission / sortie | `admission_type_id`, `discharge_disposition_id`, `admission_source_id` | codes traités comme catégories |
| Patient / séjour | `race`, `gender`, `payer_code`, `medical_specialty`, `max_glu_serum`, `A1Cresult`, `change`, `diabetesMed` | catégories (manquant → `Unknown`) |
| Traitements | 8 antidiabétiques prescrits dans ≥ 1 % des séjours (`insulin`, `metformin`, `glipizide`, `glyburide`, `pioglitazone`, `rosiglitazone`, `glimepiride`, `repaglinide`) | catégories No / Steady / Up / Down |
| Diagnostics | `diag_1`, `diag_2`, `diag_3` regroupés en 10 familles ICD-9 (Diabète, Circulatoire, Respiratoire…) | catégories |

Encodage : `StringIndexer` + `OneHotEncoder` (modalité inconnue acceptée), puis `VectorAssembler` → **250 variables**.

### 7.4 Résultats

**Découpage par patient** (`ml_decoupage.py`) :

| Jeu | Séjours | Patients | Réadmis < 30 j | Taux |
|---|---|---|---|---|
| Entraînement | 69 830 | 49 108 | 7 926 | 11,35 % |
| Validation | 9 972 | 7 115 | 1 140 | 11,43 % |
| Test | 19 541 | 13 767 | 2 248 | 11,50 % |

Patients présents dans deux jeux : **0**. Le taux de réadmission est le même dans les trois jeux.

**Évaluation sur le test** (19 541 séjours, classe 1 = réadmis < 30 jours) :

| Modèle | Précision | Rappel | F1 | AUC ROC | AUC PR |
|---|---|---|---|---|---|
| Référence 1 : classe majoritaire (toujours « non ») | 0 | 0 | 0 | — | — |
| Référence 2 : règle `number_inpatient >= 2` | 0,219 | 0,271 | 0,242 | — | — |
| Régression logistique (seuil 0,524) | 0,198 | 0,482 | **0,280** | 0,661 | 0,214 |
| Random Forest (seuil 0,502) | 0,188 | 0,509 | 0,274 | 0,660 | 0,210 |
| Gradient-Boosted Trees (seuil 0,518) | 0,193 | 0,507 | **0,279** | 0,659 | 0,210 |
| Random Forest réglé (tuning, seuil 0,468) | 0,185 | **0,580** | 0,280 | 0,668 | 0,217 |
| **Modèle final : Random Forest réglé, versionné `v1`** | 0,186 | **0,550** | 0,279 | 0,666 | 0,215 |

Matrice de confusion de la régression logistique (test) :

| | prédit non | prédit réadmis |
|---|---|---|
| **réellement non** | 12 888 | 4 405 (faux positifs) |
| **réellement réadmis** | 1 164 (faux négatifs) | 1 084 |

**Lecture :**
- La classe majoritaire atteint 88,5 % d'exactitude sans détecter **aucun** réadmis : l'exactitude n'est pas une métrique utilisable ici.
- La régression logistique **détecte 48 % des réadmissions** (contre 27 % pour la règle métier) ; en contrepartie, environ 4 alertes sur 5 sont des faux positifs. Pour un suivi post-hospitalisation (appel, consultation), un faux positif coûte peu, un faux négatif coûte une réhospitalisation : on privilégie le rappel.
- AUC ROC de 0,66 : le signal est réel mais modéré, ce qui est cohérent avec la littérature sur ce jeu de données (variables administratives, pas de données cliniques fines).
- Variables qui augmentent le plus le risque (coefficients, modalités présentes dans ≥ 1 % des séjours) : sortie vers un **autre établissement de soins** (codes 22, 5, 2, 3), diagnostic secondaire de néoplasme, néphrologie, **hospitalisations antérieures** (`number_inpatient`), diagnostic principal **diabète**. Le retour à domicile (`discharge_disposition_id = 1`) diminue le risque.

**Comparaison Random Forest / GBT :**
- Random Forest (F1 0,274) et GBT (F1 0,279) donnent des résultats très proches de la régression logistique (F1 0,280) ; les trois techniques ML atteignent un rappel de 50 % environ avec des AUC ROC autour de 0,66.
- Le GBT devance légèrement le Random Forest en F1 et en rappel. La régression logistique garde le meilleur F1 brut, mais son AUC PR (0,214) et son AUC ROC (0,661) sont très proches des deux autres.
- Le **Random Forest est retenu pour le tuning** : ses importances de variables sont directement interprétables, il est prévu dans le sujet, et il est plus robuste au surapprentissage sur ce jeu déséquilibré (11 % de positifs).
- **Top 15 variables importantes (Random Forest)** : `number_inpatient` (0,151), `n_visites_annee` (0,132), retour à domicile `discharge_disposition_id=1` (0,060), `number_emergency` (0,045), sortie vers soins continus `discharge_disposition_id=22` (0,043) — l'historique d'hospitalisation domine largement.

**Compromis précision / rappel selon le seuil** (meilleur modèle : GBT, sur la validation) :

| Seuil | Précision | Rappel | F1 | Alertes / 1 000 séjours |
|---|---|---|---|---|
| 0,30 | 0,127 | 0,925 | 0,223 | 833 |
| 0,35 | 0,135 | 0,860 | 0,233 | 729 |
| 0,40 | 0,151 | 0,775 | 0,253 | 586 |
| 0,45 | 0,166 | 0,667 | 0,266 | 458 |
| **0,50** | **0,187** | **0,543** | **0,278** | **333** |
| 0,55 | 0,203 | 0,416 | 0,273 | 234 |
| 0,60 | 0,220 | 0,319 | 0,260 | 166 |
| 0,65 | 0,246 | 0,231 | 0,238 | 107 |
| 0,70 | 0,283 | 0,140 | 0,187 | 56 |

**Lecture :** le seuil 0,50 maximise le F1 (0,278) et signale **333 séjours pour 1 000**, soit une charge opérationnelle raisonnable. Abaisser le seuil à 0,35 récupère 86 % des réadmissions mais génère 729 alertes pour 1 000 séjours — pratiquement irréalisable pour une équipe soignante. Remonter le seuil à 0,65 réduit les alertes à 107 mais ne détecte plus que 23 % des réadmissions : trop de patients manqués.

Matrice de confusion du modèle final (test) :

| | prédit non | prédit réadmis |
|---|---|---|
| **réellement non** | 11 895 | 5 398 (faux positifs) |
| **réellement réadmis** | 1 011 (faux négatifs) | 1 237 |

**Lecture du modèle final :** le Random Forest réglé détecte **55 % des réadmissions** (48 % pour la
régression logistique). En contrepartie, environ 4 alertes sur 5 sont de fausses alertes (précision 0,186).
Le F1 (0,279) et l'AUC PR (0,215) sont proches de la régression logistique : le gain est surtout sur le
rappel, ce qui correspond à l'objectif de suivi post-hospitalisation (un faux négatif coûte une
réhospitalisation, un faux positif coûte un appel).

#### Versionnage du modèle final

Le job `batch/ml_modele_final.py` réentraîne le pipeline complet (préparation + forêt) avec les meilleurs
paramètres du tuning (150 arbres, profondeur 14, `minInstancesPerNode` 5, `sqrt`) et choisit le seuil sur la
validation (0,4746). Le test ne sert qu'à l'évaluation. Le seuil est inscrit dans le modèle : la colonne
`prediction` l'applique directement. Le modèle est sauvegardé dans HDFS, sans jamais écraser une version :

- `/models/readmission/vN` : le `PipelineModel` (ici `v1`) ;
- `/models/readmission/vN/metadata.json` : version, date UTC, version de Spark, paramètres, seuil, métriques
  du test, effectifs des jeux (séjours et patients), liste des variables brutes ;
- `/models/readmission/LATEST` : fichier texte contenant la version à charger (`v1`).

**Chargement par le streaming (livrable 4)** : le job lit `/models/readmission/LATEST`, puis charge
`PipelineModel.load("/models/readmission/" + version)` et l'applique aux événements Kafka bruts. Le modèle
embarque sa préparation : aucun prétraitement n'est à refaire.

#### Analyse des faux positifs et faux négatifs

Le job `batch/ml_erreurs.py` charge le modèle final (`LATEST = v1`), classe chaque séjour du test en VP / FP / FN / VN et compare les caractéristiques cliniques des groupes d'erreur.

**Résultats sur le test (19 541 séjours) :**

| | prédit non | prédit réadmis |
|---|---|---|
| **réellement non** | 11 895 (VN) | 5 398 (FP) |
| **réellement réadmis** | 1 011 (FN) | 1 237 (VP) |

**Patients réadmis manqués (FN vs VP) :**

| Variable | FN (manqués) | VP (détectés) |
|---|---|---|
| `number_inpatient` | 0,21 | 1,94 |
| `number_emergency` | 0,11 | 0,56 |
| `time_in_hospital` | 4,0 j | 5,3 j |
| `num_medications` | 15,0 | 18,0 |
| `number_diagnoses` | 7,3 | 8,0 |

Les FN sortent à domicile dans 70 % des cas (vs 34 % pour les VP) ; les VP sortent majoritairement vers un autre établissement de soins (codes 3, 6, 22). Les FN ont un diagnostic principal circulatoire dans 33 % des cas (vs 28 % pour les VP) et un diagnostic diabétique dans seulement 7 % des cas (vs 12 %) : le modèle repère mieux les réadmissions liées au diabète qu'aux pathologies cardiaques.

**Fausses alarmes (FP vs VN) :**

| Variable | FP (fausse alarme) | VN (bien classé) |
|---|---|---|
| `number_inpatient` | 1,42 | 0,15 |
| `number_emergency` | 0,45 | 0,07 |
| `time_in_hospital` | 5,4 j | 3,8 j |
| `num_medications` | 18,1 | 14,8 |
| `number_diagnoses` | 8,2 | 7,0 |

Les FP ont un profil très proche des VP (mêmes antécédents d'hospitalisation, même durée de séjour, même polypharmacie) : ce sont des patients à risque apparent qui ne réadmettent pas. 27 % des FP sortent vers un autre établissement (code 3) vs 7 % des VN.

**Conclusions :**
- **Le modèle s'appuie avant tout sur l'historique d'hospitalisation** (`number_inpatient`, `number_emergency`) : un patient sans antécédent, même réadmis, a peu de chances d'être signalé.
- **Les sorties vers un autre établissement** (codes 3, 6, 22) génèrent à la fois de vrais positifs et beaucoup de fausses alarmes ; un affinement sur le type de destination pourrait améliorer la précision.
- **Les patients dont le diagnostic principal est le diabète** sont un peu mieux détectés que les patients circulatoires (diagnostic diabétique : 12 % des VP contre 7 % des FN).
- **Coût métier asymétrique** : un faux négatif (réhospitalisation non anticipée) coûte une réhospitalisation en urgence — coût humain élevé et surcoût hospitalier important. Un faux positif ne coûte qu'un appel de suivi. Dans ce contexte, un seuil plus bas (rappel plus élevé) est préférable malgré l'augmentation des alertes.
- **Limite des données** : les variables sont administratives (codes de sortie, prescriptions) ; l'absence de données biologiques continues (glycémie, HbA1c récente, comorbidités détaillées) plafonne l'AUC PR à ~0,21.

### 7.5 Exécution sur le cluster — livrable 3

**L3 · Découpage par patient** (`ml_decoupage.py`, cluster Spark 4.1.3, 24/11/2026) :

```text
===== DÉCOUPAGE PAR PATIENT =====
jeu          séjours  patients  réadmis <30j    taux
train          69830     49108          7926  11.35%
validation      9972      7115          1140  11.43%
test           19541     13767          2248  11.50%

Patients présents dans deux jeux : 0 (attendu : 0)
```

**L3 · Références simples et régression logistique** (`ml_reference.py`, même exécution) :

```text
----- Référence 1 : classe majoritaire (toujours 0) -----
                  prédit 0   prédit 1
  réel 0 (non)      17293          0
  réel 1 (<30 j)     2248          0
  precision=0.0  rappel=0.0  f1=0.0  exactitude=0.885

----- Référence 2 : règle métier number_inpatient >= 2 -----
                  prédit 0   prédit 1
  réel 0 (non)      15119       2174
  réel 1 (<30 j)     1640        608
  precision=0.2185  rappel=0.2705  f1=0.2417  exactitude=0.8048

----- Régression logistique (seuil 0.524 choisi sur la validation) -----
                  prédit 0   prédit 1
  réel 0 (non)      12888       4405
  réel 1 (<30 j)     1164       1084
  precision=0.1975  rappel=0.4822  f1=0.2802  exactitude=0.715  seuil=0.524  auc_roc=0.6611  auc_pr=0.2138
  entraînement : 27.4 s, 250 variables après encodage
```

**L3 · Random Forest et GBT** (`ml_comparaison.py`, cluster Spark 4.1.3, 27/11/2026) :

```text
===== RANDOM FOREST (numTrees=100, maxDepth=10) =====

----- Random Forest (seuil 0.502 sur la validation) -----
                  prédit 0   prédit 1
  réel 0 (non)      12346       4947
  réel 1 (<30 j)     1104       1144
  precision=0.1878  rappel=0.5089  f1=0.2744  exactitude=0.6903  seuil=0.502  auc_roc=0.6597  auc_pr=0.2101
  entraînement : 23.6 s

  Top 15 variables importantes (Random Forest) :
     1. 0.15050  n_number_inpatient
     2. 0.13155  n_visites_annee
     3. 0.06020  o_c_discharge_disposition_id_1
     4. 0.04477  n_number_emergency
     5. 0.04261  o_c_discharge_disposition_id_22
     6. 0.03750  n_num_medications
     7. 0.03428  n_number_diagnoses
     8. 0.03303  n_time_in_hospital
     9. 0.02622  n_num_lab_procedures
    10. 0.02351  n_age
    11. 0.01605  o_c_discharge_disposition_id_3
    12. 0.01408  n_num_procedures
    13. 0.01313  n_number_outpatient
    14. 0.00898  n_doses_modifiees
    15. 0.00849  o_c_discharge_disposition_id_5

===== GRADIENT-BOOSTED TREES (maxIter=50, maxDepth=5) =====

----- GBT (seuil 0.518 sur la validation) -----
                  prédit 0   prédit 1
  réel 0 (non)      12512       4781
  réel 1 (<30 j)     1108       1140
  precision=0.1925  rappel=0.5071  f1=0.2791  exactitude=0.6986  seuil=0.518  auc_roc=0.6587  auc_pr=0.2100
  entraînement : 27.1 s
```

**L3 · Analyse des erreurs** (`ml_erreurs.py`, modèle final v1, même exécution) :

```text
  Chargement du modèle final : hdfs://namenode:8020/models/readmission/v1

----- Modèle sur le test (analyse des erreurs) -----
                  prédit 0   prédit 1
  réel 0 (non)      11895       5398
  réel 1 (<30 j)     1011       1237
  precision=0.1864  rappel=0.5503  f1=0.2785  exactitude=0.672  auc_roc=0.6655  auc_pr=0.2149

  Répartition des erreurs sur le test :
    VP : 1237    FP : 5398    FN : 1011    VN : 11895

===== FN vs VP — parmi les réadmis (label=1) =====
Variable                      FN            VP
number_inpatient            0.21          1.94
number_emergency            0.11          0.56
time_in_hospital            4.03          5.27
num_medications            15.03         17.95
number_diagnoses            7.31           8.0

===== FP vs VN — parmi les non-réadmis (label=0) =====
Variable                      FP            VN
number_inpatient            1.42          0.15
number_emergency            0.45          0.07
time_in_hospital            5.42          3.84
num_medications            18.09         14.84
number_diagnoses            8.18          7.02
```

| | | |
|---|---|---|
| ![](docs/captures/25_ml_comparaison_spark_ui.png) | ![](docs/captures/26_ml_resultats_hdfs.png) | ![](docs/captures/27_ml_modele_hdfs.png) |
| **L3 · Spark UI** : jobs de comparaison terminés. | **L3 · Résultats HDFS** : `/data/ml/resultats`. | **L3 · Modèle HDFS** : `LATEST` + `v1`. |

### 7.6 Démonstration automatique

Pour lancer les jobs disponibles du livrable 3 :

```powershell
powershell -ExecutionPolicy Bypass -File scripts/demo_livrable3.ps1
```

Le script démarre les services, lance les jobs ML disponibles et affiche les résultats stockés dans HDFS.

### 7.7 Réglage du Random Forest (grille sur la validation)

Huit configurations Random Forest ont été testées. Le meilleur modèle est choisi selon l’AUC-PR sur le jeu de validation.

| Essai | Arbres | Profondeur | Min. instances | AUC-PR validation | F1 validation |
|---:|---:|---:|---:|---:|---:|
| 1 | 50 | 6 | 1 | 0.1915 | 0.2827 |
| 2 | 50 | 10 | 1 | 0.2029 | 0.2828 |
| 3 | 100 | 6 | 1 | 0.1939 | 0.2794 |
| 4 | 100 | 10 | 1 | 0.2062 | 0.2843 |
| 5 | 100 | 10 | 5 | 0.2050 | 0.2817 |
| 6 | 150 | 10 | 1 | 0.2047 | 0.2881 |
| 7 | 150 | 14 | 1 | 0.2064 | 0.2867 |
| 8 | 150 | 14 | 5 | 0.2084 | 0.2881 |

Le meilleur réglage est : `numTrees=150`, `maxDepth=14`, `minInstancesPerNode=5`, `featureSubsetStrategy=sqrt`. Le seuil choisi sur la validation est `0.4683`.

Sur le jeu de test, le modèle réglé obtient : précision `0.1847`, rappel `0.5801`, F1-score `0.2801`, AUC-ROC `0.6676` et AUC-PR `0.2168`.

#### Captures d’exécution

**Grille des 8 essais Random Forest**

![Grille de tuning Random Forest](docs/captures/28_ml_grille_tuning.png)

**Meilleur modèle et métriques sur le jeu de test**

![Résultats du meilleur Random Forest](docs/captures/29_ml_meilleur_random_forest.png)

**Résultats enregistrés dans HDFS**

![Résultats HDFS du tuning](docs/captures/30_ml_resultats_hdfs.png)

### 7.8 Modèle final versionné

**L3 · Modèle final** (`ml_modele_final.py`, cluster Spark 4.1.3, 26/11/2026) :

```text
Paramètres lus dans hdfs://namenode:8020/data/ml/resultats/random_forest_tuning : {'numTrees': 150, 'maxDepth': 14, 'minInstancesPerNode': 5, 'featureSubsetStrategy': 'sqrt'}
Entraînement terminé en 108.0 s
Seuil choisi sur la validation : 0.4746

----- Modèle final - test (seuil 0.475) -----
                  prédit 0   prédit 1
  réel 0 (non)      11895       5398
  réel 1 (<30 j)     1011       1237
  precision=0.1864  rappel=0.5503  f1=0.2785  exactitude=0.672  seuil=0.475  auc_roc=0.6655  auc_pr=0.2149

Colonne 'prediction' identique au seuil sur p1 : OUI
Modèle sauvegardé : hdfs://namenode:8020/models/readmission/v1
LATEST -> v1
```

**L3 · Test d'inférence** (modèle rechargé, 5 événements bruts) :

```text
|encounter_id|p1    |prediction|attendu|
|72851046    |0.4092|0.0       |0      |
|72851616    |0.1972|0.0       |0      |
|72853020    |0.2374|0.0       |0      |
|72859506    |0.4924|1.0       |1      |
|72865320    |0.5184|1.0       |1      |

Prédictions incohérentes avec le seuil : 0 sur 5
```

| | |
|---|---|
| ![](docs/captures/31_ml_modele_final.png) | ![](docs/captures/32_ml_versionnage_hdfs.png) |
| **L3 · Modèle final** : matrice de confusion, `prediction` identique au seuil, test d'inférence. | **L3 · Versionnage HDFS** : `/models/readmission/v1`, `LATEST` et `metadata.json`. |

### 7.9 Notebook — comparaison de 5 algorithmes

[`notebooks/comparaison_5_modeles.ipynb`](notebooks/comparaison_5_modeles.ipynb) compare, dans les mêmes conditions (mêmes jeux par patient, mêmes variables, poids de classe, seuil choisi sur la validation, test utilisé une seule fois) :
régression logistique, SVM linéaire, arbre de décision, Random Forest et Gradient-Boosted Trees.
Analyse complémentaire : [`notebooks/analyse_horizon_readmission.ipynb`](notebooks/analyse_horizon_readmission.ipynb) compare, avec le même Random Forest, la cible < 30 jours (tâche principale) et la réadmission à tout horizon.
Les notebooks tournent sur le cluster (JupyterLab, profil `notebook`) :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\lancer_notebook.ps1   # puis http://localhost:8888
```

## 8. Livrable 4 — Inférence en temps réel et analyse prescriptive

**Objectif.** Chaque sortie d'hôpital publiée dans Kafka reçoit en temps réel une probabilité de réadmission à moins de 30 jours, un niveau de risque et une action. Le projet couvre ainsi les quatre types d'analyse : descriptive (L2), diagnostique (analyse des erreurs), prédictive (L3) et **prescriptive** (L4).

```
producer → Kafka → inference_streaming.py (modèle pointé par LATEST)
         → predictions_lot → trigger → predictions → Grafana
```

| Partie | Contenu | Référence |
|---|---|---|
| A | Job d'inférence Spark, scripts et tests | [docs/livrable4_inference.md](docs/livrable4_inference.md), [tests/README.md](tests/README.md) |
| B | Tables, trigger et vues PostgreSQL | [init_livrable4.sql](infra/postgres/init_livrable4.sql), [queries_livrable4.sql](infra/postgres/queries_livrable4.sql) |
| C | Tableau de bord Grafana | [dashboard_predictions.json](infra/grafana/dashboard_predictions.json) |
| D | Modèle v2 et niveaux de risque | [docs/livrable4_modele_v2.md](docs/livrable4_modele_v2.md) |

Le job relit `LATEST` à chaque micro-lot : le passage de `v1` à `v2` se fait sans redémarrage. La colonne `readmitted` est renommée `readmitted_reel` et n'est **jamais** soumise au modèle ; les seuils et actions sont lus dans `metadata.json` (valeurs par défaut pour `v1`).

### 8.1 Lancement

```powershell
powershell -ExecutionPolicy Bypass -File scripts\demo_livrable4.ps1      # options : -Evenements 1000 -Debut 50000 -Debit 5
```

Le script démarre le cluster, PostgreSQL et Grafana, applique `init_livrable4.sql` (relançable), lance l'archivage et l'inférence (1 executor chacun), publie les sorties d'hôpital puis affiche les contrôles (doublons, version du modèle, niveaux, latence, performance en direct). Le modèle `v2` doit être présent dans HDFS (`scripts\lancer_modele_v2.ps1`, ≈ 20 min, une seule fois).

Tableau de bord : http://localhost:3000 (admin / admin), « Réadmissions — suivi en temps réel ». Journal du job : `docker exec spark-master tail -f /tmp/inference.log`.

Pour montrer le tableau de bord **en direct** (chiffres qui changent toutes les 10 s), on laisse ensuite le producteur publier en continu, en arrière-plan :

```powershell
powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1             # 2 événements / s, reprend après les lignes déjà notées
powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1 -Arreter    # arrêt
```

Le tableau de bord se lit de haut en bas : ① chiffres clés (dont le modèle utilisé), ② répartition des niveaux, ③ patients à appeler en priorité avec l'action, puis la vérification du modèle avec la vraie réadmission du dataset : ④ taux réel de réadmission par niveau, ⑤ matrice de confusion, ⑥ exactitude, précision, rappel et F1.

### 8.2 Modèle v2 et niveaux de risque

Le modèle `v2` est réglé par `CrossValidator` (3 plis **par patient**, critère AUC-PR) : 150 arbres, profondeur 10, 1 séjour minimum par feuille. Détail : [docs/livrable4_modele_v2.md](docs/livrable4_modele_v2.md).

| Modèle (test, 19 541 séjours) | Seuil | Précision | Rappel | F1 | Exactitude | AUC-ROC | AUC-PR |
|---|---|---|---|---|---|---|---|
| `v1` (L3, grille sur la validation : 150 / 14 / 5) | 0,475 | 0,186 | 0,550 | 0,279 | 0,672 | 0,666 | 0,215 |
| **`v2` (L4, validation croisée par patient : 150 / 10 / 1)** | **0,501** | **0,190** | **0,539** | **0,281** | **0,682** | **0,662** | **0,207** |

Les écarts (± 0,01) sont de l'ordre de l'écart-type de la validation croisée : `v2` n'est pas plus performant, mais il est réglé par une méthode plus rigoureuse, plus léger (profondeur 10) et il porte les niveaux de risque.


| Niveau | Règle sur `p1` (v2) | Action recommandée | Réadmis réels (test) |
|---|---|---|---|
| faible | p1 < 0,5014 | Suivi standard | 7,9 % |
| moyen | 0,5014 ≤ p1 < 0,5723 | Appel de suivi dans les 30 jours | 16,0 % |
| élevé | p1 ≥ 0,5723 (10 % les plus à risque) | Appel de suivi sous 7 jours + consultation de contrôle | 25,0 % |

> Avec un HDFS qui ne contient que `v1`, le job applique le seuil de `v1` (0,4746) et un `seuil_eleve` provisoire de 0,60 : les niveaux ne sont alors pas ceux ci-dessus. La démonstration finale utilise `v2`.

### 8.3 Résultats de l'exécution sur le cluster

#### Exécution finale avec le modèle `v2` (17/12/2026)

`scripts\demo_livrable4.ps1` : 1 000 sorties d'hôpital (lignes 50 000 à 50 999 du CSV) publiées à 5 événements / s pendant que l'archivage et l'inférence tournent en même temps (1 executor chacun).

| Mesure | Valeur |
|---|---|
| Modèle chargé par le job | **`v2`** (`seuil_moyen` = 0,5014, `seuil_eleve` = 0,5723) |
| Prédictions stockées / séjours distincts / doublons | **1 000 / 1 000 / 0** |
| Répartition des niveaux | faible 686 (68,6 %) · moyen 196 (19,6 %) · **élevé 118 (11,8 %)** |
| Latence moyenne Kafka → PostgreSQL | **14,6 s** (micro-lots de 20 s) |
| Précision / rappel / F1 en direct | **0,19 / 0,54 / 0,29** |
| Matrice de confusion en direct | VP 61 · FN 52 · FP 253 · VN 634 |
| Exactitude en direct | 0,70 (un modèle qui répond toujours « non » : 0,89) |
| Réadmis réels par niveau | faible **7,6 %** · moyen **13,3 %** · élevé **29,7 %** |

Lecture :
- **11,8 % de séjours « élevé »** : proche des 10 % attendus, puisque `seuil_eleve` est le quantile 90 % des probabilités de la validation.
- **Précision, rappel et F1 en direct ≈ ceux du test** du modèle `v2` (0,190 / 0,539 / 0,281) : le modèle se comporte en flux comme sur le jeu de test. Ces mesures restent indicatives : les lignes rejouées sont des séjours historiques, dont certains patients faisaient partie de l'entraînement.
- **Exactitude 0,70 < 0,89 du modèle « toujours non »** : avec 11 % de réadmis, répondre toujours « non » donne une meilleure exactitude mais ne détecte personne. C'est pour cela que le modèle est jugé sur le rappel, la précision et le F1.
- **Les niveaux sont utiles** : les patients « élevé » sont réadmis environ 4 fois plus souvent que les « faible » (29,7 % contre 7,6 %).
- **Latence ≈ 15 s** : elle vient surtout de l'attente du micro-lot suivant (trigger de 20 s), pas du calcul.

#### Captures

| ![](docs/captures/40_l4_dashboard_vue_generale.png) | ![](docs/captures/41_l4_patients_a_suivre.png) |
|---|---|
| **L4 · Dashboard Grafana** en direct (flux continu, 120 prédictions / minute) : chiffres clés et modèle utilisé, niveaux, patients à suivre, vérification du modèle. | **L4 · Patients à suivre** : séjours à risque élevé, triés par probabilité, avec l'action recommandée. |
| ![](docs/captures/42_l4_verification_modele.png) | ![](docs/captures/4a_spark_ui_inference.png) |
| **L4 · Vérification du modèle** : taux réel de réadmission par niveau, matrice de confusion, exactitude, précision, rappel et F1. | **L4 · Spark** : l'archivage et l'inférence tournent en même temps, 1 executor chacun. |
| ![](docs/captures/4a_hdfs_modeles_v2.png) | ![](docs/captures/4a_checkpoint_inference.png) |
| **L4 · HDFS** : modèles `v1` et `v2`, `LATEST` pointe vers `v2`. | **L4 · Checkpoint** de l'inférence dans HDFS (reprise sans perte ni doublon). |

#### Validation de la chaîne (17/12/2026, modèle `v1`)

Premiers tests de bout en bout, faits avant le passage à `v2` (seuil 0,474612) :

| Mesure | Valeur |
|---|---|
| Événements publiés | 1 000 (`START_ROW=50000`), puis les mêmes 1 000 en rejeu |
| Micro-lots | 4 lots à la 1re passe, 2 lots au rejeu (trigger 20 s) |
| Prédictions finales | **1 000** lignes, **1 000** `encounter_id` distincts |
| `predictions_lot` après exécution | **0** ligne (le trigger déverse vers `predictions`) |
| Doublons après rejeu des 1 000 événements | **0** (2 000 calculées, toujours 1 000 stockées) |
| Répartition des niveaux | faible 675 (67,5 %), moyen 275 (27,5 %), eleve 50 (5,0 %) |
| Cohérence `prediction = p1 >= seuil` | **0** incohérence |
| Checkpoint | `/checkpoints/inference` écrit (reprise sans perte) |
| Latence / F1 en direct | non mesurés sur ce jeu (voir le test local dans [docs/livrable4_inference.md](docs/livrable4_inference.md)) |

La résilience du livrable 4 est décrite dans [docs/tests_resilience.md](docs/tests_resilience.md).

### 8.4 Orchestration avec Airflow

Apache Airflow enchaîne la chaîne batch dans l'ordre et la planifie chaque mois : préparation des données (L2), puis découpage par patient et ré-entraînement du modèle (L3-L4). Chaque exécution produit une nouvelle version `vN` et met à jour `LATEST` ; l'inférence en streaming la charge sans redémarrage. Détails : [docs/orchestration_airflow.md](docs/orchestration_airflow.md).

```
attendre_hdfs → qualite → preparation ─┬→ indicateurs → export_postgres
                                       └→ ml_decoupage → ml_modele_final → modele_actif
```

```powershell
powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1 -Executer   # Airflow sur http://localhost:8089 (admin / admin) + lancement du DAG
```

---

## 9. Documentation

| Document | Contenu |
|---|---|
| [docs/donnees.md](docs/donnees.md) | Provenance, schéma, cible et qualité du dataset |
| [docs/choix_techniques.md](docs/choix_techniques.md) | Justification des choix (Kafka, HDFS, Spark, Parquet, Docker) |
| [docs/runbook.md](docs/runbook.md) | Pannes probables : symptôme, diagnostic, résolution |
| [docs/verification_output_livrable1.md](docs/verification_output_livrable1.md) | Rapport de vérification PySpark des données archivées (L1) |
| [docs/verification_livrable1.txt](docs/verification_livrable1.txt) | Vérification en ligne de commande de la chaîne (L1) |
| [batch/README.md](batch/README.md) | Jobs batch du livrable 2 |
| [docs/livrable4_modele_v2.md](docs/livrable4_modele_v2.md) | Modèle v2 : validation croisée par patient et niveaux de risque |
| [docs/livrable4_inference.md](docs/livrable4_inference.md) | Job d'inférence streaming et contrat PostgreSQL (partie A) |
| [docs/tests_resilience.md](docs/tests_resilience.md) | Tests de résilience HDFS / Kafka (L1) |
| [tests/README.md](tests/README.md) | Suite de tests automatisés (rapides + intégration PySpark) |
| [docs/orchestration_airflow.md](docs/orchestration_airflow.md) | Orchestration Airflow : DAG de la chaîne batch et ré-entraînement mensuel |
| [docs/rapport_final.pdf](docs/rapport_final.pdf) | **Rapport final** (16 pages) : cas métier, architecture, ML, streaming, contributions et bilan |

---

## 10. Organisation du dépôt

```
├── docker-compose.yml        # cluster complet, versions fixées
├── .env.example              # paramètres (copier en .env)
├── infra/
│   ├── hadoop/               # core-site.xml, hdfs-site.xml (réplication 2)
│   ├── spark/                # Dockerfile Spark + spark-defaults.conf (connecteur Kafka, driver PostgreSQL)
│   ├── jupyter/              # image JupyterLab basée sur l'image Spark du cluster
│   ├── postgres/             # init.sql (indicateurs), init_livrable4.sql (prédictions, trigger, vues), requêtes de contrôle
│   ├── prometheus/           # configuration Prometheus (supervision)
│   └── grafana/              # tableau de bord Grafana + provisioning
├── ingestion/                # producteur Kafka, schéma des événements, consumer de la DLQ
├── streaming/                # jobs Structured Streaming : archivage (job A) et inférence (job C)
├── batch/                    # analyse batch : préparation, indicateurs, export PostgreSQL (L2) ; ML (L3)
├── orchestration/dags/       # DAG Airflow : chaîne batch et ré-entraînement mensuel
├── dashboard/                # dashboard Grafana du L4 : voir infra/grafana/dashboard_predictions.json
├── notebooks/                # notebooks ML : comparaison des 5 algorithmes, analyse de l'horizon (JupyterLab)
├── scripts/                  # téléchargement, démos L1 à L4, modèle v2, flux continu, Airflow, healthcheck
├── tests/                    # tests automatisés : contrats, schéma, docs, intégration PySpark
├── data/                     # dataset (non versionné)
└── docs/                     # architecture (TikZ, PDF, PNG), données, choix techniques, runbook, journaux, captures
```

---

## 11. Équipe et contributions

| Étudiant | Livrable 1 | Livrable 2 | Livrable 3 | Livrable 4 |
|---|---|---|---|---|
| BENRBIB Aymen | Cluster Docker et couche d'ingestion (Kafka → HDFS) | Fiabilité du streaming, préparation des données, script de démo | Découpage par patient, préparation commune des variables, références simples et régression logistique | Modèle v2 (`CrossValidator` par patient, niveaux de risque), notebooks de comparaison, image Jupyter, flux continu du tableau de bord, orchestration Airflow ; intégration des PR |
| AMIRACHE Zaid | Vérification du pipeline PySpark, supervision Prometheus / Grafana, monitoring DLQ | Indicateurs Spark SQL, export vers PostgreSQL | Random Forest et Gradient-Boosted Trees, comparaison des trois techniques, compromis selon le seuil, analyse des faux positifs / faux négatifs | Job d'inférence et scripts, intégration des parties B/C, tests `tests/`, healthcheck, CI, vérification cluster (§ 8.3), documentation des § 8 / § 12 |
| ZIANE Marya | Tests de résilience (reprise sur checkpoint Spark, panne d'un DataNode) | Rapport de qualité des données, rapport de résilience complet | Modèle final `v1` versionné, test d'inférence sur événements bruts, clôture du livrable | Dashboard Grafana des prédictions, figure d'architecture, documentation du L4 |
| KARAM Ines | Choix techniques, fiabilité de l'ingestion (DLQ, healthcheck, runbook) | Base PostgreSQL (`init.sql`, requêtes de contrôle `queries.sql`), documentation du livrable 2 | Tuning du Random Forest, script de démo du livrable 3 | Tables, trigger et vues PostgreSQL du L4, démo et protocole de résilience |

*Répartition des commits (hors fusions) : Aymen 51, Zaid 25, Ines 21, Marya 10.*

---

## 12. Tests automatisés

Une suite `pytest` verrouille les contrats qui étaient jusqu'ici vérifiés à la main : fuite entre les jeux, cohérence `prediction` / seuil, schéma des événements, metadata du modèle, contrat PostgreSQL du livrable 4 et liens de documentation. Détails : [tests/README.md](tests/README.md).

**Démarrage rapide** (depuis la racine du dépôt) :

```powershell
python -m pip install -r tests\requirements.txt                 # pytest uniquement
python -m pytest -m "not integration"                           # ~1 s, sans Spark / Docker / Kafka
python -m pip install -r tests\requirements-integration.txt     # facultatif : pyspark 4.1.3 + numpy
python -m pytest                                                # ajoute les tests PySpark locaux (Java 17)
```

| Fichier | Ce qui est testé |
|---|---|
| `tests/test_schema.py` | `?` / vide / `NA` → `null`, typage des entiers, clé `patient_nbr`, parité producteur ↔ `evenements.py` |
| `tests/test_split.py` | seuils 70 / 80, hachage `xxhash64` par patient, absence de découpage aléatoire |
| `tests/test_modele.py` | `metadata.json` (seuil, niveaux, actions), `prediction = p1 >= seuil`, colonnes exactes du contrat d'inférence |
| `tests/test_contrat_l4.py` | présence de `init_livrable4.sql`, colonnes `predictions_lot`, trigger anti-doublon, captures `4a_*` |
| `tests/test_docs.py` | liens locaux du README, état réel des livrables 3 et 4 |
| `tests/test_integration.py` | `seau_patient` sans fuite, pipeline ML sur jeu synthétique, `predire()` (seuils, niveaux, `readmitted` renommée) |
| `tests/test_airflow.py` | DAG `pipeline_batch_readmission` : jobs existants et ordre des tâches, service `airflow` dans le profil `orchestration` |

Les tests d'intégration utilisent un Spark `local[2]` et de petits jeux synthétiques : aucun HDFS, Kafka ou PostgreSQL n'est nécessaire. Sans PySpark installé, ils sont **ignorés** (`importorskip`), pas comptés comme des échecs.

Les captures `4a_*` du job d'inférence sur le cluster et le contrat SQL `init_livrable4.sql` sont livrés et testés normalement (plus aucun test marqué `xfail`).

**CI :** `.github/workflows/tests.yml` lance les tests rapides à chaque *push* / *pull request* ; les tests d'intégration PySpark sont exécutables à la demande (*workflow_dispatch*, Java 17).
