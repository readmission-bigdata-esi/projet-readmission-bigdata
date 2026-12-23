# Livrable 4 — Partie A : job d'inférence en streaming

**Fichiers :** `streaming/inference_streaming.py`, `streaming/evenements.py` (schéma + parsing partagés, copiés de
`archive_to_hdfs.py` qui reste inchangé), `scripts/start_inference.ps1` / `.sh`, `scripts/stop_inference.ps1`.

## Principe

Le job `streaming/inference_streaming.py` (Spark Structured Streaming) lit le topic `hospital-discharges`
avec le même schéma que l'archivage. Au démarrage, il charge le modèle pointé par
`/models/readmission/LATEST` : un `PipelineModel` qui contient toute la préparation, appliqué directement
aux événements bruts. Pour chaque sortie d'hôpital, il calcule `p1` (probabilité de réadmission < 30 jours),
`prediction` (`p1 ≥ seuil`), le **niveau de risque** (faible / moyen / eleve) et l'**action recommandée**
lus dans `metadata.json`. Toutes les 20 s, le micro-lot est écrit en JDBC dans `predictions_lot` ; un
trigger PostgreSQL le recopie dans `predictions` sans doublon. Le checkpoint HDFS
(`/checkpoints/inference`) permet de reprendre après un arrêt sans perte, et un micro-lot rejoué ne crée
aucun doublon. `LATEST` est relu à chaque micro-lot : le passage de v1 à v2 se fait sans redémarrer le job.
La colonne `readmitted` n'est jamais donnée au modèle. Elle est renommée `readmitted_reel` et ne sert qu'au
suivi de la performance en direct. Le job utilise 2 cœurs (`spark.cores.max=2`) et tourne en même temps que
l'archivage.

## Lancement

```powershell
docker compose up -d namenode datanode1 datanode2 kafka spark-master spark-worker-1 spark-worker-2
docker compose --profile restitution up -d postgres
# tables du contrat (fourni dans le dépôt)
docker exec -i postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB' < infra/postgres/init_livrable4.sql
powershell -ExecutionPolicy Bypass -File scripts\start_archive.ps1      # facultatif, en parallèle
powershell -ExecutionPolicy Bypass -File scripts\start_inference.ps1
docker exec spark-master tail -f /tmp/inference.log                    # micro-lots en direct
```

Le premier lancement part de `latest` : seules les sorties publiées **après** le démarrage sont notées
(variable `STARTING_OFFSETS=earliest` pour tout le topic). Ensuite, le job reprend toujours au checkpoint.
Arrêt propre : `scripts\stop_inference.ps1` (SIGTERM au driver, la requête s'arrête puis la session).

## Test : 1 000 événements ⇒ 1 000 lignes

```powershell
# 1. noter le nombre de lignes avant
docker exec postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB -c "SELECT count(*) FROM predictions"'
# 2. envoyer 1 000 événements (à partir d'une ligne encore jamais envoyée)
docker compose --profile ingestion run --rm -e MAX_EVENTS=1000 -e START_ROW=50000 -e EVENTS_PER_SECOND=50 producer
# 3. après ~40 s, dans psql :
docker exec -it postgres sh -c 'psql -U $POSTGRES_USER -d $POSTGRES_DB'
```

```sql
-- +1 000 lignes et aucun doublon
SELECT count(*) AS lignes, count(DISTINCT encounter_id) AS sejours FROM predictions;
-- prediction cohérente avec le seuil exact de v1 (metadata.json : 0,474612) : doit donner 0
SELECT count(*) AS incoherents FROM predictions
WHERE version_modele = 'v1' AND prediction <> (p1 >= 0.4746)::int;
-- répartition des niveaux (capture)
SELECT count(*), niveau_risque FROM predictions GROUP BY 2;
-- la table de lot reste vide (le trigger renvoie NULL)
SELECT count(*) FROM predictions_lot;
```

Les encounter_id du dataset sont uniques. Si des lignes déjà notées sont renvoyées, le trigger les ignore :
le compte n'augmente que des séjours nouveaux.

## Résultats du test local

Le test a été fait hors cluster : PySpark 4.1.4 en local, PostgreSQL 16 avec les tables et le trigger du
contrat, un petit modèle entraîné avec `ml_commun.pipeline`, et une source fichiers à la place de Kafka.
Seule la lecture Kafka était remplacée ; le reste est le vrai `main()`.

| Scénario | Résultat |
|---|---|
| 1 000 événements + 1 JSON invalide | 1 000 lignes, 0 incohérence `prediction` / `p1 ≥ seuil`, `predictions_lot` vide |
| `LATEST` v1 → v2 pendant que le job tourne | rechargement au micro-lot suivant, niveau `eleve` et actions de v2 appliqués |
| 200 séjours renvoyés une 2e fois | ignorés par le trigger (`count(*) = count(DISTINCT encounter_id)`) |
| SIGTERM puis relance, micro-lot rejoué (commit supprimé) | lot rejoué, 0 doublon, 0 perte |
| Latence moyenne `horodatage_prediction − horodatage_kafka` | 3,4 s avec un trigger de 3 s (≈ trigger + quelques s avec 20 s) |

## Résultats sur le cluster (17/12/2026)

Exécution depuis `main` avec l'image Spark reconstruite et `LATEST = v1` (seuil 0,474612,
`seuil_eleve = 0,60` provisoire, lu dans `metadata.json`).

| Mesure | Valeur observée |
|---|---|
| Événements envoyés | 1 000 (`START_ROW=50000`), puis les mêmes 1 000 en rejeu |
| Micro-lots | 4 lots (154 + 399 + 399 + 48), puis 2 lots au rejeu (706 + 294) |
| `SELECT count(*), count(DISTINCT encounter_id) FROM predictions` | 1 000 / 1 000 |
| `SELECT count(*) FROM predictions_lot` | 0 |
| `SELECT count(*) ... WHERE prediction <> (p1 >= 0.474612)::int` | 0 |
| `SELECT * FROM v_niveaux` | faible 675 (67,5 %), moyen 275 (27,5 %), eleve 50 (5,0 %) |
| Après rejeu des 1 000 mêmes événements | 2 000 prédictions calculées, toujours 1 000 lignes stockées |
| Checkpoint HDFS | `/checkpoints/inference` (commits + offsets écrits) |
| Tableaux de bord Grafana | 3 présents, dont « Réadmissions — suivi en temps réel » |

## Modèle v2 appliqué au 17/12/2026

`LATEST` pointe désormais vers `v2` dans HDFS (`v1` est conservé). Le job applique le seuil 0,5014 et les seuils de risque 0,5014 / 0,5723 lus dans `metadata.json`. Sur le test, les niveaux donnent faible 67,3 % (7,9 % réadmis), moyen 21,9 % (16,0 % réadmis) et eleve 10,7 % (25,0 % réadmis). Résultats de la démonstration finale avec `v2` : README § 8.3 ; détail du modèle : [livrable4_modele_v2.md](livrable4_modele_v2.md).

## Captures du cluster (`docs/captures/4a_*.png`)

Les captures ont été réalisées pendant l'exécution documentée ci-dessus et sont
également intégrées à la section 8 du README.

1. [Spark UI — requête `inference` active](captures/4a_spark_ui_inference.png) : onglet *Structured Streaming* sur le port 4040.
2. [Journal des micro-lots](captures/4a_console_microlots.png) : sortie de `docker exec spark-master tail -n 20 /tmp/inference.log`.
3. [Résultats PostgreSQL](captures/4a_niveaux_postgres.png) : répartition issue de `SELECT count(*), niveau_risque FROM predictions GROUP BY 2;`.
