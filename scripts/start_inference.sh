#!/usr/bin/env bash
# Livrable 4 - lance le job d'inference Kafka -> modele -> PostgreSQL sur le cluster (en arriere-plan)
# Prerequis : /models/readmission/LATEST dans HDFS et infra/postgres/init_livrable4.sql applique.
echo "Attente de la sortie du safe mode HDFS..."
docker exec namenode hdfs dfsadmin -safemode wait >/dev/null
# spark.cores.max=2 : l'archivage (1 coeur) tourne en meme temps
docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit --name inference-readmission --conf spark.cores.max=2 --py-files /opt/app/streaming/evenements.py /opt/app/streaming/inference_streaming.py > /tmp/inference.log 2>&1"
echo "Job soumis. Journal : docker exec spark-master tail -f /tmp/inference.log"
