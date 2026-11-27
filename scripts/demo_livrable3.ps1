# Démonstration automatique — Livrable 3 : Machine Learning

$ErrorActionPreference = "Stop"

function Lancer-JobSpark($job) {
    $existe = docker exec spark-master sh -lc "test -f /opt/app/batch/$job"
    
    if ($LASTEXITCODE -eq 0) {
        Write-Host "`n=== spark-submit batch/$job ===" -ForegroundColor Cyan
        docker exec spark-master /opt/spark/bin/spark-submit "/opt/app/batch/$job"
    }
    else {
        Write-Host "Job absent, ignoré : batch/$job" -ForegroundColor Yellow
    }
}

Write-Host "`n=== 1. Démarrage des services ===" -ForegroundColor Cyan
docker compose up -d namenode datanode1 datanode2 kafka spark-master spark-worker-1 spark-worker-2
docker compose --profile restitution up -d postgres

# Au démarrage, HDFS reste quelques secondes en lecture seule (safe mode) : on attend sa sortie.
Write-Host "Attente de la sortie du safe mode HDFS..."
docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait

Write-Host "`n=== 2. Vérification des données nettoyées ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfs -test -d /data/clean/readmission

if ($LASTEXITCODE -ne 0) {
    Write-Host "Données nettoyées absentes : lancement de preparation.py" -ForegroundColor Yellow
    Lancer-JobSpark "preparation.py"
}

Write-Host "`n=== 3. Jobs Machine Learning ===" -ForegroundColor Cyan

# Chaque job utilise le résultat du précédent.
Lancer-JobSpark "ml_decoupage.py"
Lancer-JobSpark "ml_reference.py"
Lancer-JobSpark "ml_comparaison.py"
Lancer-JobSpark "ml_tuning_rf.py"
Lancer-JobSpark "ml_modele_final.py"
Lancer-JobSpark "ml_erreurs.py"

Write-Host "`n=== 4. Résultats HDFS ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfs -ls /data/ml/resultats
docker exec namenode /opt/hadoop/bin/hdfs dfs -ls /models/readmission

Write-Host "`n=== Démonstration Livrable 3 terminée ===" -ForegroundColor Green
