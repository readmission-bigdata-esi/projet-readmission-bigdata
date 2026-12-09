# Livrable 4 - partie modèle : réglage du Random Forest par validation croisée (plis par patient)
# puis modèle final v2 avec niveaux de risque (faible / moyen / eleve) dans metadata.json.
# Lancement (depuis la racine du projet) : powershell -ExecutionPolicy Bypass -File scripts\lancer_modele_v2.ps1
# Durée : 30 à 60 minutes (24 forêts pour la validation croisée).

$ErrorActionPreference = "Stop"

function Lancer-JobSpark($job, $journal) {
    Write-Host "`n=== spark-submit batch/$job ===" -ForegroundColor Cyan
    # Sortie du job affichée en direct et gardée dans docs/journaux/ (UTF-8, pour le README)
    # (stdout seulement : sous PowerShell 5, rediriger stderr avec 2>&1 arrête le script)
    if (Test-Path $journal) { Remove-Item $journal }
    docker exec spark-master /opt/spark/bin/spark-submit "/opt/app/batch/$job" |
        ForEach-Object { $_; Add-Content -Path $journal -Value $_ -Encoding UTF8 }
    if ($LASTEXITCODE -ne 0) { throw "Échec de $job (voir $journal)" }
}

Write-Host "`n=== 1. Démarrage de HDFS et Spark ===" -ForegroundColor Cyan
docker compose up -d namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2
docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait

# Les jobs batch ont besoin des 2 executors : un stream actif (archivage, inférence) les ralentit.
$apps = docker exec spark-master bash -c "grep -l 'archive_to_hdf[s].py\|inference_streamin[g].py' /proc/[0-9]*/cmdline 2>/dev/null"
if ($apps) { Write-Host "Attention : un job streaming tourne, le réglage sera plus lent." -ForegroundColor Yellow }

Write-Host "`n=== 2. Vérification des jeux train / validation / test ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfs -test -d /data/ml/test
if ($LASTEXITCODE -ne 0) { throw "Jeux ML absents : lancer d'abord batch/ml_decoupage.py" }

New-Item -ItemType Directory -Force -Path docs\journaux | Out-Null

Write-Host "`n=== 3. Validation croisée (8 combinaisons x 3 plis par patient) ===" -ForegroundColor Cyan
Lancer-JobSpark "ml_tuning_rf.py" "docs\journaux\ml_tuning_rf_cv.txt"

Write-Host "`n=== 4. Modèle final v2 + niveaux de risque ===" -ForegroundColor Cyan
Lancer-JobSpark "ml_modele_final.py" "docs\journaux\ml_modele_final_v2.txt"

Write-Host "`n=== 5. Vérification dans HDFS ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfs -ls /models/readmission
Write-Host "LATEST -> $(docker exec namenode /opt/hadoop/bin/hdfs dfs -cat /models/readmission/LATEST)"
$version = (docker exec namenode /opt/hadoop/bin/hdfs dfs -cat /models/readmission/LATEST).Trim()
docker exec namenode /opt/hadoop/bin/hdfs dfs -cat "/models/readmission/$version/metadata.json"

Write-Host "`n=== Terminé ===" -ForegroundColor Green
Write-Host "Journaux : docs\journaux\ml_tuning_rf_cv.txt et docs\journaux\ml_modele_final_v2.txt"
