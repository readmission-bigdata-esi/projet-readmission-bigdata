# Livrable 4 - démonstration complète : Kafka -> inférence Spark (modèle LATEST) -> PostgreSQL -> Grafana
# Lancement (depuis la racine du projet) : powershell -ExecutionPolicy Bypass -File scripts\demo_livrable4.ps1
# Paramètres facultatifs : -Evenements 1000 -Debut 50000 -Debit 5

param(
    [int]$Evenements = 1000,   # nombre de sorties d'hôpital publiées
    [int]$Debut = 50000,       # première ligne du CSV rejouée
    [int]$Debit = 5            # événements par seconde
)

$ErrorActionPreference = "Stop"

Write-Host "`n=== 1. Démarrage des services ===" -ForegroundColor Cyan
docker compose up -d namenode datanode1 datanode2 kafka kafka-init spark-master spark-worker-1 spark-worker-2
docker compose --profile restitution up -d postgres
docker compose --profile monitoring up -d grafana

Write-Host "`n=== 2. Attente de HDFS ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait
$version = (docker exec namenode /opt/hadoop/bin/hdfs dfs -cat /models/readmission/LATEST).Trim()
Write-Host "Modèle utilisé par l'inférence : LATEST -> $version"
if ($version -ne "v2") {
    Write-Host "Attention : le modèle v2 n'est pas dans ce HDFS (seuils provisoires). Lancer scripts\lancer_modele_v2.ps1." -ForegroundColor Yellow
}

Write-Host "`n=== 3. Initialisation PostgreSQL du livrable 4 (relançable) ===" -ForegroundColor Cyan
Get-Content -Raw infra/postgres/init_livrable4.sql | docker exec -i postgres psql -U readmission -d readmission

Write-Host "`n=== 4. Archivage et inférence (1 executor chacun) ===" -ForegroundColor Cyan
powershell -ExecutionPolicy Bypass -File scripts/start_archive.ps1
powershell -ExecutionPolicy Bypass -File scripts/start_inference.ps1
Start-Sleep -Seconds 30

Write-Host "`n=== 5. Publication de $Evenements sorties d'hôpital ($Debit / s) ===" -ForegroundColor Cyan
Write-Host "Tableau de bord en direct : http://localhost:3000 (admin / admin) - « Réadmissions — suivi en temps réel »"
docker compose --profile ingestion run --rm -e MAX_EVENTS=$Evenements -e START_ROW=$Debut -e EVENTS_PER_SECOND=$Debit producer

Write-Host "`n=== 6. Attente des derniers micro-lots (trigger 20 s) ===" -ForegroundColor Cyan
Start-Sleep -Seconds 60

Write-Host "`n=== 7. Vérifications ===" -ForegroundColor Cyan
docker exec postgres psql -U readmission -d readmission -c "SELECT COUNT(*) AS total, COUNT(DISTINCT encounter_id) AS distincts, COUNT(*) - COUNT(DISTINCT encounter_id) AS doublons FROM predictions;"
docker exec postgres psql -U readmission -d readmission -c "SELECT version_modele, COUNT(*) FROM predictions GROUP BY 1;"
docker exec postgres psql -U readmission -d readmission -c "SELECT * FROM v_niveaux;"
docker exec postgres psql -U readmission -d readmission -c "SELECT * FROM v_latence;"
docker exec postgres psql -U readmission -d readmission -c "SELECT * FROM v_performance_direct;"
docker exec postgres psql -U readmission -d readmission -c "SELECT COUNT(*) AS lignes_en_attente FROM predictions_lot;"

Write-Host "`n=== Terminé ===" -ForegroundColor Green
Write-Host "Tableau de bord : http://localhost:3000 - arrêt de l'inférence : scripts\stop_inference.ps1"
