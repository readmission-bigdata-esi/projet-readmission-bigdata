$ErrorActionPreference = "Stop"

Write-Host "`n=== 1. Démarrage des services ===" -ForegroundColor Cyan
docker compose up -d namenode datanode1 datanode2 kafka spark-master spark-worker-1 spark-worker-2
docker compose --profile restitution up -d postgres

Write-Host "`n=== 2. Attente de HDFS ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait

Write-Host "`n=== 3. Initialisation PostgreSQL Livrable 4 ===" -ForegroundColor Cyan
Get-Content -Raw infra/postgres/init_livrable4.sql |Write-Host "`n=== 4. Archivage et inférence ===" -ForegroundColor Cyan
powershell -ExecutionPolicy Bypass -File scripts/start_archive.ps1
powershell -ExecutionPolicy Bypass -File scripts/start_inference.ps1
    docker exec -i postgres psql -U readmission -d readmission

Write-Host "`n=== 4. Inférence : à activer après livraison de Zaid ===" -ForegroundColor Yellow
# powershell -ExecutionPolicy Bypass -File scripts/start_archive.ps1
# powershell -ExecutionPolicy Bypass -File scripts/start_inference.ps1

Write-Host "`n=== 5. Vérification PostgreSQL ===" -ForegroundColor Cyan
docker exec postgres psql -U readmission -d readmission -c `
"SELECT COUNT(*) AS total, COUNT(DISTINCT encounter_id) AS distincts FROM predictions;"

docker exec postgres psql -U readmission -d readmission -c `
"SELECT * FROM v_niveaux;"