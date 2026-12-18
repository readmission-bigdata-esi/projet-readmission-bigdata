# Orchestration Airflow : démarre Airflow (profil orchestration) et lance le DAG pipeline_batch_readmission.
# À lancer depuis la racine du projet, cluster déjà démarré (HDFS, Spark, PostgreSQL) :
#   powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1             # démarrer Airflow seulement
#   powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1 -Executer   # démarrer et lancer le DAG
#   powershell -ExecutionPolicy Bypass -File scripts\lancer_airflow.ps1 -Arreter    # arrêter Airflow

param(
    [switch]$Executer,
    [switch]$Arreter
)

if ($Arreter) {
    docker compose --profile orchestration stop airflow
    return
}

Write-Host "`n=== 1. Démarrage d'Airflow (1 à 2 minutes au premier lancement) ===" -ForegroundColor Cyan
docker compose --profile orchestration up -d airflow

$pret = $false
for ($i = 0; $i -lt 60; $i++) {
    try {
        $reponse = Invoke-WebRequest -UseBasicParsing -TimeoutSec 5 http://localhost:8089/health
        if ($reponse.StatusCode -eq 200) { $pret = $true; break }
    } catch { }
    Start-Sleep -Seconds 5
}
if (-not $pret) {
    Write-Host "Airflow ne répond pas encore : docker logs airflow --tail 50" -ForegroundColor Yellow
    return
}
Write-Host "Airflow prêt : http://localhost:8089 (admin / admin)"

# Le DAG apparaît après la première lecture du dossier orchestration/dags (environ 30 s)
docker exec airflow airflow dags list-import-errors
docker exec airflow airflow dags list | Select-String "pipeline_batch_readmission"

if ($Executer) {
    Write-Host "`n=== 2. Exécution du DAG pipeline_batch_readmission ===" -ForegroundColor Cyan
    docker exec airflow airflow dags unpause pipeline_batch_readmission | Out-Null
    docker exec airflow airflow dags trigger pipeline_batch_readmission
    Write-Host "Suivi : http://localhost:8089/dags/pipeline_batch_readmission/grid"
    Write-Host "Durée : 10 à 20 minutes. Le modèle produit devient la version active (LATEST)."
}
