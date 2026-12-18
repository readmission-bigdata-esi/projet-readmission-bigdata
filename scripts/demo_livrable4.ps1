# Pré-requis : pour la démonstration v2, lancer d'abord scripts/lancer_modele_v2.ps1.
# Le job d'inférence charge ensuite la version pointée par /models/readmission/LATEST.
$ErrorActionPreference = "Stop"

function Invoke-Checked {
    param(
        [Parameter(Mandatory = $true)][string]$Etape,
        [Parameter(Mandatory = $true)][scriptblock]$Commande
    )

    Write-Host "`n=== $Etape ===" -ForegroundColor Cyan
    & $Commande
    if ($LASTEXITCODE -ne 0) {
        throw "Échec de l'étape : $Etape (code $LASTEXITCODE)."
    }
}

Invoke-Checked "1. Démarrage de HDFS, Kafka et Spark" {
    docker compose up -d namenode datanode1 datanode2 kafka spark-master spark-worker-1 spark-worker-2
}
Invoke-Checked "2. Démarrage de PostgreSQL" {
    docker compose --profile restitution up -d postgres
}
Invoke-Checked "3. Attente de la sortie du safe mode HDFS" {
    docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait
}

Invoke-Checked "4. Création des topics Kafka" {
    docker compose run --rm kafka-init
}

Write-Host "`n=== 5. Initialisation du contrat PostgreSQL Livrable 4 ===" -ForegroundColor Cyan
docker exec postgres sh -lc 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -f /docker-entrypoint-initdb.d/02_init_livrable4.sql'
if ($LASTEXITCODE -ne 0) {
    throw "Échec de l'initialisation PostgreSQL (code $LASTEXITCODE)."
}

Invoke-Checked "6. Démarrage de l'archivage Kafka vers HDFS" {
    powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "start_archive.ps1")
}
Invoke-Checked "7. Démarrage de l'inférence" {
    powershell -ExecutionPolicy Bypass -File (Join-Path $PSScriptRoot "start_inference.ps1")
}
Invoke-Checked "8. Démarrage de la supervision Grafana" {
    docker compose --profile monitoring up -d grafana
}

Invoke-Checked "9. Vérification des prédictions et niveaux de risque" {
    docker exec postgres sh -lc 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -c "SELECT COUNT(*) AS total, COUNT(DISTINCT encounter_id) AS distincts FROM predictions; SELECT * FROM v_niveaux;"'
}

Write-Host "`nLivrable 4 prêt. Envoyez des événements avec le producteur pour alimenter predictions." -ForegroundColor Green