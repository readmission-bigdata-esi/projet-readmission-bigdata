# Livrable 4 - flux continu pour le tableau de bord : le producteur publie des sorties d'hôpital
# sans s'arrêter, en arrière-plan, et Grafana se met à jour toutes les 10 s.
# À lancer après scripts\demo_livrable4.ps1 (archivage et inférence déjà démarrés).
#   Démarrer : powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1
#   Arrêter  : powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1 -Arreter

param(
    [int]$Debit = 2,        # événements par seconde (2 / s : environ 120 prédictions par minute)
    [switch]$Arreter
)

$nom = "producer-continu"

if ($Arreter) {
    docker stop $nom | Out-Null
    Write-Host "Flux continu arrêté."
    return
}

# Reprise après les lignes déjà notées : la démo commence à la ligne 50000 du CSV et la table
# predictions ignore les séjours déjà vus (ON CONFLICT DO NOTHING), donc on repart plus loin.
$dejaNotes = [int](docker exec postgres psql -U readmission -d readmission -tAc "SELECT COUNT(*) FROM predictions;")
$debut = 50000 + $dejaNotes

docker rm -f $nom 2>$null | Out-Null
docker compose --profile ingestion run -d --name $nom -e MAX_EVENTS=0 -e START_ROW=$debut -e EVENTS_PER_SECOND=$Debit producer | Out-Null

Write-Host "Flux continu démarré : ligne $debut du CSV, $Debit événements / s (environ $([int](50000 / $Debit / 3600)) h de données)."
Write-Host "Tableau de bord : http://localhost:3000 - « Réadmissions — suivi en temps réel »"
Write-Host "Arrêt : powershell -ExecutionPolicy Bypass -File scripts\flux_continu.ps1 -Arreter"
