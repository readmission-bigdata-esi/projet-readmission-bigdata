# Notebooks ML exécutés sur le cluster Spark du projet :
#  - comparaison_5_modeles.ipynb      : Random Forest, GBT, régression logistique, SVM linéaire, arbre de décision
#  - analyse_horizon_readmission.ipynb : analyse complémentaire < 30 jours vs tout horizon
# Lancement (depuis la racine du projet) : powershell -ExecutionPolicy Bypass -File scripts\lancer_notebook.ps1

$ErrorActionPreference = "Stop"
$NOTEBOOKS = @("comparaison_5_modeles.ipynb", "analyse_horizon_readmission.ipynb")

Write-Host "`n=== 1. Démarrage de HDFS et Spark ===" -ForegroundColor Cyan
docker compose up -d namenode datanode1 datanode2 spark-master spark-worker-1 spark-worker-2
docker exec namenode /opt/hadoop/bin/hdfs dfsadmin -safemode wait

Write-Host "`n=== 2. Vérification des jeux train / validation / test dans HDFS ===" -ForegroundColor Cyan
docker exec namenode /opt/hadoop/bin/hdfs dfs -test -d /data/ml/test
if ($LASTEXITCODE -ne 0) {
    docker exec namenode /opt/hadoop/bin/hdfs dfs -test -d /data/clean/readmission
    if ($LASTEXITCODE -ne 0) {
        Write-Host "Données nettoyées absentes : lancement de preparation.py" -ForegroundColor Yellow
        docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/preparation.py
    }
    Write-Host "Jeux ML absents : lancement de ml_decoupage.py" -ForegroundColor Yellow
    docker exec spark-master /opt/spark/bin/spark-submit /opt/app/batch/ml_decoupage.py
}

Write-Host "`n=== 3. Démarrage de JupyterLab (image construite au premier lancement) ===" -ForegroundColor Cyan
docker compose --profile notebook up -d --build jupyter
$pret = $false
for ($i = 0; $i -lt 60 -and -not $pret; $i++) {
    # 127.0.0.1 et non localhost : sous Windows, localhost essaie d'abord IPv6 (::1), non publié par Docker
    try { Invoke-WebRequest -UseBasicParsing http://127.0.0.1:8888/api -TimeoutSec 5 | Out-Null; $pret = $true }
    catch { Start-Sleep -Seconds 2 }
}
if (-not $pret) {
    Write-Host "--- Journal de JupyterLab ---" -ForegroundColor Yellow
    docker logs jupyter --tail 40
    throw "JupyterLab ne répond pas (voir le journal ci-dessus)"
}

Write-Host "Suivi des calculs : http://localhost:4041 (Spark UI) et http://localhost:8080 (master)"
foreach ($nb in $NOTEBOOKS) {
    Write-Host "`n=== 4. Exécution de $nb sur le cluster (5 à 10 minutes) ===" -ForegroundColor Cyan
    docker exec jupyter jupyter nbconvert --to notebook --execute --inplace `
        --ExecutePreprocessor.timeout=3600 "/opt/app/notebooks/$nb"
    if ($LASTEXITCODE -ne 0) { throw "Échec de l'exécution de $nb" }
}

Write-Host "`n=== Terminé ===" -ForegroundColor Green
Write-Host "Résultats enregistrés dans le dossier notebooks\"
Write-Host "Ouvrir : http://127.0.0.1:8888/lab"
