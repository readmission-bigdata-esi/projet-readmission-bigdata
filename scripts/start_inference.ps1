# Livrable 4 - lance le job Spark Structured Streaming d'inference Kafka -> modele -> PostgreSQL
# sur le cluster (en arriere-plan), puis affiche le debut de son journal.
# Prerequis : modele dans HDFS (/models/readmission/LATEST) et tables du livrable 4 dans PostgreSQL
# (infra/postgres/init_livrable4.sql, partie B).
# Usage : powershell -ExecutionPolicy Bypass -File scripts\start_inference.ps1
$running = docker exec spark-master bash -c "grep -l 'inference_streamin[g].py' /proc/[0-9]*/cmdline 2>/dev/null | head -n 1"
if ($running) { Write-Host "Le job d'inference tourne deja ($running)." -ForegroundColor Yellow; exit 0 }
# Au demarrage du cluster, le NameNode reste quelques secondes en "safe mode" (lecture seule) :
# un job lance trop tot echoue (SafeModeException). On attend donc sa sortie.
Write-Host "Attente de la sortie du safe mode HDFS..."
docker exec namenode hdfs dfsadmin -safemode wait | Out-Null
# Le modele doit exister (batch/ml_modele_final.py)
$version = docker exec namenode hdfs dfs -cat /models/readmission/LATEST 2>$null
if (-not $version) { Write-Host "Modele absent (/models/readmission/LATEST) : lancer d'abord batch/ml_modele_final.py." -ForegroundColor Red; exit 1 }
Write-Host "Modele utilise : $($version.Trim())"
# Les tables du livrable 4 doivent exister dans PostgreSQL (partie B)
$table = "SELECT to_regclass('predictions_lot');" | docker exec -i postgres sh -c 'psql -tA -U $POSTGRES_USER -d $POSTGRES_DB' 2>$null
if (-not "$table".Trim()) {
  Write-Host "Table predictions_lot absente : appliquer infra/postgres/init_livrable4.sql" -ForegroundColor Red
  Write-Host "  (PostgreSQL demarre ? docker compose --profile restitution up -d postgres)"
  exit 1
}
# spark.cores.max=2 : 2 executors (1 coeur chacun), l'archivage (1 coeur) tourne en meme temps.
# Le driver PostgreSQL et le connecteur Kafka viennent de spark-defaults.conf (spark.jars.packages).
docker exec -d spark-master bash -c "/opt/spark/bin/spark-submit --name inference-readmission --conf spark.cores.max=2 --py-files /opt/app/streaming/evenements.py /opt/app/streaming/inference_streaming.py > /tmp/inference.log 2>&1"
Write-Host "Job soumis. Attente du demarrage (chargement du modele)..."
for ($i = 0; $i -lt 24; $i++) {
  Start-Sleep 5
  $log = docker exec spark-master bash -c "cat /tmp/inference.log 2>/dev/null"
  if ("$log" -match "Inf.rence d.marr|batch \d+|Exception|Error|command not found") { break }
}
Write-Host "--- Journal du job (dernieres lignes) ---" -ForegroundColor Cyan
docker exec spark-master bash -c "grep -vE '^\s*$|WARN NativeCodeLoader|resolving|downloading|found org|:: ' /tmp/inference.log | tail -n 15"
Write-Host "Suivi : docker exec spark-master tail -f /tmp/inference.log"
Write-Host "        http://localhost:8080 (applications) et http://localhost:4040 (Structured Streaming, requete 'inference')"
Write-Host "Arret : powershell -ExecutionPolicy Bypass -File scripts\stop_inference.ps1"
