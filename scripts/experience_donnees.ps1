# Experience "donnees enrichies" : historique du patient + comorbidites (branche experimentation/donnees-enrichies)
# Ecrit dans des chemins separes (_v2) : les donnees et le modele de main ne sont pas touches.
# Usage : powershell -ExecutionPolicy Bypass -File scripts\experience_donnees.ps1
$ErrorActionPreference = "Continue"
Set-Location (Split-Path $PSScriptRoot -Parent)
$Log = Join-Path (Split-Path (Get-Location) -Parent) "experience_donnees_log.txt"
"=== Experience donnees enrichies - $(Get-Date -Format 'yyyy-MM-dd HH:mm:ss') ===" | Out-File $Log -Encoding utf8
$Env = @("-e", "CLEAN_PATH=hdfs://namenode:8020/data/clean/readmission_v2",
         "-e", "ML_PATH=hdfs://namenode:8020/data/ml_v2",
         "-e", "MODELS_PATH=hdfs://namenode:8020/models/readmission_v2")

function Log([string]$m) { Write-Host $m -ForegroundColor Cyan; $m | Out-File $Log -Append -Encoding utf8 }

Log "Demarrage du cluster et attente de HDFS"
docker compose up -d | Out-Null
docker exec namenode hdfs dfsadmin -safemode wait | Out-Null

foreach ($job in "preparation.py", "ml_decoupage.py", "ml_reference.py", "ml_comparaison.py", "ml_tuning_rf.py", "ml_modele_final.py", "ml_erreurs.py") {
  Log "`n===== spark-submit batch/$job (chemins _v2) ====="
  $debut = Get-Date
  $out = docker exec @Env spark-master bash -c "/opt/spark/bin/spark-submit /opt/app/batch/$job 2>/tmp/$job.err" 2>&1 | ForEach-Object { "$_" }
  $code = $LASTEXITCODE
  $out | Out-File $Log -Append -Encoding utf8
  $out | Select-Object -Last 25 | ForEach-Object { Write-Host $_ }
  Log ("-> code {0}, {1:N0} s" -f $code, ((Get-Date) - $debut).TotalSeconds)
  if ($code -ne 0) {
    Log "ECHEC de $job : fin du journal Spark"
    docker exec spark-master bash -c "tail -n 40 /tmp/$job.err" 2>&1 | ForEach-Object { "$_" } | Out-File $Log -Append -Encoding utf8
    break
  }
}
Log "`n=== Termine - $(Get-Date -Format 'HH:mm:ss') - journal : $Log ==="
