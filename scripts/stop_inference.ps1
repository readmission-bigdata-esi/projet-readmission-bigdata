# Livrable 4 - arret propre du job d'inference : SIGTERM au processus Python du driver, qui stoppe
# la requete 'inference' puis la session Spark. Le checkpoint garde les offsets deja traites :
# une relance (start_inference.ps1) reprend exactement la ou le job s'est arrete.
# (seul le processus dont l'executable est python est vise : pas la JVM, pas ce shell)
# Usage : powershell -ExecutionPolicy Bypass -File scripts\stop_inference.ps1
$trouver = 'for f in /proc/[0-9]*/cmdline; do c=$(tr ''\0'' '' '' < $f 2>/dev/null); case ${c%% *} in *python*) case $c in *inference_streaming.py*) echo $f | cut -d/ -f3;; esac;; esac; done'
$pids = docker exec spark-master bash -c $trouver
if (-not $pids) { Write-Host "Aucun job d'inference en cours." -ForegroundColor Yellow; exit 0 }
Write-Host "Arret du job d'inference (processus $($pids -join ', '))..."
docker exec spark-master bash -c "kill -TERM $($pids -join ' ')"
for ($i = 0; $i -lt 12; $i++) {
  Start-Sleep 5
  $reste = docker exec spark-master bash -c "grep -l 'inference_streamin[g].py' /proc/[0-9]*/cmdline 2>/dev/null"
  if (-not $reste) { Write-Host "Job d'inference arrete." -ForegroundColor Green; exit 0 }
}
Write-Host "Le job ne s'est pas arrete en 60 s : docker exec spark-master pkill -9 -f inference_streaming.py" -ForegroundColor Red
exit 1
