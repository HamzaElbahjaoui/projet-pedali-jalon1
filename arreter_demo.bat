@echo off
chcp 65001 >nul
cd /d "%~dp0"
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh stop
docker stop dashboard jupyter spark-worker-1 spark-worker-2 spark-master minio kafka
pause
