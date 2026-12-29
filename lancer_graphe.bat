@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo Arret du flux pour liberer la memoire...
docker cp scripts jupyter:/home/jovyan/ >nul 2>&1
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh stop
echo.
echo ===== GraphFrames (PySpark) =====
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh graphe || (pause & exit /b 1)
echo.
docker start spark-master minio >nul
docker start spark-worker-1 spark-worker-2 >nul
ping -n 9 127.0.0.1 >nul
echo ===== GraphX (Scala) sur le cluster : regarde http://localhost:8080 =====
docker exec -u root spark-master mkdir -p /opt/spark/graphx
docker cp graphx\PedaliGraphX.scala spark-master:/opt/spark/graphx/ >nul 2>&1
docker exec spark-master /opt/spark/bin/spark-shell --master spark://spark-master:7077 --executor-memory 512m --driver-memory 512m --conf spark.sql.shuffle.partitions=4 --conf spark.ui.showConsoleProgress=false -i /opt/spark/graphx/PedaliGraphX.scala 2>nul
echo.
echo ===== Copie du lac vers le bucket S3 "lake" =====
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh minio
pause
