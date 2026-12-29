@echo off
chcp 65001 >nul
cd /d "%~dp0"
docker info >nul 2>&1 || (echo Docker est arrete : ouvre Docker Desktop, attends qu'il soit pret, puis relance ce fichier. & pause & exit /b 1)
echo [1/4] Demarrage des conteneurs...
docker start kafka jupyter >nul 2>&1 || docker compose up -d
rem Le cluster ne sert qu'a GraphX : on l'arrete ici pour liberer environ 900 Mo de RAM
docker stop spark-worker-1 spark-worker-2 spark-master minio >nul 2>&1
docker compose up -d --no-deps dashboard >nul 2>&1
echo [2/4] Attente de Kafka...
:kafka
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic trips --partitions 3 --replication-factor 1 >nul 2>&1
if errorlevel 1 (ping -n 4 127.0.0.1 >nul & goto kafka)
echo [3/4] Pipeline Spark et producteur...
docker cp scripts jupyter:/home/jovyan/ >nul 2>&1
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh start || (pause & exit /b 1)
echo [4/4] Ouverture du tableau de bord
start http://localhost:8501
echo.
echo C'est parti. Garde cette fenetre ou ferme-la, le flux continue. Pour arreter : arreter_demo.bat
pause
