@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo Ce fichier efface data\lake et le topic Kafka, puis regenere une journee de donnees (environ 7 minutes).
choice /c ON /m "Continuer (O = oui, N = non)"
if errorlevel 2 exit /b 0
docker start kafka jupyter >nul 2>&1 || docker compose up -d
docker stop spark-worker-1 spark-worker-2 spark-master minio >nul 2>&1
ping -n 11 127.0.0.1 >nul
docker cp scripts jupyter:/home/jovyan/ >nul 2>&1
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh stop
rem root : une partie des fichiers a ete creee par l'utilisateur spark (GraphX)
docker exec -u root jupyter bash /home/jovyan/scripts/demo.sh vider || (pause & exit /b 1)
rem Le tableau de bord recreerait le topic tout seul, avec 1 partition au lieu de 3
docker stop dashboard >nul 2>&1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --delete --if-exists --topic trips
ping -n 6 127.0.0.1 >nul
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic trips --partitions 3 --replication-factor 1
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic trips | findstr /c:"PartitionCount: 3" || (echo Le topic n'a pas 3 partitions, relance ce fichier. & pause & exit /b 1)
docker compose up -d --no-deps dashboard >nul 2>&1
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh remplir
call "%~dp0lancer_graphe.bat"
