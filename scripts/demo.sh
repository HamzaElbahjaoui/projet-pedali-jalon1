#!/bin/bash
# Appelé par les fichiers .bat, à l'intérieur du conteneur jupyter.
export HOME=/home/jovyan
export PYTHONPATH=/usr/local/spark/python:$(ls /usr/local/spark/python/lib/py4j*.zip)
cd /home/jovyan/scripts || exit 1
DATA=/home/jovyan/data
actif() { pgrep -f "^python $1" >/dev/null; }

arreter() {          # SIGTERM puis attente : Spark ferme proprement ses requêtes
  pkill -TERM -f "^python $1"
  for _ in $(seq 40); do actif "$1" || return 0; sleep 1; done
  echo "$1 ne s'arrête pas"; return 1
}

pipeline() {
  python -c "import kafka" 2>/dev/null || python -m pip install -q kafka-python
  actif pipeline_streaming.py && { echo "Pipeline déjà lancé."; return 0; }
  rm -f /tmp/pipeline.log
  setsid nohup python pipeline_streaming.py > /tmp/pipeline.log 2>&1 < /dev/null &
  echo "Démarrage de Spark..."
  for _ in $(seq 90); do
    grep -qs "Pipeline démarré" /tmp/pipeline.log && { echo "Pipeline Spark prêt."; return 0; }
    sleep 1
  done
  echo "Spark n'a pas démarré :"; tail -5 /tmp/pipeline.log; return 1
}

producteur() {
  actif "$DATA/producer.py" && { echo "Producteur déjà lancé."; return 0; }
  setsid nohup python $DATA/producer.py --mode kafka --bootstrap kafka:9092 "$@" > /tmp/producer.log 2>&1 < /dev/null &
}

case "$1" in
  start)     pipeline && producteur --rate 20 && echo "Producteur lancé (20 événements par seconde)." ;;
  stop)      arreter "$DATA/producer.py"; arreter pipeline_streaming.py; echo "Flux arrêtés." ;;
  producteur-stop) arreter "$DATA/producer.py"; echo "Producteur arrêté." ;;
  spark-stop)      arreter pipeline_streaming.py; echo "Spark arrêté, le producteur continue." ;;
  spark-start)     pipeline ;;
  graphe)    python graph_analysis.py 2> /tmp/graphe.err || { tail -20 /tmp/graphe.err; exit 1; } ;;
  minio)     python sync_minio.py "$2" ;;
  preuve)    python preuve_reprise.py 2>/dev/null ;;
  console)   python preuve_console.py 2>/dev/null ;;
  vider)     rm -rf /home/jovyan/checkpoints /home/jovyan/gold "$DATA/lake" "$DATA/producer_state.json" || exit 1; echo "Données générées supprimées." ;;
  remplir)   pipeline && producteur --rate 500 --max 43200 && echo "Envoi d'une journée simulée (environ 2 minutes)..."
             while actif "$DATA/producer.py"; do sleep 2; done; sleep 60; echo "Journée envoyée." ;;
  *) echo "usage : demo.sh start|stop|producteur-stop|spark-stop|spark-start|graphe|minio|preuve|console|vider|remplir"; exit 1 ;;
esac
