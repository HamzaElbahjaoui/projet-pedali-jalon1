# Pedali : plateforme Big Data pour vélos et trottinettes en libre-service

Réalisé par : **Marouane KRIR** et **Hamza ELBAHJAOUI**  
Encadré par : **Dr Oussama HAMAL**  
5DDSI2 - EMSI RABAT

Suivi des trajets en temps réel et analyse du réseau de stations avec Kafka, Spark, Delta Lake, GraphFrames et GraphX.

```
producer.py -> Kafka (topic trips, 3 partitions) -> Spark Structured Streaming
   -> Bronze (JSON brut) -> Silver (Parquet nettoyé) -> Gold (Delta, KPI) -> Graphe -> Tableau de bord
```

## Lancer le projet (Windows, Docker Desktop démarré)

| Fichier à double-cliquer | Effet |
|---|---|
| `tout_reinitialiser.bat` | **À faire une fois** sur un nouveau PC : crée le topic, génère une journée de données, lance l'analyse du graphe |
| `demarrer_demo.bat` | Démarre Kafka, Jupyter, le pipeline Spark, le producteur (20 événements/s) et ouvre le tableau de bord |
| `lancer_graphe.bat` | Arrête le flux, lance GraphFrames puis GraphX sur le cluster, copie le lac dans le bucket `lake` |
| `arreter_demo.bat` | Arrête tout proprement, sans perte de données |

Adresses : tableau de bord <http://localhost:8501>, Spark Master <http://localhost:8080> (démarré par `lancer_graphe.bat`), Spark UI du pipeline <http://localhost:4040>, Jupyter <http://localhost:8888>.

Ne pas utiliser `docker compose down` entre deux démos : le contenu de Kafka serait perdu et il faudrait relancer `tout_reinitialiser.bat`.

## Organisation

| Partie | Fichiers |
|---|---|
| 1. Cluster | `docker-compose.yml` |
| 2. RDD | `notebooks/Partie2.ipynb` |
| 3. DataFrames et SQL | `notebooks/Partie3.ipynb` |
| 4. Streaming | `notebooks/Partie4_Streaming.ipynb`, `scripts/pipeline_streaming.py` |
| 5. Production | `notebooks/Partie5_Production_Delta.ipynb`, `scripts/pipeline_streaming.py` (fenêtres tumbling, sliding et session), `scripts/preuve_reprise.py` |
| 6. Graphes | `notebooks/Partie6_GraphFrames.ipynb`, `scripts/graph_analysis.py` (GraphFrames), `graphx/PedaliGraphX.scala` (GraphX) |
| Restitution | `dashboard/` : `serveur.py` (lit Kafka et les résultats de Spark), `index.html`, `style.css`, `app.js` (affichage) |

Données générées, dans `data/lake/` : `bronze/trips_raw`, `silver/trips_clean`, `gold/graph_analysis`, `gold/graphx_metrics`. Les tables Delta `kpi_city_10min`, `kpi_city_sliding` et `user_sessions` sont dans le conteneur `jupyter`, dossier `/home/jovyan/gold` : Delta relit la liste de ses fichiers à chaque écriture, ce qui est trop lent sur un dossier partagé avec Windows. Les checkpoints sont dans le conteneur (`/home/jovyan/checkpoints`), car un dossier partagé avec Windows est trop lent pour eux.

## Versions

| Composant | Version |
|---|---|
| Spark | 3.5.3 (Scala 2.12.18) |
| Python | 3.11 (Jupyter), 3.8 (workers) |
| Kafka | 3.8.1 en mode KRaft |
| Connecteur Kafka | `org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3` |
| Delta Lake | `io.delta:delta-spark_2.12:3.2.0` |
| GraphFrames | `graphframes:graphframes:0.8.3-spark3.5-s_2.12` |
| GraphX | inclus dans Spark 3.5.3 |

Les packages sont ajoutés par `spark.jars.packages`. Le suffixe `_2.12` doit correspondre à la version de Scala de Spark.

Lancement manuel de GraphX :

```
docker cp graphx/PedaliGraphX.scala spark-master:/opt/spark/graphx/
docker exec spark-master /opt/spark/bin/spark-shell --master spark://spark-master:7077 --executor-memory 512m --driver-memory 512m -i /opt/spark/graphx/PedaliGraphX.scala
```

## Rapport et preuves

Rapport : [docs/Rapport_Pedali.pdf](docs/Rapport_Pedali.pdf) (9 pages) et sa version Word [docs/Rapport_Pedali.docx](docs/Rapport_Pedali.docx).

| Preuve demandée | Fichier dans `docs/preuves` |
|---|---|
| Spark Master et 2 Workers | `spark_master.png`, `session_cluster_partie1.txt` |
| DAG et stages (parties 2 et 3) | `dag_partie2.png`, `stages_partie2.png`, `dag_partie3.png`, `stages_partie3.png` |
| `explain(True)` et temps mesurés | `explain_partie3.txt`, `mesures_rdd_dataframe_sql.txt` |
| Sink console, événements en retard | `sink_console.txt`, `evenements_en_retard.txt` |
| Contenu du bucket `lake` | `bucket_lake.txt` (liste faite par `sync_minio.py --liste`, l'outil `mc` n'étant plus distribué) |
| `DESCRIBE HISTORY`, reprise après arrêt | `reprise_et_delta_history.txt`, `reprise_2_minutes.txt` |
| Consumer groups | `kafka_consumer_groups.txt` |
| Graphe, motifs, PageRank, rééquilibrage | `graphframes_et_graphx.txt`, `graphe_casablanca.png`, `graphe_marrakech.png` |
| Tableau de bord | `tableau_de_bord.png` |

```
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups
docker exec -u jovyan jupyter bash /home/jovyan/scripts/demo.sh preuve
```

La seconde commande se lance flux arrêté. Elle compare les offsets du checkpoint à ceux de Kafka et vérifie l'absence de perte et de doublon.

## Choix et limites

- **PySpark tourne en `local[4]`** : les workers ont Python 3.8 et Jupyter Python 3.11, or PySpark exige la même version. GraphX, en Scala, tourne sur le cluster (Master et 2 Workers).
- **Stockage** : le lac est écrit sur disque (`data/lake`), puis copié dans le bucket S3 `lake`. Le service `minio` utilise l'image `adobe/s3mock`, compatible S3 mais sans console web, et son contenu n'est pas garanti après un redémarrage.
- **Mémoire** : sur un PC de 8 Go, le cluster et `minio` sont arrêtés pendant le streaming, puis relancés pour GraphX.
- **Temps simulé** : chaque événement avance l'horloge de 2 s. À 20 événements/s, une heure simulée dure 90 s.
- **PageRank non pondéré** : il compte les liaisons entre stations, pas le nombre de trajets.
- **Rééquilibrage** : la distance est à vol d'oiseau. Une station est retenue si son solde dépasse 50 % de sa capacité et 8 vélos sur la période.
