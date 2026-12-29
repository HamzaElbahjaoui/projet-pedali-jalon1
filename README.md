<p align="center">
  <img src="docs/images/banniere.svg" alt="Pedali : vélos et trottinettes suivis en temps réel, réseau de stations analysé en graphe" width="100%">
</p>

<p align="center">
  <img alt="Spark 3.5.3" src="https://img.shields.io/badge/Spark-3.5.3-E25A1C?style=for-the-badge&logo=apachespark&logoColor=white">
  <img alt="Kafka 3.8.1" src="https://img.shields.io/badge/Kafka-3.8.1-231F20?style=for-the-badge&logo=apachekafka&logoColor=white">
  <img alt="Delta Lake 3.2.0" src="https://img.shields.io/badge/Delta%20Lake-3.2.0-00689D?style=for-the-badge">
  <img alt="Scala 2.12" src="https://img.shields.io/badge/Scala-2.12-DC322F?style=for-the-badge&logo=scala&logoColor=white">
  <img alt="Python 3.11" src="https://img.shields.io/badge/Python-3.11-3776AB?style=for-the-badge&logo=python&logoColor=white">
  <img alt="Docker Compose" src="https://img.shields.io/badge/Docker-Compose-2496ED?style=for-the-badge&logo=docker&logoColor=white">
</p>

<p align="center">
  Réalisé par <b>Marouane KRIR</b> et <b>Hamza ELBAHJAOUI</b><br>
  Encadré par <b>Dr Oussama HAMAL</b><br>
  5DDSI2, EMSI Rabat, 2026-2027
</p>

<p align="center">
  <a href="#le-projet">Le projet</a> |
  <a href="#architecture">Architecture</a> |
  <a href="#résultats">Résultats</a> |
  <a href="#démarrage-rapide">Démarrage rapide</a> |
  <a href="#organisation-du-dépôt">Organisation</a> |
  <a href="#développeurs">Développeurs</a> |
  <a href="docs/Rapport_Pedali.pdf"><b>Lire le rapport (PDF)</b></a>
</p>

---

## Le projet

Pedali loue des vélos et des trottinettes à Casablanca, Rabat, Marrakech et Tanger (entreprise fictive, données simulées). Chaque action d'un usager envoie un événement. La plateforme reçoit ces événements en direct, les nettoie, calcule les indicateurs de chaque ville, puis répond à une question concrète :

> [!IMPORTANT]
> **Quelles stations se vident, et d'où faut-il amener des vélos ?**

<p align="center">
  <img src="docs/images/tableau_de_bord_direct.png" alt="Tableau de bord en direct : chemin des données, carte des trajets et station qui se vide" width="90%"><br>
  <sub>Le tableau de bord en direct : les données de Kafka jusqu'au graphe, les trajets sur la carte et l'alerte sur la station qui se vide.</sub>
</p>

## Architecture

```mermaid
flowchart LR
    P["producer.py<br/>simule les usagers"] --> K["Kafka<br/>topic trips, 3 partitions"]
    K --> B["Bronze<br/>copie brute, JSON"]
    K --> S["Silver<br/>sans doublons, Parquet"]
    K --> G["Gold<br/>indicateurs, Delta Lake"]
    S --> R["Graphe<br/>GraphFrames et GraphX"]
    G --> D["Tableau de bord"]
    R --> D
    K --> D
    classDef source fill:#0f2a52,stroke:#0f2a52,color:#ffffff
    classDef bronze fill:#a8622c,stroke:#a8622c,color:#ffffff
    classDef silver fill:#6b7685,stroke:#6b7685,color:#ffffff
    classDef gold fill:#946800,stroke:#946800,color:#ffffff
    classDef graphe fill:#2470d6,stroke:#2470d6,color:#ffffff
    class P,K source
    class B bronze
    class S silver
    class G gold
    class R,D graphe
```

Bronze, Silver et Gold lisent Kafka en parallèle, chacun avec son propre checkpoint : si Spark s'arrête, chaque couche reprend là où elle en était.

## Résultats

| 0 doublon | 3 minutes d'arrêt | 258 transferts | 4 scénarios sur 4 |
|:---:|:---:|:---:|:---:|
| dans Silver, sur 166 731 messages lus | de Spark, puis reprise au lot suivant | de vélos proposés pour rééquilibrer le réseau | cachés dans les données et retrouvés |

### Le réseau de stations

<table>
  <tr>
    <td width="50%"><img src="docs/preuves/graphe_casablanca.png" alt="Graphe de Casablanca : un éventail de trajets part de S-CAS-010"></td>
    <td width="50%"><img src="docs/preuves/graphe_marrakech.png" alt="Graphe de Marrakech : un triangle épais relie trois stations"></td>
  </tr>
  <tr>
    <td><b>Casablanca : une station se vide.</b> S-CAS-010 compte 804 départs pour 70 arrivées.</td>
    <td><b>Marrakech : une boucle touristique.</b> Trois stations reliées par au moins 552 trajets par côté.</td>
  </tr>
</table>

Plus le point est gros, plus la station est centrale (PageRank). Plus le trait est épais, plus il y a de trajets. GraphFrames et GraphX donnent les mêmes degrés et le même PageRank.

### Les indicateurs par ville

<p align="center">
  <img src="docs/images/tableau_de_bord_resultats.png" alt="Indicateurs de Casablanca : trajets, chiffre d'affaires, durée moyenne, taux de pannes, et tableau des quatre villes" width="90%">
</p>

<details>
<summary><b>Voir le cluster Spark et le DAG d'un calcul</b></summary>
<br>

**Spark Master avec ses 2 Workers actifs**

<img src="docs/preuves/spark_master.png" alt="Interface Spark Master : 2 Workers actifs, 4 cœurs" width="85%">

**DAG du chiffre d'affaires par ville : 3 stages, 2 shuffles**

<img src="docs/images/dag_reducebykey.png" alt="DAG Spark en trois stages" width="60%">

</details>

## Démarrage rapide

Il faut Windows et Docker Desktop démarré. Double-cliquer sur les fichiers dans cet ordre :

| Étape | Fichier | Effet |
|:---:|---|---|
| 1 | `tout_reinitialiser.bat` | **Une seule fois, sur un nouveau PC** : crée le topic, génère une journée de données, lance l'analyse du graphe |
| 2 | `demarrer_demo.bat` | Démarre le flux (20 événements/s) et ouvre le tableau de bord |
| 3 | `arreter_demo.bat` | Arrête tout proprement, sans perte de données |
| | `lancer_graphe.bat` | Au besoin : relance GraphFrames, puis GraphX sur le cluster, et copie le lac dans le bucket `lake` |

| Interface | Adresse |
|---|---|
| Tableau de bord | <http://localhost:8501> |
| Spark UI du pipeline | <http://localhost:4040> |
| Spark Master (pendant `lancer_graphe.bat`) | <http://localhost:8080> |
| Jupyter | <http://localhost:8888> |

> [!WARNING]
> Ne pas utiliser `docker compose down` entre deux démos : le contenu de Kafka serait perdu et il faudrait relancer `tout_reinitialiser.bat`.

## Organisation du dépôt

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

## Développeurs

<table align="center">
  <tr>
    <td align="center" width="280">
      <a href="https://github.com/Marouane-K"><img src="https://github.com/Marouane-K.png?size=160" width="90" alt="Profil GitHub de Marouane KRIR"></a><br>
      <b>Marouane KRIR</b><br>
      <a href="https://github.com/Marouane-K">@Marouane-K</a>
    </td>
    <td align="center" width="280">
      <a href="https://github.com/HamzaElbahjaoui"><img src="https://github.com/HamzaElbahjaoui.png?size=160" width="90" alt="Profil GitHub de Hamza ELBAHJAOUI"></a><br>
      <b>Hamza ELBAHJAOUI</b><br>
      <a href="https://github.com/HamzaElbahjaoui">@HamzaElbahjaoui</a>
    </td>
  </tr>
</table>

<p align="center">Projet encadré par <b>Dr Oussama HAMAL</b>, module Écosystème Big Data 2, 5DDSI2, EMSI Rabat.</p>
