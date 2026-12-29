"""Pipeline Pedali : Kafka -> Bronze (JSON) -> Silver (Parquet) -> Gold (Delta, 3 fenêtres).

Lancement (dans le conteneur jupyter) : voir README.md ou demarrer_demo.bat
"""
import json
import os
import signal
import threading
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

DATA = Path("/home/jovyan/data")
LAKE = DATA / "lake"
LIVE = LAKE / "live"                       # petits JSON lus par le tableau de bord
URI = f"file://{LAKE}"
# Checkpoints sur le disque du conteneur : des centaines de petites écritures par lot,
# beaucoup trop lentes à travers un dossier partagé avec Windows.
CKPT_DIR = Path("/home/jovyan/checkpoints")
CKPT = f"file://{CKPT_DIR}"
# Delta relit la liste de ses fichiers à chaque écriture : trop lent sur le dossier partagé avec Windows
GOLD_DIR = Path("/home/jovyan/gold")
GOLD = f"file://{GOLD_DIR}"

PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
    "io.delta:delta-spark_2.12:3.2.0",
    "graphframes:graphframes:0.8.3-spark3.5-s_2.12",
])

SCHEMA = StructType(
    [StructField(c, StringType()) for c in
     ("trip_id", "user_id", "vehicle_id", "vehicle_type", "start_station", "end_station", "city", "status")]
    + [StructField("duration_s", IntegerType()), StructField("distance_km", DoubleType()),
       StructField("battery_pct", IntegerType()), StructField("price_mad", DoubleType()),
       StructField("event_time", StringType())]
)


def write_json(path: Path, obj):
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(obj, default=str, ensure_ascii=False), encoding="utf-8")
    os.replace(tmp, path)


def build_session():
    spark = (
        SparkSession.builder.appName("Pedali-Pipeline").master("local[4]")
        .config("spark.jars.packages", PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.driver.memory", "900m")          # PC de 8 Go : on borne la mémoire
        # Petits lots (quelques centaines de lignes) : la compilation agressive coûte plus qu'elle ne rapporte
        # Cache de code à 192 Mo : plein (48 Mo par défaut), Java arrête de compiler et tout ralentit
        .config("spark.driver.extraJavaOptions", "-XX:TieredStopAtLevel=1 -XX:ReservedCodeCacheSize=192m -XX:+UseSerialGC")
        .config("spark.sql.codegen.wholeStage", "false")
        .config("spark.sql.ui.retainedExecutions", "50")
        .config("spark.ui.retainedJobs", "100").config("spark.ui.retainedStages", "100")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.databricks.delta.snapshotPartitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def start_queries(spark):
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "trips")
        .option("startingOffsets", "earliest")   # seulement au 1er démarrage : ensuite, le checkpoint décide
        .load()
    )

    # BRONZE : l'événement tel qu'il a été lu dans Kafka
    bronze = raw.selectExpr("CAST(value AS STRING) AS value", "partition", "offset", "timestamp")

    # Nettoyage : typage, watermark de 10 min, suppression des doublons (trip_id, status)
    clean = (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d")).select("d.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .filter("trip_id IS NOT NULL AND event_time IS NOT NULL")
        .withWatermark("event_time", "10 minutes")
        .dropDuplicates(["trip_id", "status"])
    )

    # SILVER : jointure stream-static avec le référentiel stations + trip_band
    stations = (
        spark.read.option("multiLine", "true").json(f"file://{DATA}/stations.json")
        .select(F.col("station_id").alias("start_station"), F.col("district").alias("start_district"),
                F.col("zone_type").alias("start_zone_type"))
    )
    silver = (
        clean.join(F.broadcast(stations), "start_station", "left")
        .withColumn("trip_band", F.when(F.col("duration_s") < 600, "court")
                    .when(F.col("duration_s") <= 1800, "moyen")
                    .when(F.col("duration_s") > 1800, "long"))
        .withColumn("date", F.to_date("event_time"))
    )

    # GOLD 1 - fenêtre tumbling 10 min
    tumbling = (
        clean.filter("status = 'ENDED'").groupBy(F.window("event_time", "10 minutes"), "city")
        .agg(F.count("*").alias("nb_trajets"), F.round(F.sum("price_mad"), 2).alias("ca_mad"),
             F.round(F.avg("duration_s"), 1).alias("duree_moy_s"))
        .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                "city", "nb_trajets", "ca_mad", "duree_moy_s")
    )
    # GOLD 2 - fenêtre sliding 10 min, glissant toutes les 5 min
    rate = lambda s: F.round(F.avg(F.when(F.col("status") == s, 1.0).otherwise(0.0)), 4)
    sliding = (
        clean.groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
        .agg(F.count("*").alias("nb_evenements"), rate("FAULT_REPORTED").alias("taux_pannes"),
             rate("CANCELLED").alias("taux_annulation"))
        .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                "city", "nb_evenements", "taux_pannes", "taux_annulation")
    )
    # GOLD 3 - fenêtre session : 5 min d'inactivité par usager
    session = (
        clean.groupBy(F.session_window("event_time", "5 minutes"), "user_id")
        .agg(F.count("*").alias("nb_evenements"),
             F.sum(F.when(F.col("status") == "ENDED", 1).otherwise(0)).alias("nb_trajets"))
        .select(F.col("session_window.start").alias("debut"), F.col("session_window.end").alias("fin"),
                "user_id", "nb_evenements", "nb_trajets")
        # la fenêtre se ferme 5 min après le dernier événement : on retire ce délai
        .withColumn("duree_session_s", F.col("fin").cast("long") - F.col("debut").cast("long") - 300)
    )

    def sink(df, name, fmt, path, trigger, parts=()):
        w = (df.writeStream.queryName(name).format(fmt).outputMode("append")
             .option("path", path).option("checkpointLocation", f"{CKPT}/{name}")
             .trigger(processingTime=trigger))
        return (w.partitionBy(*parts) if parts else w).start()

    # repartition(1) : un seul fichier par ville et par micro-batch au lieu de plusieurs minuscules
    return [
        sink(bronze.coalesce(1), "bronze", "json", f"{URI}/bronze/trips_raw", "10 seconds"),
        sink(silver.repartition(1), "silver", "parquet", f"{URI}/silver/trips_clean", "10 seconds", ("city", "date")),
        sink(tumbling, "gold_tumbling", "delta", f"{GOLD}/kpi_city_10min", "20 seconds"),
        sink(sliding, "gold_sliding", "delta", f"{GOLD}/kpi_city_sliding", "30 seconds"),
        sink(session, "gold_session", "delta", f"{GOLD}/user_sessions", "30 seconds"),
    ]


def update_status(queries, status):
    """Cumule les métriques de chaque micro-batch (une seule fois par batchId)."""
    for q in queries:
        s = status.setdefault(q.name, {"batch": -1, "lignes": 0, "doublons": 0, "retards": 0})
        for p in q.recentProgress:
            if p["batchId"] <= s["batch"] or "addBatch" not in p["durationMs"]:
                continue
            s["batch"] = p["batchId"]
            # le topic démarre à l'offset 0 : la somme des offsets de fin = nombre de messages lus
            s["lignes"] = sum(p["sources"][0]["endOffset"]["trips"].values())
            for op in p["stateOperators"]:
                if op["operatorName"] == "dedupe":
                    s["doublons"] += op["customMetrics"].get("numDroppedDuplicateRows", 0)
                    s["retards"] += op["numRowsDroppedByWatermark"]
            s["dernier"] = {"lignes": p["numInputRows"], "duree_ms": p["durationMs"]["triggerExecution"]}
            s["watermark"] = p.get("eventTime", {}).get("watermark", s.get("watermark"))
        s["actif"], s["erreur"] = q.isActive, (str(q.exception())[:300] if q.exception() else None)
    status["maj"] = time.time()
    write_json(LIVE / "status.json", status)


def compacter(spark):
    """Chaque micro-batch crée de petits fichiers : OPTIMIZE les regroupe sans changer les données."""
    for t in ("kpi_city_10min", "kpi_city_sliding", "user_sessions"):
        try:
            spark.sql(f"OPTIMIZE delta.`{GOLD}/{t}`").collect()
        except Exception as e:                       # table pas encore créée : rien à regrouper
            if "DELTA_" not in str(e) and "PATH_NOT_FOUND" not in str(e):
                print("Compactage impossible :", str(e)[:300], flush=True)


def gold_loop(spark, stop):
    """Relit les tables Gold toutes les 20 s pour le tableau de bord."""
    tour = 0
    def rows(df):
        return [r.asDict() for r in df.collect()]
    while not stop.wait(20):
        if tour % 45 == 0:                           # au démarrage, puis environ tous les quarts d'heure
            compacter(spark)
        tour += 1
        try:
            t = spark.read.format("delta").load(f"{GOLD}/kpi_city_10min")
            out = {
                "fenetres": rows(t.orderBy(F.desc("debut")).limit(144)),
                "totaux": rows(t.groupBy("city").agg(
                    F.sum("nb_trajets").alias("nb_trajets"), F.round(F.sum("ca_mad"), 2).alias("ca_mad"),
                    F.round(F.sum(F.col("duree_moy_s") * F.col("nb_trajets")) / F.sum("nb_trajets"), 1)
                    .alias("duree_moy_s"))),
            }
            s = spark.read.format("delta").load(f"{GOLD}/kpi_city_sliding")
            out["sliding"] = rows(s.groupBy("city").agg(
                F.max_by(F.struct("debut", "fin", "taux_pannes", "taux_annulation"), "debut").alias("x"))
                .select("city", "x.*"))
            u = spark.read.format("delta").load(f"{GOLD}/user_sessions")
            out["sessions"] = rows(u.agg(
                F.count("*").alias("nb"), F.sum(F.when(F.col("nb_evenements") > 1, 1).otherwise(0)).alias("nb_multi"),
                F.max("nb_trajets").alias("max_trajets")))[0]
            write_json(LIVE / "gold.json", out)
        except Exception as e:                       # tables pas encore créées au démarrage
            if "DELTA_" not in str(e) and "PATH_NOT_FOUND" not in str(e):
                print("Gold illisible :", str(e)[:300], flush=True)


def main():
    LIVE.mkdir(parents=True, exist_ok=True)
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    spark = build_session()
    queries = start_queries(spark)
    print("Pipeline démarré :", [q.name for q in queries], flush=True)
    f = LIVE / "status.json"
    status = json.loads(f.read_text(encoding="utf-8")) if f.exists() else {}
    stop = threading.Event()
    threading.Thread(target=gold_loop, args=(spark, stop), daemon=True).start()
    try:
        while all(q.isActive for q in queries):
            update_status(queries, status)
            time.sleep(2)
        print("Une requête s'est arrêtée :", [(q.name, str(q.exception())[:500]) for q in queries if q.exception()], flush=True)
    except KeyboardInterrupt:
        print("Arrêt demandé.", flush=True)
    finally:
        stop.set()
        for q in queries:
            q.stop()
        update_status(queries, status)
        spark.stop()


if __name__ == "__main__":
    main()
