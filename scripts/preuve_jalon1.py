"""Jalon 1 : rejoue les notebooks Partie2 et Partie3 tels quels, mesure les temps, et laisse Spark UI ouvert.

usage : preuve_jalon1.py cluster | partie2 | partie3 | mesures   (le programme attend /tmp/fin avant de se fermer)
"""
import json
import os
import shutil
import statistics
import sys
import time
from pathlib import Path

LAKE = Path("/home/jovyan/data/lake")
HIST = "/home/jovyan/data/trips_history.jsonl"
quoi = sys.argv[1]
fin = Path("/tmp/fin")
fin.unlink(missing_ok=True)


def mesurer(essais):
    """Tours alternés, pour que la charge du PC touche tous les essais ; 3 tours d'échauffement, médiane de 7."""
    t = {nom: [] for nom in essais}
    for _ in range(10):
        for nom, f in essais.items():
            a = time.perf_counter()
            f()
            t[nom].append(time.perf_counter() - a)
    return {nom: sorted(v[3:]) for nom, v in t.items()}


if quoi == "cluster":
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("Pedali-Partie1").master("spark://spark-master:7077")
             .config("spark.executor.memory", "512m").getOrCreate())
    sc = spark.sparkContext
    time.sleep(8)
    print("Version de Spark        :", spark.version)
    print("Master                  :", sc.master)
    print("appName                 :", sc.appName)
    print("sc.defaultParallelism   :", sc.defaultParallelism)
    print("Executors               :", sc._jsc.sc().getExecutorMemoryStatus().size() - 1)
    print("Somme de 0 à 9 999 999 sur le cluster :", spark.range(10_000_000).selectExpr("sum(id)").first()[0])
elif quoi == "mesures":
    from pyspark.sql import SparkSession, functions as F
    spark = SparkSession.builder.appName("Pedali-Mesures").master("local[4]").getOrCreate()
    sc = spark.sparkContext
    # copie locale : le dossier partagé avec Windows fausserait les temps de lecture
    HIST_L, PARQ_L = "/tmp/mesures.jsonl", "/tmp/mesures_parquet"
    shutil.copy(HIST, HIST_L)
    shutil.copytree(f"{LAKE}/silver/trips_history", PARQ_L, dirs_exist_ok=True)
    schema = "city STRING, status STRING, price_mad DOUBLE, duration_s DOUBLE"
    df = lambda: spark.read.schema(schema).json("file://" + HIST_L).filter("status = 'ENDED'")
    band = F.udf(lambda d: "court" if d < 600 else "moyen" if d <= 1800 else "long")
    natif = F.when(F.col("duration_s") < 600, "court").when(F.col("duration_s") <= 1800, "moyen").otherwise("long")
    df().createOrReplaceTempView("h")
    essais = {
        "CA par ville, RDD (JSON)": lambda: sc.textFile("file://" + HIST_L, 4).map(json.loads)
            .filter(lambda r: r["status"] == "ENDED").map(lambda r: (r["city"], r["price_mad"]))
            .reduceByKey(lambda a, b: a + b).collect(),
        "CA par ville, DataFrame (JSON)": lambda: df().groupBy("city").agg(F.sum("price_mad")).collect(),
        "CA par ville, Spark SQL (JSON)": lambda: spark.sql("SELECT city, SUM(price_mad) FROM h GROUP BY city").collect(),
        "CA par ville, DataFrame (Parquet)": lambda: spark.read.parquet("file://" + PARQ_L).groupBy("city").agg(F.sum("price_mad")).collect(),
        "trip_band avec UDF Python": lambda: df().groupBy(band("duration_s")).count().collect(),
        "trip_band avec when/otherwise": lambda: df().groupBy(natif).count().collect(),
    }
    print("Fichiers relus à chaque fois (disque du conteneur), tours alternés, médiane de 7 mesures [min - max]")
    for nom, v in mesurer(essais).items():
        print(f"{nom:<36}: {statistics.median(v) * 1000:4.0f} ms [{v[0] * 1000:.0f} - {v[-1] * 1000:.0f}]", flush=True)
else:
    code = json.load(open(f"/home/jovyan/work/{quoi.capitalize()}.ipynb", encoding="utf-8"))["cells"][0]["source"]
    exec(compile("".join(code), f"{quoi.capitalize()}.ipynb", "exec"))
    if quoi == "partie2":
        (LAKE / "bronze/history").mkdir(parents=True, exist_ok=True)
        shutil.copy(HIST, LAKE / "bronze/history")
    else:
        dst = LAKE / "silver/trips_history"
        shutil.rmtree(dst, ignore_errors=True)
        shutil.copytree("/home/jovyan/work/lake/silver/trips_history", dst)
print("PRET", flush=True)
for _ in range(600):
    if fin.exists():
        break
    time.sleep(.5)
spark.stop()
