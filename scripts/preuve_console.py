"""Partie 4 : sink console (append puis complete), avec plusieurs micro-batches successifs."""
import sys
import time

from pyspark.sql import functions as F

from pipeline_streaming import SCHEMA, build_session

spark = build_session()
flux = (
    spark.readStream.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "trips").option("startingOffsets", "latest").load()
    .select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("d")).select("d.*")
    .withColumn("event_time", F.to_timestamp("event_time"))
)
print("=== outputMode(append) : les nouveaux messages de chaque micro-batch", flush=True)
q = (flux.select("trip_id", "city", "vehicle_type", "status", "price_mad", "event_time").writeStream
     .format("console").outputMode("append").option("truncate", "false").option("numRows", "5")
     .trigger(processingTime="10 seconds").start())
time.sleep(45)
q.stop()
print("=== outputMode(complete) : trajets par ville et par statut, tableau entier à chaque micro-batch", flush=True)
q = (flux.withWatermark("event_time", "10 minutes").groupBy("city", "status").count().orderBy("city", "status")
     .writeStream.format("console").outputMode("complete").option("truncate", "false").option("numRows", "20")
     .trigger(processingTime="10 seconds").start())
time.sleep(40)
q.stop()
spark.stop()
sys.exit(0)
