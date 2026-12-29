"""Preuve d'exactly-once : compare les lignes Silver aux événements distincts lus dans Kafka.

À lancer flux arrêté. Seuls comptent les messages situés avant le dernier offset validé par Spark :
les suivants seront lus au prochain démarrage.
"""
import json

from kafka import KafkaConsumer, TopicPartition
from pipeline_streaming import CKPT_DIR, GOLD, URI, build_session

c = KafkaConsumer(bootstrap_servers="kafka:9092", consumer_timeout_ms=4000)
tps = [TopicPartition("trips", p) for p in sorted(c.partitions_for_topic("trips"))]
fin = {str(tp.partition): o for tp, o in c.end_offsets(tps).items()}
# un lot n'est terminé que s'il a un fichier dans commits/ ; ses offsets sont dans offsets/
lot = max(int(p.name) for p in (CKPT_DIR / "silver/commits").glob("[0-9]*"))
offsets = CKPT_DIR / "silver/offsets" / str(lot)
ckpt = json.loads(offsets.read_text().splitlines()[-1])["trips"]
c.assign(tps)
c.seek_to_beginning()
vus, lus = set(), 0
for m in c:
    if m.offset >= ckpt[str(m.partition)]:
        continue
    e = json.loads(m.value)
    lus += 1
    vus.add((e["trip_id"], e["status"]))

spark = build_session()
s = spark.read.parquet(f"{URI}/silver/trips_clean")
n, d = s.count(), s.dropDuplicates(["trip_id", "status"]).count()
historique = spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}/kpi_city_10min`").select(
    "version", "timestamp", "operation", "operationMetrics.numOutputRows")
print("DESCRIBE HISTORY gold/kpi_city_10min")
historique.show(10, False)
spark.stop()
print(f"Offsets de fin dans Kafka        : {dict(sorted(fin.items()))}")
print(f"Offsets dans le checkpoint Spark : {dict(sorted(ckpt.items()))} (lot {lot})")
print(f"Messages lus par Spark           : {lus}, dont {lus - len(vus)} doublons")
print(f"Événements distincts attendus    : {len(vus)}")
print(f"Lignes dans Silver               : {n}, dont {n - d} doublons")
print(f"Écartés par le watermark         : {len(vus) - n}")
print(f"Encore à lire au redémarrage     : {sum(fin.values()) - sum(ckpt.values())} messages")
