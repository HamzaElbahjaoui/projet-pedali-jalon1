"""Partie 6 - GraphFrames : graphe des stations, motifs, soldes par période, rééquilibrage.

Lit la couche Silver, exporte les tables pour GraphX, écrit lake/gold/graph_analysis/.
"""
import json
import time

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from pyspark.sql import Window
from pyspark.sql import functions as F

from pipeline_streaming import DATA, LAKE, LIVE, URI, build_session, write_json

# Seuils explicites de la recommandation
SEUIL_RATIO = 0.5          # |solde net| de la période >= 50 % de la capacité de la station
SEUIL_SOLDE = 8            # ... et au moins 8 vélos d'écart (ignore le bruit)
SEUIL_CORRIDOR = 8         # corridor « très fréquenté » : au moins 8 trajets
BOUCLE = ["S-MAR-005", "S-MAR-012", "S-MAR-021"]
STATION_VIDE = "S-CAS-010"

spark = build_session()
from graphframes import GraphFrame  # noqa: E402  (fourni par le package Spark, donc après la session)

t0 = time.time()

# ---------- 1. Sommets et arêtes ----------
vertices = (
    spark.read.option("multiLine", "true").json(f"file://{DATA}/stations.json")
    .select(F.col("station_id").alias("id"), "city", "zone_type", F.col("capacity").cast("int").alias("capacity"),
            "lat", "lon")
    .withColumn("vertex_id", F.row_number().over(Window.partitionBy(F.lit(1)).orderBy("id")).cast("long"))
    .cache()
)
h = F.hour("event_time")
trips = (
    spark.read.parquet(f"{URI}/silver/trips_clean").filter("status = 'ENDED'")
    .withColumn("period", F.when((h >= 6) & (h < 11), "matin").when((h >= 11) & (h < 17), "journee").otherwise("soir"))
    .select("start_station", "end_station", "period", "duration_s", "distance_km").cache()
)
ids = vertices.select("id")
boucles = trips.filter("start_station = end_station").groupBy(F.col("start_station").alias("id"), "period") \
    .agg(F.count("*").alias("nb_boucles"))
hors_boucles = trips.filter("start_station <> end_station")
valides = (
    hors_boucles.join(F.broadcast(ids.withColumnRenamed("id", "start_station")), "start_station", "left_semi")
    .join(F.broadcast(ids.withColumnRenamed("id", "end_station")), "end_station", "left_semi")
)
edges_p = (                                       # une arête par couple ET par période
    valides.groupBy(F.col("start_station").alias("src"), F.col("end_station").alias("dst"), "period")
    .agg(F.count("*").alias("nb_trajets"), F.round(F.avg("duration_s"), 1).alias("duree_moy"),
         F.round(F.avg("distance_km"), 2).alias("distance_moy")).cache()
)
edges = edges_p.groupBy("src", "dst").agg(F.sum("nb_trajets").alias("nb_trajets")).cache()

n_trips, n_loops, n_valid = trips.count(), trips.filter("start_station = end_station").count(), valides.count()
orphelines = n_trips - n_loops - n_valid
print(f"Trajets ENDED {n_trips} | boucles (même station) {n_loops} | arêtes orphelines exclues {orphelines}")

# ---------- 2. GraphFrame + contrôles ----------
g = GraphFrame(vertices.select("id", "city", "zone_type", "capacity"), edges)
controle = (
    vertices.groupBy("city").agg(F.count("*").alias("sommets"))
    .join(edges.join(vertices.select(F.col("id").alias("src"), "city"), "src").groupBy("city")
          .agg(F.count("*").alias("aretes"), F.sum("nb_trajets").alias("trajets")), "city").orderBy("city")
)
controle.show()

# ---------- 3. Motifs ----------
allers_retours = (
    g.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id")
    .select(F.col("a.city").alias("city"), F.col("a.id").alias("a"), F.col("b.id").alias("b"),
            (F.col("e1.nb_trajets") + F.col("e2.nb_trajets")).alias("nb_trajets")).cache()
)
triangles = (
    g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)").filter("a.id < b.id AND a.id < c.id")
    .select(F.col("a.city").alias("city"), F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"),
            F.least("e1.nb_trajets", "e2.nb_trajets", "e3.nb_trajets").alias("nb_trajets")).cache()
)
corridors = (
    edges.filter(F.col("nb_trajets") >= SEUIL_CORRIDOR)
    .join(vertices.select(F.col("id").alias("src"), "city"), "src")
    .select("city", F.col("src").alias("a"), F.col("dst").alias("b"), "nb_trajets").cache()
)
n_ar, n_tri, n_cor = allers_retours.count(), triangles.count(), corridors.count()
print(f"Allers-retours {n_ar} | boucles de 3 stations {n_tri} | corridors >= {SEUIL_CORRIDOR} trajets : {n_cor}")
triangles.orderBy(F.desc("nb_trajets")).show(5, False)

# ---------- Degrés et PageRank GraphFrames ----------
t = time.time()
pr = g.pageRank(resetProbability=0.15, maxIter=20).vertices.select("id", "pagerank").cache()
pr.count()
t_pr = time.time() - t
deg = (
    vertices.select("id").join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left")
    .join(edges.groupBy(F.col("dst").alias("id")).agg(F.sum("nb_trajets").alias("arrivees")), "id", "left")
    .join(edges.groupBy(F.col("src").alias("id")).agg(F.sum("nb_trajets").alias("departs")), "id", "left")
    .na.fill(0)
)
metrics = vertices.join(deg, "id").join(pr, "id").cache()
print(f"PageRank GraphFrames : {t_pr:.1f} s")
metrics.select("id", "city", "zone_type", "inDegree", "outDegree", "pagerank").orderBy(F.desc("pagerank")).show(5)

# ---------- Solde net par station et par période ----------
arr = edges_p.groupBy(F.col("dst").alias("id"), "period").agg(F.sum("nb_trajets").alias("arrivees"))
dep = edges_p.groupBy(F.col("src").alias("id"), "period").agg(F.sum("nb_trajets").alias("departs"))
balance = (
    arr.join(dep, ["id", "period"], "full").na.fill(0)
    .join(vertices.select("id", "city", "zone_type", "capacity", "lat", "lon"), "id").join(pr, "id")
    .withColumn("solde_net", F.col("arrivees") - F.col("departs"))
    .withColumn("ratio", F.round(F.col("solde_net") / F.col("capacity"), 2))
    .withColumn("role", F.when(F.col("solde_net") < 0, "source").when(F.col("solde_net") > 0, "puits").otherwise("equilibre"))
    .cache()
)

# ---------- 6. Recommandation de rééquilibrage ----------
alerte = balance.filter((F.abs("ratio") >= SEUIL_RATIO) & (F.abs("solde_net") >= SEUIL_SOLDE)).collect()
frequents = {r["a"] for r in corridors.collect()} | {r["b"] for r in corridors.collect()}


def dist2(a, b):
    return (a["lat"] - b["lat"]) ** 2 + (a["lon"] - b["lon"]) ** 2


recos = []
for city, period in sorted({(r["city"], r["period"]) for r in alerte}):
    grp = [r for r in alerte if (r["city"], r["period"]) == (city, period)]
    stock = {r["id"]: r["solde_net"] for r in grp if r["solde_net"] > 0}       # vélos en trop
    par_id = {r["id"]: r for r in grp}
    # stations à réapprovisionner : la plus vide d'abord, le PageRank départage
    for v in sorted((r for r in grp if r["solde_net"] < 0), key=lambda r: (r["ratio"], -r["pagerank"])):
        besoin = min(-v["solde_net"], v["capacity"])                            # au plus une station pleine
        for s in sorted((x for x in stock if stock[x] > 0), key=lambda x: dist2(par_id[x], v)):
            if besoin <= 0:
                break
            n = min(besoin, stock[s])
            stock[s] -= n
            besoin -= n
            recos.append(dict(
                city=city, period=period, source=s, cible=v["id"], nb_velos=int(n),
                motif=f"{v['id']} : solde {v['solde_net']} ({abs(v['ratio']) * 100:.0f} % de sa capacité)"
                      + (", sur un corridor fréquenté" if v["id"] in frequents else ""),
            ))
        if besoin > 0:
            recos.append(dict(city=city, period=period, source="DEPOT", cible=v["id"], nb_velos=int(besoin),
                              motif=f"{v['id']} : solde {v['solde_net']}, pas assez de vélos en trop dans les stations voisines"))
print(f"Recommandations : {len(recos)}")
for r in recos[:12]:
    print("  ", r["city"], r["period"], r["source"], "->", r["cible"], r["nb_velos"], "vélos |", r["motif"])

# ---------- Vérification des scénarios injectés ----------
glob = {r["id"]: r for r in metrics.withColumn("solde", F.col("arrivees") - F.col("departs")).collect()}
pire = min(glob.values(), key=lambda r: r["solde"])
top_tri = triangles.orderBy(F.desc("nb_trajets")).first()
pend = {(r["period"], r["zs"], r["zd"]): r["n"] for r in
        edges_p.join(vertices.select(F.col("id").alias("src"), F.col("zone_type").alias("zs")), "src")
        .join(vertices.select(F.col("id").alias("dst"), F.col("zone_type").alias("zd")), "dst")
        .groupBy("period", "zs", "zd").agg(F.sum("nb_trajets").alias("n")).collect()}
R, C = "residentiel", "centre_affaires"
flux = {p: (pend.get((p, R, C), 0), pend.get((p, C, R), 0)) for p in ("matin", "journee", "soir")}
panne = spark.read.parquet(f"{URI}/silver/trips_clean").filter("status = 'FAULT_REPORTED'") \
    .groupBy("vehicle_id").count().orderBy(F.desc("count")).first()
scenarios = [
    dict(nom="Station qui se vide", ok=pire["id"] == STATION_VIDE,
         detail=f"{pire['id']} : {pire['departs']} départs, {pire['arrivees']} arrivées"),
    dict(nom="Boucle touristique", ok=top_tri is not None and sorted(top_tri[k] for k in "abc") == BOUCLE,
         detail=f"{top_tri['a']} → {top_tri['b']} → {top_tri['c']} : au moins {top_tri['nb_trajets']} trajets sur chaque tronçon" if top_tri else "aucune"),
    dict(nom="Flux matin / soir", ok=flux["matin"][0] > 2 * flux["matin"][1] and flux["soir"][1] > 2 * flux["soir"][0],
         detail=f"matin : {flux['matin'][0]} aller contre {flux['matin'][1]} retour ; soir : {flux['soir'][0]} contre {flux['soir'][1]}"),
    dict(nom="Véhicule défectueux", ok=panne is not None and panne["vehicle_id"] == "V-SC-0077",
         detail=f"{panne['vehicle_id']} : {panne['count']} pannes signalées" if panne else "aucune panne"),
]
for s in scenarios:
    print("  [OK]" if s["ok"] else "  [NON RETROUVÉ]", s["nom"], "-", s["detail"])

# ---------- 7. Exports ----------
def as_result(df, kind, val, a="id", b=None, c=None, period=None, info=None):
    s = lambda x: F.col(x).cast("string") if x else F.lit(None).cast("string")
    return df.select("city", F.lit(kind).alias("type_resultat"), s(a).alias("station_a"), s(b).alias("station_b"),
                     s(c).alias("station_c"), s(period).alias("period"), F.col(val).cast("double").alias("valeur"),
                     s(info).alias("info"))


out = (
    as_result(balance, "solde_net", "solde_net", period="period", info="role")
    .unionByName(as_result(metrics, "pagerank", "pagerank", info="zone_type"))
    .unionByName(as_result(allers_retours, "aller_retour", "nb_trajets", "a", "b"))
    .unionByName(as_result(triangles, "boucle_3", "nb_trajets", "a", "b", "c"))
    .unionByName(as_result(corridors, "corridor", "nb_trajets", "a", "b"))
)
if recos:
    out = out.unionByName(as_result(
        spark.createDataFrame(recos), "reequilibrage", "nb_velos", "source", "cible", period="period", info="motif"))
out.coalesce(1).write.mode("overwrite").partitionBy("city", "type_resultat").parquet(f"{URI}/gold/graph_analysis")
boucles.coalesce(1).write.mode("overwrite").parquet(f"{URI}/graph/boucles")

# Mêmes tables pour GraphX, avec un VertexId Long, et les résultats GraphFrames à comparer
v = vertices.select("vertex_id", "id", "city", "zone_type", "capacity")
v.join(metrics.select("id", "inDegree", "outDegree", F.col("pagerank").alias("pagerank_gf")), "id") \
    .coalesce(1).write.mode("overwrite").parquet(f"{URI}/graph/vertices")
edges.join(v.select(F.col("id").alias("src"), F.col("vertex_id").alias("src_id")), "src") \
    .join(v.select(F.col("id").alias("dst"), F.col("vertex_id").alias("dst_id")), "dst") \
    .select("src_id", "dst_id", F.col("nb_trajets").cast("long").alias("nb_trajets")) \
    .coalesce(1).write.mode("overwrite").parquet(f"{URI}/graph/edges")

m = [r.asDict() for r in metrics.collect()]
top_edges = {}
for r in edges.join(vertices.select(F.col("id").alias("src"), "city"), "src").orderBy(F.desc("nb_trajets")).collect():
    top_edges.setdefault(r["city"], [])
    if len(top_edges[r["city"]]) < 60:
        top_edges[r["city"]].append([r["src"], r["dst"], r["nb_trajets"]])
write_json(LIVE / "graph.json", dict(
    sommets=[{k: x[k] for k in ("id", "city", "zone_type", "capacity", "pagerank", "arrivees", "departs")} for x in m],
    aretes=top_edges, recos=recos, scenarios=scenarios,
    controle=[r.asDict() for r in controle.collect()],
    motifs=dict(allers_retours=n_ar, boucles_3=n_tri, corridors=n_cor),
    seuils=dict(ratio=SEUIL_RATIO, solde=SEUIL_SOLDE, corridor=SEUIL_CORRIDOR), t_pagerank=round(t_pr, 1), maj=time.time()))

# Visualisation : taille = PageRank, épaisseur = nombre de trajets
FIG = LAKE / "figures"
FIG.mkdir(exist_ok=True)
for city in ("Casablanca", "Marrakech"):
    pts = {x["id"]: x for x in m if x["city"] == city}
    fig, ax = plt.subplots(figsize=(11, 8))
    mx = max(e[2] for e in top_edges[city])
    for s, d, n in top_edges[city]:
        ax.annotate("", (pts[d]["lon"], pts[d]["lat"]), (pts[s]["lon"], pts[s]["lat"]),
                    arrowprops=dict(arrowstyle="-|>", color="#9c9c9c", lw=0.6 + 4 * n / mx, alpha=.55, shrinkA=4, shrinkB=4))
    big = max(x["pagerank"] for x in pts.values())
    ax.scatter([x["lon"] for x in pts.values()], [x["lat"] for x in pts.values()],
               s=[20 + 380 * (x["pagerank"] / big) ** 2 for x in pts.values()], c="#257de0", edgecolors="white", zorder=3)
    noms = {x["id"] for x in sorted(pts.values(), key=lambda x: -x["pagerank"])[:5]} | ({STATION_VIDE} | set(BOUCLE)) & set(pts)
    for i in noms:
        ax.annotate(i, (pts[i]["lon"], pts[i]["lat"]), xytext=(0, 11), textcoords="offset points", ha="center",
                    fontsize=9, color="#191919", zorder=4, bbox=dict(fc="white", ec="none", alpha=.75, pad=1))
    ax.set_title(f"Réseau de {city} : taille = PageRank, épaisseur = nombre de trajets (60 arêtes les plus fréquentées)")
    ax.set_axis_off()
    fig.savefig(FIG / f"graphe_{city.lower()}.png", dpi=130, bbox_inches="tight")
    plt.close(fig)

# GraphX tourne dans un autre conteneur, avec un autre utilisateur : il doit pouvoir écrire ici
for d in (LAKE / "gold", LIVE):
    d.chmod(0o777)

print(f"Analyse terminée en {time.time() - t0:.0f} s")
spark.stop()
