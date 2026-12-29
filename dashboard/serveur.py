"""Serveur du tableau de bord Pedali (http://localhost:8501).

- lit le topic Kafka `trips` en direct (consumer group `pedali-dashboard`) pour la carte ;
- sert les JSON produits par Spark (status, gold, graph, graphx) sans rien recalculer.
"""
import json
import subprocess
import sys
import threading
import time
from collections import Counter, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

APP, DATA = Path("/app"), Path("/data")
LIBS, LIVE = DATA / "pylibs", DATA / "lake" / "live"

# kafka-python est installé une seule fois, dans data/pylibs (donc sur le disque du projet)
if not (LIBS / "kafka").exists():
    subprocess.check_call([sys.executable, "-m", "pip", "install", "-q", "--target", str(LIBS), "kafka-python"])
sys.path.insert(0, str(LIBS))
from kafka import KafkaConsumer, TopicPartition  # noqa: E402

lock = threading.Lock()
events = deque(maxlen=600)
etat = {"seq": 0, "lus": 0, "heure": None, "kafka": False}
arrivees, departs, pannes = Counter(), Counter(), Counter()
statuts, statuts_ville = Counter(), Counter()
vus, ordre = set(), deque()         # (trip_id, status) récents, pour écarter les doublons
recents = deque(maxlen=400)          # instants d'arrivée, pour le débit


def lire_kafka():
    while True:
        try:
            c = KafkaConsumer(bootstrap_servers="kafka:9092", group_id="pedali-dashboard",
                              enable_auto_commit=True, auto_commit_interval_ms=2000,
                              auto_offset_reset="earliest", max_poll_records=10000,
                              max_partition_fetch_bytes=8 * 1024 * 1024)
            # partitions choisies à la main : pas d'attente de rééquilibrage du groupe au redémarrage
            c.assign([TopicPartition("trips", p) for p in c.partitions_for_topic("trips")])
            c.seek_to_beginning()    # reconstruit les compteurs à chaque démarrage
            demarre = time.time() * 1000
            etat["kafka"] = True
            while True:
                lots = c.poll(timeout_ms=300)
                with lock:
                    for msgs in lots.values():
                        for m in msgs:
                            traiter(json.loads(m.value), m.timestamp >= demarre - 5000)
        except Exception as e:
            etat["kafka"] = False
            print("Kafka indisponible, nouvelle tentative :", e, flush=True)
            time.sleep(3)
            with lock:
                for x in (arrivees, departs, pannes, statuts, statuts_ville, vus, ordre):
                    x.clear()
                etat["lus"] = 0


def traiter(e, direct):
    etat["lus"] += 1
    etat["heure"] = max(etat["heure"] or "", e["event_time"])
    cle = (e["trip_id"], e["status"])
    if cle in vus:
        return
    vus.add(cle)
    ordre.append(cle)
    if len(ordre) > 20000:
        vus.discard(ordre.popleft())
    statuts[e["status"]] += 1
    statuts_ville[e["city"] + "|" + e["status"]] += 1
    if e["status"] == "ENDED":
        departs[e["start_station"]] += 1
        arrivees[e["end_station"]] += 1
    elif e["status"] == "FAULT_REPORTED":
        pannes[e["vehicle_id"]] += 1
    if direct:
        recents.append(time.time())
        etat["seq"] += 1
        events.append({"n": etat["seq"], "t": e["event_time"], "c": e["city"], "s": e["status"],
                       "v": e["vehicle_type"], "id": e["vehicle_id"], "a": e["start_station"],
                       "b": e["end_station"], "p": e["price_mad"]})


def fichier(nom):
    try:
        return json.loads((LIVE / nom).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None


def api_direct(depuis):
    with lock:
        now = time.time()
        soldes = {s: arrivees[s] - departs[s] for s in set(arrivees) | set(departs)}
        return {
            "seq": etat["seq"], "lus": etat["lus"], "heure": etat["heure"], "kafka": etat["kafka"],
            "debit": sum(1 for t in recents if now - t <= 10) / 10,
            "statuts": statuts, "statuts_ville": statuts_ville,
            "events": [e for e in events if e["n"] > depuis][-120:] if depuis else [],
            "vides": [{"id": s, "solde": v, "departs": departs[s], "arrivees": arrivees[s]}
                      for s, v in sorted(soldes.items(), key=lambda x: x[1])[:4]],
            "pannes": pannes.most_common(6),
        }


PAGES = {"/": ("index.html", "text/html"), "/style.css": ("style.css", "text/css"),
         "/app.js": ("app.js", "text/javascript")}


class H(BaseHTTPRequestHandler):
    def do_GET(self):
        u = urlparse(self.path)
        if u.path in PAGES:
            nom, typ = PAGES[u.path]
            return self.rep((APP / nom).read_bytes(), typ + "; charset=utf-8")
        if u.path == "/api/direct":
            return self.js(api_direct(int(parse_qs(u.query).get("depuis", ["0"])[0])))
        if u.path == "/api/stations":
            return self.rep((DATA / "stations.json").read_bytes(), "application/json; charset=utf-8")
        if u.path in ("/api/status", "/api/gold", "/api/graph", "/api/graphx"):
            return self.js(fichier(u.path[5:] + ".json"))
        self.send_error(404)

    def js(self, o):
        self.rep(json.dumps(o, ensure_ascii=False).encode(), "application/json; charset=utf-8")

    def rep(self, corps, typ):
        self.send_response(200)
        self.send_header("Content-Type", typ)
        self.send_header("Content-Length", str(len(corps)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(corps)

    def log_message(self, *a):
        pass


threading.Thread(target=lire_kafka, daemon=True).start()
print("Tableau de bord : http://localhost:8501", flush=True)
ThreadingHTTPServer(("0.0.0.0", 8501), H).serve_forever()
