import argparse
import json
import math
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

try:
    from kafka import KafkaProducer
except ImportError:
    KafkaProducer = None

random.seed(123)

STATUSES = ["RESERVED", "UNLOCKED", "ENDED", "CANCELLED", "FAULT_REPORTED"]
VEHICLE_TYPES = ["BIKE", "EBIKE", "SCOOTER"]

# Scénarios injectés demandés dans l'énoncé
DRAIN_STATION = "S-CAS-010"              # Station qui se vide en continu sans réapprovisionnement
TOURIST_LOOP = ["S-MAR-005", "S-MAR-012", "S-MAR-021"]  # Boucle A -> B -> C -> A à Marrakech
FAULTY_VEHICLE = "V-SC-0077"             # Véhicule accumulant les pannes


def load_stations(path: Path):
    data = json.loads(path.read_text(encoding="utf-8"))
    by_city = {}
    for s in data:
        by_city.setdefault(s["city"], []).append(s)
    return data, by_city


def haversine_km(s1, s2):
    r = 6371.0
    lat1, lon1 = math.radians(s1["lat"]), math.radians(s1["lon"])
    lat2, lon2 = math.radians(s2["lat"]), math.radians(s2["lon"])
    dlat = lat2 - lat1
    dlon = lon2 - lon1
    a = math.sin(dlat / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin(dlon / 2) ** 2
    return round(max(0.4, 2 * r * math.asin(math.sqrt(a)) * random.uniform(1.05, 1.35)), 2)


def build_event(idx: int, all_stations, by_city, base_time: datetime):
    # Injection du scénario véhicule à pannes répétées (~4% des événements)
    if random.random() < 0.04:
        vehicle_id = FAULTY_VEHICLE
        vehicle_type = "SCOOTER"
        status = "FAULT_REPORTED"
        city = random.choice(list(by_city.keys()))
        city_stations = by_city[city]
        start_st = random.choice(city_stations)
        end_st = None
    # Injection boucle touristique A -> B -> C -> A à Marrakech (~4%)
    elif random.random() < 0.04:
        city = "Marrakech"
        city_stations = {s["station_id"]: s for s in by_city["Marrakech"]}
        step = idx % 3
        src_id = TOURIST_LOOP[step]
        dst_id = TOURIST_LOOP[(step + 1) % 3]
        start_st = city_stations.get(src_id, random.choice(by_city["Marrakech"]))
        end_st = city_stations.get(dst_id, random.choice(by_city["Marrakech"]))
        vehicle_type = random.choice(["BIKE", "EBIKE"])
        prefix = "BK" if vehicle_type == "BIKE" else "EB"
        vehicle_id = f"V-{prefix}-{random.randint(1, 500):04d}"
        status = "ENDED"
    else:
        city = random.choice(list(by_city.keys()))
        city_stations = by_city[city]
        vehicle_type = random.choices(VEHICLE_TYPES, weights=[0.35, 0.40, 0.25])[0]
        prefix = {"BIKE": "BK", "EBIKE": "EB", "SCOOTER": "SC"}[vehicle_type]
        vehicle_id = f"V-{prefix}-{random.randint(1, 1500):04d}"

        # Station qui se vide en continu (beaucoup de départs depuis DRAIN_STATION)
        drain_candidates = [s for s in city_stations if s["station_id"] == DRAIN_STATION]
        if drain_candidates and random.random() < 0.12:
            start_st = drain_candidates[0]
        else:
            start_st = random.choice(city_stations)

        status = random.choices(
            STATUSES,
            weights=[0.10, 0.10, 0.65, 0.08, 0.07]
        )[0]
        end_st = random.choice(city_stations) if status == "ENDED" else None

    event_dt = base_time + timedelta(seconds=idx * 2)
    # ~5% d'événements en retard jusqu'à 15 minutes
    if random.random() < 0.05:
        event_dt = event_dt - timedelta(minutes=random.randint(1, 15))

    if status == "ENDED" and end_st is not None:
        dist_km = haversine_km(start_st, end_st)
        speed_kmh = {"BIKE": 12.0, "EBIKE": 18.0, "SCOOTER": 20.0}[vehicle_type]
        duration_s = int((dist_km / speed_kmh) * 3600 * random.uniform(0.85, 1.25))
        price_mad = round(5.0 + dist_km * 2.2 + (duration_s / 60.0) * 0.4, 2)
        end_station_id = end_st["station_id"]
    else:
        dist_km = None
        duration_s = None
        price_mad = None
        end_station_id = None

    battery_pct = None if vehicle_type == "BIKE" else random.randint(12, 100)

    return {
        "trip_id": f"T-{100000 + idx:08d}",
        "user_id": f"U-{random.randint(1, 35000):05d}",
        "vehicle_id": vehicle_id,
        "vehicle_type": vehicle_type,
        "start_station": start_st["station_id"],
        "end_station": end_station_id,
        "city": city,
        "status": status,
        "duration_s": duration_s,
        "distance_km": dist_km,
        "battery_pct": battery_pct,
        "price_mad": price_mad,
        "event_time": event_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def run_file_mode(n: int, stations_file: Path, out_file: Path):
    all_stations, by_city = load_stations(stations_file)
    base_time = datetime(2026, 11, 15, 7, 0, 0, tzinfo=timezone.utc)
    written = 0
    with out_file.open("w", encoding="utf-8") as f:
        for i in range(n):
            ev = build_event(i, all_stations, by_city, base_time)
            f.write(json.dumps(ev) + "\n")
            written += 1
            # ~2% de doublons (même trip_id et même status)
            if random.random() < 0.02 and written < n:
                f.write(json.dumps(ev) + "\n")
                written += 1
    print(f"Écrit {written} événements dans {out_file}")


def run_kafka_mode(rate: float, topic: str, bootstrap: str, stations_file: Path):
    if KafkaProducer is None:
        raise RuntimeError("Installe kafka-python : pip install kafka-python")
    all_stations, by_city = load_stations(stations_file)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    interval = 1.0 / max(rate, 0.1)
    idx = 500000
    print(f"Publication vers Kafka [{bootstrap}] topic='{topic}' à ~{rate} msg/s (Ctrl+C pour arrêter)...")
    try:
        while True:
            ev = build_event(idx, all_stations, by_city, datetime.now(timezone.utc))
            producer.send(topic, ev)
            if random.random() < 0.02:
                producer.send(topic, ev)
            idx += 1
            time.sleep(interval)
    except KeyboardInterrupt:
        print("\nArrêt du producteur.")
    finally:
        producer.flush()
        producer.close()


def main():
    parser = argparse.ArgumentParser(description="Générateur d'événements Pedali.ma")
    parser.add_argument("--mode", choices=["file", "kafka"], required=True)
    parser.add_argument("--n", type=int, default=50000, help="Nombre d'événements en mode file")
    parser.add_argument("--rate", type=float, default=20.0, help="Événements par seconde en mode kafka")
    parser.add_argument("--topic", default="trips")
    parser.add_argument("--bootstrap", default="localhost:9092")
    parser.add_argument("--stations", default=str(Path(__file__).parent / "stations.json"))
    parser.add_argument("--out", default=str(Path(__file__).parent / "trips_history.jsonl"))
    args = parser.parse_args()

    stations_path = Path(args.stations)
    if args.mode == "file":
        run_file_mode(args.n, stations_path, Path(args.out))
    else:
        run_kafka_mode(args.rate, args.topic, args.bootstrap, stations_path)


if __name__ == "__main__":
    main()