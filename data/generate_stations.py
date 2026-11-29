import json
import random
from pathlib import Path

random.seed(42)

CITIES_CONFIG = {
    "Casablanca": {
        "prefix": "CAS",
        "count": 140,
        "lat_range": (33.52, 33.61),
        "lon_range": (-7.70, -7.54),
        "districts": ["Maârif", "Gauthier", "Sidi Bernoussi", "Aïn Diab", "Casa Port", "Hay Hassani", "Bourgogne"],
    },
    "Rabat": {
        "prefix": "RAB",
        "count": 100,
        "lat_range": (33.95, 34.04),
        "lon_range": (-6.90, -6.80),
        "districts": ["Agdal", "Hassan", "Hay Riad", "Souissi", "Océan", "Médina", "Akkari"],
    },
    "Marrakech": {
        "prefix": "MAR",
        "count": 90,
        "lat_range": (31.60, 31.68),
        "lon_range": (-8.06, -7.96),
        "districts": ["Guéliz", "Hivernage", "Médina", "Palmeraie", "Ménara", "Semlalia"],
    },
    "Tanger": {
        "prefix": "TNG",
        "count": 70,
        "lat_range": (35.72, 35.80),
        "lon_range": (-5.86, -5.76),
        "districts": ["Malabata", "Centre Ville", "Iberia", "Charf", "Médina", "Boukhalef"],
    },
}

ZONE_TYPES = ["gare", "universite", "plage", "centre_affaires", "residentiel", "tourisme"]

stations = []
for city, cfg in CITIES_CONFIG.items():
    for i in range(1, cfg["count"] + 1):
        station_id = f"S-{cfg['prefix']}-{i:03d}"
        zone_type = random.choice(ZONE_TYPES)
        district = random.choice(cfg["districts"])
        stations.append({
            "station_id": station_id,
            "name": f"{city} - {district} #{i:03d}",
            "city": city,
            "district": district,
            "zone_type": zone_type,
            "capacity": random.randint(12, 40),
            "lat": round(random.uniform(*cfg["lat_range"]), 6),
            "lon": round(random.uniform(*cfg["lon_range"]), 6),
        })

output_path = Path(__file__).parent / "stations.json"
output_path.write_text(json.dumps(stations, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"Généré {len(stations)} stations dans {output_path}")