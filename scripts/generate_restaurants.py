#!/usr/bin/env python3
"""Génère le référentiel statique restaurants.json (200 lignes).

Schéma : restaurant_id, name, city, category, latitude, longitude
Le tirage est déterministe (seed fixe) pour rendre les expériences reproductibles.
"""
import argparse
import json
import random
from pathlib import Path

CITIES = {
    "Casablanca": (33.5731, -7.5898),
    "Rabat": (34.0209, -6.8416),
    "Marrakech": (31.6295, -7.9811),
    "Tanger": (35.7595, -5.8340),
    "Fes": (34.0331, -5.0003),
    "Agadir": (30.4278, -9.5981),
    "Meknes": (33.8935, -5.5473),
    "Oujda": (34.6814, -1.9086),
}

CATEGORIES = {
    "pizza": ["Pizzeria", "Pizza", "Trattoria"],
    "tacos": ["Tacos", "Tacos & Grill", "Snack"],
    "sushi": ["Sushi", "Sushi Bar", "Sakura"],
    "marocain": ["Dar", "Riad", "Tajine"],
    "burger": ["Burger", "Burger House", "Grill"],
    "libanais": ["Chez Ali", "Beyrouth", "Cedre"],
    "chinois": ["Wok", "Dragon", "Panda"],
    "patisserie": ["Patisserie", "Douceurs", "Cafe"],
}

CITY_CODE = {
    "Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN",
    "Fes": "FES", "Agadir": "AGA", "Meknes": "MEK", "Oujda": "OUD",
}

# Poids des villes (Casablanca concentre l'activité)
CITY_WEIGHTS = [0.30, 0.15, 0.15, 0.10, 0.08, 0.08, 0.07, 0.07]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", default="data/restaurants.json")
    parser.add_argument("--n", type=int, default=200)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    city_names = list(CITIES.keys())
    categories = list(CATEGORIES.keys())

    rows = []
    for i in range(1, args.n + 1):
        city = rng.choices(city_names, weights=CITY_WEIGHTS, k=1)[0]
        lat0, lon0 = CITIES[city]
        category = rng.choice(categories)
        name = f"{rng.choice(CATEGORIES[category])} {rng.choice(['Al Firdaous', 'Atlas', 'Anfa', 'Zitoun', 'Majorelle', 'Corniche', 'Medina', 'Nour', 'Salam', 'Yasmine'])} {i:03d}"
        rows.append({
            "restaurant_id": f"R-{i:03d}",
            "name": name,
            "city": city,
            "category": category,
            "latitude": round(lat0 + rng.uniform(-0.08, 0.08), 6),
            "longitude": round(lon0 + rng.uniform(-0.08, 0.08), 6),
        })

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    # Un objet JSON par ligne (JSON Lines) : format lu sans perte par Spark
    # (spark.read.schema(...).json(...)) et conforme au "200 lignes" de l'énoncé.
    with out.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row, ensure_ascii=False) + "\n")
    print(f"[generate_restaurants] {len(rows)} restaurants écrits dans {out} (JSON Lines)")


if __name__ == "__main__":
    main()
