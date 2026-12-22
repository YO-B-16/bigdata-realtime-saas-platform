#!/usr/bin/env python3
"""Générateur d'événements de commandes pour la plateforme SaaS multi-tenant.

Deux modes :
  * --mode file  : écrit un historique JSONL (orders_history.jsonl) dans data/.
  * --mode kafka : publie les événements en temps réel dans le topic Kafka `orders`.

Le générateur simule volontairement des cas réels :
  * ~5 % d'événements en retard (event_time jusqu'à 15 minutes dans le passé) ;
  * ~2 % de doublons (même order_id + même status, payload identique).

Exemple :
  python producer.py --mode file  --n 50000 --out data/orders_history.jsonl
  python producer.py --mode kafka --rate 20 --bootstrap kafka:9092 --topic orders
"""
import argparse
import json
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

STATUS_CREATED = "CREATED"
STATUS_PICKED_UP = "PICKED_UP"
STATUS_DELIVERED = "DELIVERED"
STATUS_CANCELLED = "CANCELLED"

CITY_CODE = {
    "Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN",
    "Fes": "FES", "Agadir": "AGA", "Meknes": "MEK", "Oujda": "OUD",
}

CITY_WEIGHTS = {
    "Casablanca": 0.30, "Rabat": 0.15, "Marrakech": 0.15, "Tanger": 0.10,
    "Fes": 0.08, "Agadir": 0.08, "Meknes": 0.07, "Oujda": 0.07,
}

# Fourchette de montant (MAD) par catégorie de restaurant
AMOUNT_RANGE = {
    "pizza": (60, 220), "tacos": (30, 110), "sushi": (90, 320),
    "marocain": (70, 280), "burger": (45, 160), "libanais": (80, 240),
    "chinois": (65, 210), "patisserie": (25, 120),
}

ISO_FMT = "%Y-%m-%dT%H:%M:%SZ"


def iso(dt):
    return dt.astimezone(timezone.utc).strftime(ISO_FMT)


def load_restaurants(path):
    with open(path, encoding="utf-8") as fh:
        text = fh.read().strip()
    if text.startswith("["):
        rows = json.loads(text)
    else:
        rows = [json.loads(line) for line in text.splitlines() if line.strip()]
    by_city = {}
    for r in rows:
        by_city.setdefault(r["city"], []).append(r)
    return rows, by_city


class OrderFactory:
    """Fabrique d'événements réaliste : chaque commande suit un cycle de vie."""

    def __init__(self, restaurants, by_city, rng):
        self.restaurants = restaurants
        self.by_city = by_city
        self.rng = rng
        self.city_names = list(CITY_WEIGHTS.keys())
        self.weights = [CITY_WEIGHTS[c] for c in self.city_names]
        self.seq = 0
        self.couriers = {
            city: [f"L-{CITY_CODE[city]}-{i:02d}" for i in range(1, 13)]
            for city in self.city_names
        }

    def new_order(self, t_created):
        """Crée une commande et retourne (payload_de_base, plan_de_transitions)."""
        city = self.rng.choices(self.city_names, weights=self.weights, k=1)[0]
        restaurant = self.rng.choice(self.by_city[city])
        self.seq += 1
        low, high = AMOUNT_RANGE.get(restaurant["category"], (50, 200))
        amount = round(self.rng.uniform(low, high), 2)
        base = {
            "order_id": f"ORD-{self.seq:07d}",
            "restaurant_id": restaurant["restaurant_id"],
            "customer_id": f"C-{self.rng.randint(1, 12000):05d}",
            "city": city,
            "amount_mad": amount,
            "items_count": self.rng.randint(1, 8),
            "distance_km": round(min(15.0, max(0.4, self.rng.gauss(4.2, 2.6))), 1),
            "courier_id": self.rng.choice(self.couriers[city]),
            "created_at": t_created,
        }
        # Cycle de vie
        r = self.rng.random()
        if r < 0.78:
            plan = [
                (STATUS_CREATED, 0),
                (STATUS_PICKED_UP, self.rng.randint(120, 360)),
                (STATUS_DELIVERED, self.rng.randint(900, 2400)),
            ]
        elif r < 0.92:
            plan = [
                (STATUS_CREATED, 0),
                (STATUS_CANCELLED, self.rng.randint(60, 480)),
            ]
        else:
            plan = [
                (STATUS_CREATED, 0),
                (STATUS_PICKED_UP, self.rng.randint(120, 360)),
                (STATUS_CANCELLED, self.rng.randint(600, 1500)),
            ]
        return base, plan

    @staticmethod
    def make_event(base, status, t):
        return {
            "order_id": base["order_id"],
            "restaurant_id": base["restaurant_id"],
            "customer_id": base["customer_id"],
            "city": base["city"],
            "status": status,
            "amount_mad": base["amount_mad"],
            "items_count": base["items_count"],
            "distance_km": base["distance_km"],
            "courier_id": base["courier_id"],
            "event_time": iso(t),
        }


def generate_history(factory, n, rng, late_ratio, dup_ratio, now):
    """Génère n événements répartis sur les dernières 48 heures."""
    window_start = now - timedelta(hours=48)
    events = []
    # On génère des commandes jusqu'à dépasser n événements
    while len(events) < n * 1.15:
        offset = rng.uniform(0, 47 * 3600)
        t_created = window_start + timedelta(seconds=offset)
        base, plan = factory.new_order(t_created)
        for status, delta in plan:
            events.append(factory.make_event(base, status, t_created + timedelta(seconds=delta)))
            if len(events) > n * 1.5:
                break
    events.sort(key=lambda e: e["event_time"])
    events = events[:n]

    # Injection de retards (~5 %) : event_time décalé dans le passé
    n_late = int(n * late_ratio)
    for idx in rng.sample(range(n), n_late):
        ev = events[idx]
        t = datetime.strptime(ev["event_time"], ISO_FMT).replace(tzinfo=timezone.utc)
        lag = rng.randint(60, 900)
        ev["event_time"] = iso(t - timedelta(seconds=lag))

    # Injection de doublons (~2 %) : payload strictement identique
    n_dup = int(n * dup_ratio)
    duplicates = [dict(rng.choice(events)) for _ in range(n_dup)]
    events.extend(duplicates)
    events.sort(key=lambda e: e["event_time"])
    return events


def run_file(args, factory, rng, now):
    events = generate_history(factory, args.n, rng, args.late_ratio, args.dup_ratio, now)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", encoding="utf-8") as fh:
        for ev in events:
            fh.write(json.dumps(ev, ensure_ascii=False) + "\n")
    print(f"[producer:file] {len(events)} événements écrits dans {out} "
          f"(~{args.late_ratio:.0%} retardés, ~{args.dup_ratio:.0%} doublons)")


def run_kafka(args, factory, rng, now):
    from kafka import KafkaProducer  # import tardif : mode file sans kafka-python

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        linger_ms=20,
        acks="all",
    )

    def publish(base, status, t_event):
        ev = factory.make_event(base, status, t_event)
        # ~5 % : événement livré en retard (event_time dans le passé)
        if rng.random() < args.late_ratio:
            lag = rng.randint(60, 900)
            ev["event_time"] = iso(t_event - timedelta(seconds=lag))
        producer.send(args.topic, key=ev["order_id"], value=ev)
        # ~2 % : republication à l'identique (doublon)
        if rng.random() < args.dup_ratio:
            producer.send(args.topic, key=ev["order_id"], value=ev)
        return ev

    # Commandes en cours : order_id -> [base, plan, index_étape, prochaine_échéance]
    active = {}
    started = time.time()
    sent = 0
    print(f"[producer:kafka] publication vers {args.bootstrap} topic={args.topic} "
          f"rate={args.rate}/s (Ctrl-C pour arrêter)")
    try:
        while True:
            loop_start = time.time()
            if args.duration and (time.time() - started) >= args.duration:
                break
            tick = datetime.now(timezone.utc)
            for _ in range(max(1, int(args.rate))):
                due_ids = [oid for oid, st in active.items() if tick >= st[3]]
                if due_ids and rng.random() < 0.5:
                    # Avance une commande dont la prochaine transition est due
                    oid = rng.choice(due_ids)
                    base, plan, step, _due = active[oid]
                    status = plan[step][0]
                    ev = publish(base, status, tick)
                    sent += 1
                    print(f"{iso(tick)} {ev['order_id']} {ev['status']} {ev['city']} {ev['amount_mad']}", flush=True)
                    if step + 1 < len(plan):
                        active[oid][2] = step + 1
                        active[oid][3] = tick + timedelta(seconds=plan[step + 1][1])
                    else:
                        del active[oid]
                else:
                    # Crée une nouvelle commande (état CREATED)
                    base, plan = factory.new_order(tick)
                    ev = publish(base, plan[0][0], tick)
                    sent += 1
                    print(f"{iso(tick)} {ev['order_id']} {ev['status']} {ev['city']} {ev['amount_mad']}", flush=True)
                    if len(plan) > 1:
                        active[base["order_id"]] = [base, plan, 1,
                                                     tick + timedelta(seconds=plan[1][1])]
            producer.flush()
            elapsed = time.time() - loop_start
            if elapsed < 1.0:
                time.sleep(1.0 - elapsed)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush()
        producer.close()
        print(f"[producer:kafka] terminé — {sent} événements publiés")


def main():
    parser = argparse.ArgumentParser(description="Producteur d'événements orders")
    parser.add_argument("--mode", choices=["file", "kafka"], default="file")
    parser.add_argument("--n", type=int, default=50000, help="mode file : nombre d'événements")
    parser.add_argument("--out", default="data/orders_history.jsonl")
    parser.add_argument("--rate", type=float, default=20, help="mode kafka : événements/seconde")
    parser.add_argument("--duration", type=int, default=0, help="mode kafka : durée en s (0 = infini)")
    parser.add_argument("--bootstrap", default="kafka:9092")
    parser.add_argument("--topic", default="orders")
    parser.add_argument("--restaurants", default="data/restaurants.json")
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--late-ratio", type=float, default=0.05)
    parser.add_argument("--dup-ratio", type=float, default=0.02)
    args = parser.parse_args()

    rng = random.Random(args.seed)
    now = datetime.now(timezone.utc)
    restaurants, by_city = load_restaurants(args.restaurants)
    if not restaurants:
        sys.exit("Référentiel restaurants vide : lancez scripts/generate_restaurants.py")
    factory = OrderFactory(restaurants, by_city, rng)

    if args.mode == "file":
        run_file(args, factory, rng, now)
    else:
        run_kafka(args, factory, rng, now)


if __name__ == "__main__":
    main()
