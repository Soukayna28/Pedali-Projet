#!/usr/bin/env python3
"""Generateur d'evenements de trajets Pedali.ma

Modes :
  file  : ecrit un fichier JSON Lines (historique)
          python producer.py --mode file --n 50000 --out trips_history.jsonl
  kafka : publie en continu dans le topic Kafka "trips"
          python producer.py --mode kafka --rate 20 --bootstrap kafka:9092
          (necessite : pip install kafka-python)

--n = nombre d'EVENEMENTS (lignes). Un trajet produit 2 a 4 evenements.

Comportements simules :
  - ~5 % d'evenements en retard (event_time recule de 1 a 15 min)
  - ~2 % de doublons (meme trip_id + meme status)
  - flux pendulaires : residentiel -> centre_affaires le matin (7h-9h), sens inverse le soir (17h-19h),
    sur des corridors fixes par ville
  - station qui se vide : S-CAS-042 (beaucoup de departs, jamais d'arrivee)
  - boucle touristique a Marrakech : A -> B -> C -> A (3 stations de zone "tourisme")
  - vehicule defectueux : V-EB-0666 accumule les FAULT_REPORTED
"""
import argparse
import heapq
import json
import math
import random
import sys
import time
from datetime import datetime, timedelta, timezone

DRAIN_STATION = "S-CAS-042"
FAULTY_VEHICLE = "V-EB-0666"
LATE_RATE = 0.05
DUP_RATE = 0.02
SPEED_KMH = {"BIKE": 12, "EBIKE": 17, "SCOOTER": 15}
RATE_MAD_MIN = {"BIKE": 0.5, "EBIKE": 1.0, "SCOOTER": 0.9}
CITY_WEIGHTS = {"Casablanca": 0.40, "Rabat": 0.25, "Marrakech": 0.20, "Tanger": 0.15}


def load_stations(path):
    txt = open(path, encoding="utf-8").read().strip()
    try:
        data = json.loads(txt)  # tableau JSON classique
        return data if isinstance(data, list) else [data]
    except json.JSONDecodeError:
        return [json.loads(l) for l in txt.splitlines() if l.strip()]  # JSON Lines


def haversine(a, b):
    r = 6371.0
    p1, p2 = math.radians(a["latitude"]), math.radians(b["latitude"])
    dphi = p2 - p1
    dl = math.radians(b["longitude"] - a["longitude"])
    h = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(h))


def iso(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


class World:
    def __init__(self, stations, seed):
        self.rng = random.Random(seed)
        self.st = {s["station_id"]: s for s in stations}
        self.by_city = {}
        for s in stations:
            self.by_city.setdefault(s["city"], []).append(s)
        self.vehicles = {
            "BIKE": [f"V-BI-{i:04d}" for i in range(1, 401)],
            "EBIKE": [f"V-EB-{i:04d}" for i in range(1, 701) if f"V-EB-{i:04d}" != FAULTY_VEHICLE],
            "SCOOTER": [f"V-SC-{i:04d}" for i in range(1, 301)],
        }
        # corridors pendulaires fixes : (residentiel -> centre d'affaires)
        self.corridors = {}
        for city, lst in self.by_city.items():
            res = [s for s in lst if s["zone_type"] == "residentiel"]
            biz = [s for s in lst if s["zone_type"] == "centre_affaires"]
            k = min(6, len(res), len(biz))
            self.corridors[city] = list(zip(self.rng.sample(res, k), self.rng.sample(biz, k)))
        tour = [s for s in self.by_city.get("Marrakech", []) if s["zone_type"] == "tourisme"]
        self.tour_loop = tour[:3] if len(tour) >= 3 else None
        self.heap = []
        self.seq = 0
        self.trip_counter = 78000

    # ---------- construction d'un trajet ----------
    def _push(self, t, ev):
        self.seq += 1
        heapq.heappush(self.heap, (t, self.seq, ev))

    def make_trip(self, t0, start, end, vtype=None, user=None, fault=False, vehicle=None):
        rng = self.rng
        self.trip_counter += 1
        vtype = vtype or rng.choices(["BIKE", "EBIKE", "SCOOTER"], [0.40, 0.35, 0.25])[0]
        vehicle = vehicle or rng.choice(self.vehicles[vtype])
        user = user or f"U-{rng.randint(20000, 29999)}"
        b0 = None if vtype == "BIKE" else rng.randint(30, 100)
        base = {
            "trip_id": f"T-{self.trip_counter:08d}", "user_id": user, "vehicle_id": vehicle,
            "vehicle_type": vtype, "start_station": start["station_id"], "end_station": None,
            "city": start["city"], "status": None, "duration_s": None, "distance_km": None,
            "battery_pct": b0, "price_mad": None,
        }

        def ev(status, **kw):
            e = dict(base)
            e["status"] = status
            e.update(kw)
            return e

        self._push(t0, ev("RESERVED"))
        # annulation (8 %)
        if not fault and rng.random() < 0.08:
            self._push(t0 + timedelta(seconds=rng.randint(30, 300)), ev("CANCELLED"))
            return end
        t_unlock = t0 + timedelta(seconds=rng.randint(30, 240))
        self._push(t_unlock, ev("UNLOCKED"))
        if start["station_id"] == end["station_id"]:
            dist = rng.uniform(0.8, 4.0)
        else:
            dist = max(0.3, haversine(start, end) * 1.3 + rng.uniform(-0.2, 0.5))
        dur = max(120, int(dist / SPEED_KMH[vtype] * 3600 * rng.uniform(0.85, 1.3)))
        if fault or rng.random() < 0.015:
            self._push(t_unlock + timedelta(seconds=rng.randint(30, max(31, dur - 30))), ev("FAULT_REPORTED"))
        b_end = None if b0 is None else max(5, b0 - int(dist * 3))
        price = round(3 + RATE_MAD_MIN[vtype] * dur / 60, 2)
        self._push(t_unlock + timedelta(seconds=dur), ev(
            "ENDED", end_station=end["station_id"], duration_s=dur,
            distance_km=round(dist, 1), battery_pct=b_end, price_mad=price))
        return end

    # ---------- generation d'un trajet "ordinaire" ----------
    def spawn(self, t):
        rng = self.rng
        h = t.hour
        # station qui se vide (Casablanca)
        if rng.random() < 0.04:
            start = self.st[DRAIN_STATION]
            pool = [s for s in self.by_city[start["city"]] if s["station_id"] not in (DRAIN_STATION, start["station_id"])]
            return self.make_trip(t, start, rng.choice(pool))
        city = rng.choices(list(CITY_WEIGHTS), list(CITY_WEIGHTS.values()))[0]
        lst = self.by_city[city]
        # flux pendulaires
        if (7 <= h <= 9 or 17 <= h <= 19) and self.corridors[city] and rng.random() < 0.35:
            res, biz = rng.choice(self.corridors[city])
            a, b = (res, biz) if h <= 12 else (biz, res)
            return self.make_trip(t, a, b)
        start = rng.choice(lst)
        if rng.random() < 0.04:
            end = start  # boucle
        else:
            end = rng.choice([s for s in lst if s["station_id"] not in (DRAIN_STATION, start["station_id"])])
        return self.make_trip(t, start, end)

    def tourist_loop(self, t):
        """Un touriste enchaine A->B, B->C, C->A a Marrakech."""
        if not self.tour_loop:
            return
        a, b, c = self.tour_loop
        user = f"U-{self.rng.randint(30000, 39999)}"
        vtype = self.rng.choice(["BIKE", "SCOOTER"])
        t1 = t
        for s, e in ((a, b), (b, c), (c, a)):
            self.make_trip(t1, s, e, vtype=vtype, user=user)
            t1 += timedelta(minutes=self.rng.randint(25, 50))

    def faulty_vehicle_trip(self, t):
        city = "Casablanca"
        lst = self.by_city[city]
        s, e = self.rng.sample(lst, 2)
        self.make_trip(t, s, e, vtype="EBIKE", vehicle=FAULTY_VEHICLE, fault=True)


def intensity(hour):
    if 7 <= hour <= 9 or 17 <= hour <= 19:
        return 1.8
    if 12 <= hour <= 14:
        return 1.1
    if hour <= 5:
        return 0.2
    return 0.8


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["file", "kafka"], default="file")
    ap.add_argument("--n", type=int, default=None, help="nombre d'evenements (file: 50000 par defaut; kafka: infini)")
    ap.add_argument("--rate", type=float, default=20, help="evenements/seconde (mode kafka)")
    ap.add_argument("--out", default="trips_history.jsonl")
    ap.add_argument("--stations", default="stations.json")
    ap.add_argument("--bootstrap", default="kafka:9092")
    ap.add_argument("--topic", default="trips")
    ap.add_argument("--tick", type=float, default=10, help="secondes simulees par iteration")
    ap.add_argument("--start", default="2026-11-01T00:00:00Z", help="debut de l'historique (mode file)")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    world = World(load_stations(args.stations), args.seed)
    rng = world.rng

    if args.mode == "file":
        clock = datetime.strptime(args.start, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        n = args.n or 50000
        fout = open(args.out, "w", encoding="utf-8")
        write = lambda e: fout.write(json.dumps(e) + "\n")
    else:
        from kafka import KafkaProducer  # import tardif : pas requis en mode file
        clock = datetime.now(timezone.utc).replace(microsecond=0)
        n = args.n or float("inf")
        prod = KafkaProducer(bootstrap_servers=args.bootstrap,
                             value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                             key_serializer=lambda k: k.encode("utf-8"))
        write = lambda e: prod.send(args.topic, key=e["trip_id"], value=e)

    emitted = 0
    try:
        while emitted < n:
            clock += timedelta(seconds=args.tick)
            lam = intensity(clock.hour)
            k = int(lam) + (1 if rng.random() < lam - int(lam) else 0)
            for _ in range(k):
                world.spawn(clock)
            if rng.random() < 0.004:
                world.tourist_loop(clock)
            if rng.random() < 0.01:
                world.faulty_vehicle_trip(clock)

            batch = 0
            while world.heap and world.heap[0][0] <= clock and emitted < n:
                t, _, ev = heapq.heappop(world.heap)
                ev = dict(ev)
                delay = rng.randint(60, 900) if rng.random() < LATE_RATE else 0
                ev["event_time"] = iso(t - timedelta(seconds=delay))
                write(ev)
                emitted += 1
                batch += 1
                if rng.random() < DUP_RATE and emitted < n:
                    write(ev)  # doublon exact
                    emitted += 1
                    batch += 1
            if args.mode == "kafka" and batch:
                time.sleep(batch / args.rate)
                if emitted % 500 < batch:
                    print(f"{emitted} evenements envoyes (event_time ~ {iso(clock)})", flush=True)
    except KeyboardInterrupt:
        print("\nArret demande.")
    finally:
        if args.mode == "file":
            fout.close()
            print(f"{emitted} evenements ecrits dans {args.out}")
        else:
            prod.flush()
            prod.close()


if __name__ == "__main__":
    sys.exit(main())
