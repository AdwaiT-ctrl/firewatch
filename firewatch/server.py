"""FireWatch local replay service. Run with python -m firewatch.server."""
import argparse
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
from pathlib import Path
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

BOULDER = (40.015, -105.2705)
WEB = Path(__file__).with_name("index.html")
LOG = logging.getLogger("firewatch")

SCHEMA = """
CREATE TABLE IF NOT EXISTS queue (
  seq INTEGER PRIMARY KEY, payload TEXT NOT NULL, received REAL NOT NULL,
  retries INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending',
  processed REAL, error TEXT
);
CREATE INDEX IF NOT EXISTS queue_status ON queue(status, seq);
CREATE TABLE IF NOT EXISTS subscriptions (
  id INTEGER PRIMARY KEY, place TEXT NOT NULL, lat REAL NOT NULL,
  lon REAL NOT NULL, radius REAL NOT NULL, UNIQUE(lat, lon, radius)
);
CREATE TABLE IF NOT EXISTS detections (
  id TEXT PRIMARY KEY, lat REAL NOT NULL, lon REAL NOT NULL,
  observed REAL NOT NULL, payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS detection_lat ON detections(lat);
CREATE TABLE IF NOT EXISTS alerts (
  subscription INTEGER NOT NULL REFERENCES subscriptions(id),
  detection TEXT NOT NULL REFERENCES detections(id),
  processed REAL NOT NULL, km REAL NOT NULL, PRIMARY KEY(subscription, detection)
);
"""


def coordinates(lat, lon):
    lat, lon = float(lat), float(lon)
    if not (-90 <= lat <= 90 and -180 <= lon <= 180):
        raise ValueError("Latitude must be -90 to 90 and longitude -180 to 180.")
    return lat, lon


def location(query):
    if query.strip().lower() in {"boulder", "boulder, colorado", "boulder, co"}:
        return "Boulder, Colorado", *BOULDER
    try:
        lat, lon = coordinates(*query.split(","))
    except (TypeError, ValueError):
        raise ValueError("Enter Boulder or a latitude, longitude pair.") from None
    return f"{lat:.4f}, {lon:.4f}", lat, lon


def distance(a, b, c, d):
    phi, psi = math.radians(a), math.radians(c)
    hav = math.sin((psi - phi) / 2) ** 2
    hav += math.cos(phi) * math.cos(psi) * math.sin(math.radians(d - b) / 2) ** 2
    return 12742 * math.asin(math.sqrt(min(1, hav)))


def radius_value(value):
    radius = float(value)
    if not 0 < radius <= 250:
        raise ValueError("Radius must be greater than 0 and at most 250 km.")
    return radius


def stamp(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="seconds")


def fixtures(scenario, count):
    now = time.time()
    batch = uuid4().hex[:8]

    def record(label, offset, seconds_ago, weather=True, retry=False):
        return {
            "id": f"{label}-{batch}", "source": "Synthetic replay",
            "lat": BOULDER[0] + offset, "lon": BOULDER[1],
            "observed": now - seconds_ago, "confidence": "nominal",
            "weather": {"temperature_c": 24, "humidity_pct": 21, "wind_kmh": 18,
                        "precipitation_mm": 0} if weather else None,
            "retry_once": retry,
        }

    if scenario == "baseline":
        return [record("seeded", 0.025, 1800)]
    if scenario == "radius":
        inside = record("inside", 0.045, 20)
        return [inside, record("outside", 0.18, 40), inside,
                {**record("invalid", 0, 60), "lat": 200}]
    if scenario == "recovery":
        return [record("recovered", 0.03, 30, weather=False, retry=True)]
    if scenario == "burst" and 1 <= count <= 1000:
        return [record(f"burst-{i:04}", 0.04 if i % 2 == 0 else 0.18, 60 + i % 120)
                for i in range(count)]
    raise ValueError("Use baseline, radius, recovery, or burst with 1–1000 events.")


class Service:
    def __init__(self, database):
        self.database = database
        self.ready = threading.Event()
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)

    def connect(self):
        db = sqlite3.connect(self.database, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        return db

    def enqueue(self, scenario, count=1):
        payloads = fixtures(scenario, count)
        received = time.time()
        with self.connect() as db:
            first = db.execute(
                "INSERT INTO queue(payload, received) VALUES (?,?)",
                (json.dumps(payloads[0]), received),
            ).lastrowid
            db.executemany("INSERT INTO queue(payload, received) VALUES (?,?)",
                           [(json.dumps(event), received) for event in payloads[1:]])
        self.ready.set()
        return {"accepted": len(payloads), "first": first, "last": first + len(payloads) - 1}

    def subscribe(self, place, lat, lon, radius):
        with self.connect() as db:
            db.execute("INSERT OR IGNORE INTO subscriptions(place,lat,lon,radius) VALUES (?,?,?,?)",
                       (place, lat, lon, radius))
        return {"place": place, "radius": radius}

    def step(self, db):
        with db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT * FROM queue WHERE status='pending' ORDER BY seq LIMIT 1").fetchone()
            if row is None:
                return False
            event = json.loads(row["payload"])
            status, error, matched = "processed", None, 0
            try:
                lat, lon = coordinates(event["lat"], event["lon"])
            except (ValueError, TypeError) as exc:
                status, error = "rejected", str(exc)
            if status == "processed" and event["retry_once"] and row["retries"] == 0:
                db.execute("UPDATE queue SET retries=1 WHERE seq=?", (row["seq"],))
                LOG.info(json.dumps({"event_id": event["id"], "status": "retry"}))
                return True
            if status == "processed":
                inserted = db.execute(
                    "INSERT OR IGNORE INTO detections VALUES (?,?,?,?,?)",
                    (event["id"], lat, lon, event["observed"], row["payload"]),
                ).rowcount
                if inserted:
                    for sub in db.execute("SELECT * FROM subscriptions WHERE abs(lat-?) <= radius/111.0", (lat,)):
                        km = distance(lat, lon, sub["lat"], sub["lon"])
                        if km <= sub["radius"]:
                            db.execute("INSERT INTO alerts VALUES (?,?,?,?)",
                                       (sub["id"], event["id"], time.time(), km))
                            matched += 1
                else:
                    status = "duplicate"
            db.execute("UPDATE queue SET status=?, error=?, processed=? WHERE seq=?",
                       (status, error, time.time(), row["seq"]))
            LOG.info(json.dumps({"event_id": event["id"], "status": status,
                                 "matched": matched, "error": error}))
        return True

    def worker(self, stop):
        with self.connect() as db:
            while not stop.is_set():
                try:
                    if self.step(db):
                        continue
                except sqlite3.Error:
                    LOG.exception("Queue transaction failed and will be retried")
                self.ready.wait(0.2)
                self.ready.clear()

    def search(self, place, lat, lon, radius):
        results = []
        with self.connect() as db:
            rows = db.execute(
                "SELECT * FROM detections WHERE lat BETWEEN ? AND ? AND observed >= ?",
                (lat - radius / 111.0, lat + radius / 111.0, time.time() - 86400),
            )
            for row in rows:
                km = distance(lat, lon, row["lat"], row["lon"])
                if km <= radius:
                    event = json.loads(row["payload"])
                    event.pop("retry_once")
                    results.append({**event, "observed_at": stamp(row["observed"]), "km": km})
        results.sort(key=lambda item: item["observed"], reverse=True)
        return {"place": place, "lat": lat, "lon": lon, "radius": radius, "detections": results[:50]}

    def inbox(self):
        with self.connect() as db:
            rows = db.execute("""
                SELECT s.place, s.radius, a.detection, a.km, a.processed
                FROM alerts a JOIN subscriptions s ON s.id=a.subscription
                ORDER BY a.processed DESC LIMIT 50
            """)
            return [{**dict(row), "processed_at": stamp(row["processed"])} for row in rows]

    def metrics(self, first=0, last=2**63 - 1):
        counts = dict.fromkeys(("pending", "processed", "duplicate", "rejected"), 0)
        with self.connect() as db:
            rows = db.execute("""
                SELECT status, processed, received, retries FROM queue WHERE seq BETWEEN ? AND ?
            """, (first, last)).fetchall()
        times = []
        for row in rows:
            counts[row["status"]] += 1
            if row["status"] == "processed":
                times.append((row["processed"] - row["received"]) * 1000)
        times.sort()
        return {**counts, "retries": sum(row["retries"] for row in rows),
                "p50_ms": percentile(times, .50), "p95_ms": percentile(times, .95)}


def percentile(sorted_values, quantile):
    if sorted_values:
        return round(sorted_values[math.ceil(len(sorted_values) * quantile) - 1], 2)
    return None


def server(service, host, port):
    class Handler(BaseHTTPRequestHandler):
        def response(self, status, obj, content_type="application/json"):
            payload = json.dumps(obj).encode() if content_type == "application/json" else obj
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(payload)

        def do_GET(self):
            url = urlsplit(self.path)
            params = parse_qs(url.query)
            try:
                if url.path == "/":
                    self.response(200, WEB.read_bytes(), "text/html; charset=utf-8")
                elif url.path == "/api/search":
                    center = location(params.get("q", ["Boulder"])[0])
                    self.response(200, service.search(*center, radius_value(params.get("radius", [10])[0])))
                elif url.path == "/api/alerts":
                    self.response(200, service.inbox())
                elif url.path == "/api/metrics":
                    self.response(200, service.metrics(int(params.get("first", [0])[0]),
                                                       int(params.get("last", [2**63 - 1])[0])))
                else:
                    self.response(404, {"error": "Unknown path."})
            except (ValueError, OverflowError) as exc:
                self.response(400, {"error": str(exc)})

        def do_POST(self):
            # The replay and subscription controls are intended for loopback use.
            if self.headers.get_content_type() != "application/json":
                self.response(415, {"error": "Use application/json."})
                return
            if not re.fullmatch(r"(?:localhost|127\.0\.0\.1)(?::\d+)?", self.headers.get("Host", "")):
                self.response(403, {"error": "Use a loopback address."})
                return
            try:
                size = int(self.headers.get("Content-Length", 0))
                if not 0 < size <= 4096:
                    raise ValueError("Send a JSON object of at most 4096 bytes.")
                body = json.loads(self.rfile.read(size))
                if not isinstance(body, dict):
                    raise ValueError("Send a JSON object.")
                if self.path == "/api/subscriptions":
                    center = location(body["q"])
                    self.response(201, service.subscribe(*center, radius_value(body["radius"])))
                elif self.path == "/api/replay":
                    self.response(202, service.enqueue(body["scenario"], int(body.get("count", 1))))
                else:
                    self.response(404, {"error": "Unknown path."})
            except (AttributeError, KeyError, TypeError, ValueError, OverflowError) as exc:
                self.response(400, {"error": str(exc)})

        def log_message(self, format, *args):
            LOG.debug(format, *args)

    class LocalServer(ThreadingHTTPServer):
        request_queue_size = 64

    httpd = LocalServer((host, port), Handler)
    stop = threading.Event()
    worker = threading.Thread(target=service.worker, args=(stop,), daemon=True)
    worker.start()
    try:
        print(f"FireWatch running at http://localhost:{httpd.server_port}", flush=True)
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        service.ready.set()
        worker.join()
        httpd.server_close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8765)
    parser.add_argument("--db", type=Path, default=Path("outputs/firewatch.sqlite3"))
    parser.add_argument("--seed", action="store_true", help="Queue one initial Boulder fixture.")
    args = parser.parse_args()
    args.db.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    service = Service(args.db)
    if args.seed:
        service.enqueue("baseline")
    server(service, "127.0.0.1", args.port)


if __name__ == "__main__":
    main()
