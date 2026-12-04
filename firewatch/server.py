"""FireWatch local replay service. Run with python -m firewatch.server."""
import argparse
from contextlib import contextmanager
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
MAX_ATTEMPTS = 3
DEFAULT_QUEUE_LIMIT = 2000

SCHEMA = """
CREATE TABLE IF NOT EXISTS queue (
  seq INTEGER PRIMARY KEY, payload TEXT NOT NULL, received REAL NOT NULL,
  retries INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending',
  processed REAL, error TEXT
);
CREATE INDEX IF NOT EXISTS queue_status ON queue(status, seq);
CREATE TABLE IF NOT EXISTS queue_audit (
  id INTEGER PRIMARY KEY, seq INTEGER NOT NULL REFERENCES queue(seq),
  at REAL NOT NULL, action TEXT NOT NULL, detail TEXT
);
CREATE INDEX IF NOT EXISTS queue_audit_seq ON queue_audit(seq, id);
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


class QueueFull(Exception):
    """The worker backlog cannot accept this request."""


class NotDeadLetter(Exception):
    """An operator can only redrive a dead-lettered event."""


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

    def record(label, offset, seconds_ago, weather=True, failures=0):
        return {
            "id": f"{label}-{batch}", "source": "Synthetic replay",
            "lat": BOULDER[0] + offset, "lon": BOULDER[1],
            "observed": now - seconds_ago, "confidence": "nominal",
            "weather": {"temperature_c": 24, "humidity_pct": 21, "wind_kmh": 18,
                        "precipitation_mm": 0} if weather else None,
            "fixture_failures": failures,
        }

    if scenario == "baseline":
        return [record("seeded", 0.025, 1800)]
    if scenario == "radius":
        inside = record("inside", 0.045, 20)
        return [inside, record("outside", 0.18, 40), inside,
                {**record("invalid", 0, 60), "lat": 200}]
    if scenario == "recovery":
        return [record("recovered", 0.03, 30, weather=False, failures=1)]
    if scenario == "failure":
        return [record("failed", 0.03, 30, failures=MAX_ATTEMPTS),
                record("healthy", 0.035, 20)]
    if scenario == "burst" and 1 <= count <= 1000:
        return [record(f"burst-{i:04}", 0.04 if i % 2 == 0 else 0.18, 60 + i % 120)
                for i in range(count)]
    raise ValueError("Use baseline, radius, recovery, failure, or burst with 1–1000 events.")


class Service:
    def __init__(self, database, queue_limit=DEFAULT_QUEUE_LIMIT):
        self.database = database
        self.queue_limit = queue_limit
        self.ready = threading.Event()
        with self.connect() as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
            # Older demo files already have a queue table without scheduling columns.
            db.execute("BEGIN IMMEDIATE")
            columns = {row["name"] for row in db.execute("PRAGMA table_info(queue)")}
            if "available" not in columns:
                db.execute("ALTER TABLE queue ADD COLUMN available REAL NOT NULL DEFAULT 0")
            if "redriven" not in columns:
                db.execute("ALTER TABLE queue ADD COLUMN redriven INTEGER NOT NULL DEFAULT 0")
            db.execute("CREATE INDEX IF NOT EXISTS queue_ready ON queue(status, available, seq)")

    @contextmanager
    def connect(self):
        db = sqlite3.connect(self.database, timeout=10)
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA foreign_keys=ON")
        try:
            with db:
                yield db
        finally:
            db.close()

    def require_capacity(self, db, count):
        pending = db.execute("SELECT count(*) FROM queue WHERE status='pending'").fetchone()[0]
        if pending + count > self.queue_limit:
            raise QueueFull("Queue capacity reached. Wait for pending work to drain or send a smaller batch.")

    @staticmethod
    def audit(db, seq, action, detail=None):
        db.execute("INSERT INTO queue_audit(seq, at, action, detail) VALUES (?,?,?,?)",
                   (seq, time.time(), action, detail))

    def enqueue(self, scenario, count=1):
        payloads = fixtures(scenario, count)
        received = time.time()
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            self.require_capacity(db, len(payloads))
            first = db.execute(
                "INSERT INTO queue(payload, received, available) VALUES (?,?,?)",
                (json.dumps(payloads[0]), received, received),
            ).lastrowid
            db.executemany("INSERT INTO queue(payload, received, available) VALUES (?,?,?)",
                           [(json.dumps(event), received, received) for event in payloads[1:]])
            for seq in range(first, first + len(payloads)):
                self.audit(db, seq, "queued")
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
            now = time.time()
            row = db.execute("""
                SELECT * FROM queue WHERE status='pending' AND available <= ?
                ORDER BY available, seq LIMIT 1
            """, (now,)).fetchone()
            if row is None:
                return False
            event = json.loads(row["payload"])
            status, error, matched = "processed", None, 0
            try:
                lat, lon = coordinates(event["lat"], event["lon"])
            except (ValueError, TypeError) as exc:
                status, error = "rejected", str(exc)
            failures = event.get("fixture_failures", int(bool(event.get("retry_once"))))
            if status == "processed" and not row["redriven"] and row["retries"] < failures:
                attempt = row["retries"] + 1
                error = "Simulated processing failure"
                if attempt < MAX_ATTEMPTS:
                    delay = 2 ** (attempt - 1)
                    db.execute("UPDATE queue SET retries=?, available=?, error=? WHERE seq=?",
                               (attempt, now + delay, error, row["seq"]))
                    self.audit(db, row["seq"], "retry scheduled", f"Attempt {attempt} failed. Wait {delay}s.")
                    LOG.info(json.dumps({"event_id": event["id"], "status": "retry", "delay_s": delay}))
                    return True
                status = "dead"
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
            detail = f"{error} on attempt {MAX_ATTEMPTS}" if status == "dead" else error
            self.audit(db, row["seq"], status, detail or f"{matched} alerts")
            LOG.info(json.dumps({"event_id": event["id"], "status": status,
                                 "matched": matched, "error": error}))
        return True

    def redrive(self, seq):
        with self.connect() as db:
            db.execute("BEGIN IMMEDIATE")
            state = db.execute("SELECT status FROM queue WHERE seq=?", (seq,)).fetchone()
            if state is None:
                raise KeyError("Unknown queue record.")
            if state["status"] != "dead":
                raise NotDeadLetter("Only dead-lettered records can be redriven.")
            self.require_capacity(db, 1)
            db.execute("""
                UPDATE queue SET status='pending', available=?, error=NULL,
                                 processed=NULL, redriven=1 WHERE seq=?
            """, (time.time(), seq))
            self.audit(db, seq, "redriven", "Operator cleared the simulated failure.")
        self.ready.set()
        return {"seq": seq, "status": "pending"}

    def queue_events(self):
        with self.connect() as db:
            rows = db.execute("""
                SELECT seq, json_extract(payload, '$.id') AS event_id, status, retries, error
                FROM queue ORDER BY (status='dead') DESC, seq DESC LIMIT 15
            """)
            return [dict(row) for row in rows]

    def queue_history(self, seq):
        with self.connect() as db:
            rows = db.execute("""
                SELECT at, action, detail FROM queue_audit WHERE seq=? ORDER BY id
            """, (seq,))
            return [{**dict(row), "time": stamp(row["at"])} for row in rows]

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
                    event.pop("retry_once", None)
                    event.pop("fixture_failures", None)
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
        counts = dict.fromkeys(("pending", "processed", "duplicate", "rejected", "dead"), 0)
        with self.connect() as db:
            rows = db.execute("""
                SELECT status, processed, received, available, retries FROM queue WHERE seq BETWEEN ? AND ?
            """, (first, last)).fetchall()
        times = []
        now = time.time()
        delayed = 0
        for row in rows:
            counts[row["status"]] += 1
            delayed += row["status"] == "pending" and row["available"] > now
            if row["status"] == "processed":
                times.append((row["processed"] - row["received"]) * 1000)
        times.sort()
        return {**counts, "delayed": delayed, "limit": self.queue_limit,
                "retries": sum(row["retries"] for row in rows),
                "p50_ms": percentile(times, .50), "p95_ms": percentile(times, .95)}


def percentile(sorted_values, quantile):
    if sorted_values:
        return round(sorted_values[math.ceil(len(sorted_values) * quantile) - 1], 2)
    return None


def server(service, host, port):
    class Handler(BaseHTTPRequestHandler):
        def response(self, status, obj, content_type="application/json", headers=None):
            payload = json.dumps(obj).encode() if content_type == "application/json" else obj
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            for name, value in (headers or {}).items():
                self.send_header(name, value)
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
                elif url.path == "/api/queue":
                    history = params.get("seq")
                    self.response(200, service.queue_history(int(history[0])) if history
                                  else service.queue_events())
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
                elif self.path == "/api/queue/redrive":
                    try:
                        result = service.redrive(int(body["seq"]))
                    except NotDeadLetter as exc:
                        self.response(409, {"error": str(exc)})
                    except KeyError:
                        self.response(404, {"error": "Unknown queue record."})
                    else:
                        self.response(202, result)
                else:
                    self.response(404, {"error": "Unknown path."})
            except QueueFull as exc:
                self.response(429, {"error": str(exc)}, headers={"Retry-After": "1"})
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
    parser.add_argument("--queue-limit", type=int, default=DEFAULT_QUEUE_LIMIT,
                        help="Maximum number of pending records, including delayed retries.")
    args = parser.parse_args()
    if args.queue_limit < 1:
        parser.error("--queue-limit must be at least 1")
    args.db.parent.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    service = Service(args.db, args.queue_limit)
    if args.seed:
        service.enqueue("baseline")
    server(service, "127.0.0.1", args.port)


if __name__ == "__main__":
    main()
