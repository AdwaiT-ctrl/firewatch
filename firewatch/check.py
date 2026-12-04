"""Exercise FireWatch over HTTP on an isolated database and record local results."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import socket
import subprocess
import sys
import tempfile
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.parse import urlencode

from .server import BOULDER, Service, percentile


def run(output):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    root = f"http://127.0.0.1:{port}"

    def request(path, data=None):
        body = json.dumps(data).encode() if data is not None else None
        headers = {"Content-Type": "application/json"} if body else {}
        with urlopen(Request(root + "/api/" + path, body, headers), timeout=15) as response:
            return json.load(response)

    def poll(fn, condition):
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            try:
                result = fn()
                if condition(result):
                    return result
            except URLError:
                pass
            time.sleep(0.02)
        raise TimeoutError("Service did not reach expected state.")

    def wait(batch):
        query = urlencode({key: batch[key] for key in ("first", "last")})
        return poll(lambda: request("metrics?" + query), lambda result: result["pending"] == 0)

    with tempfile.TemporaryDirectory() as tmp:
        db = Path(tmp) / "demo.sqlite3"
        store = Service(db)
        seed = store.enqueue("baseline")
        proc = subprocess.Popen([sys.executable, "-m", "firewatch.server", "--port", str(port),
                                 "--db", str(db)], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        try:
            assert wait(seed)["processed"] == 1
            query = "search?q=Boulder&radius=10"
            initial = request(query)["detections"]
            assert len(initial) == 1 and initial[0]["weather"]["humidity_pct"] == 21
            for _ in range(2):
                request("subscriptions", {"q": "Boulder", "radius": 10})
            batch = request("replay", {"scenario": "radius"})
            radius = wait(batch)
            assert (radius["processed"], radius["duplicate"], radius["rejected"]) == (2, 1, 1)
            alerts = request("alerts")
            assert len(alerts) == 1 and alerts[0]["detection"].startswith("inside-")
            assert not any(d["id"].startswith("outside-") for d in request(query)["detections"])
            wide = request("search?q=Boulder&radius=25")["detections"]
            assert len(wide) == 3
            assert all(a["observed"] >= b["observed"] for a, b in zip(wide, wide[1:]))
            try:
                request("search?q=95,0&radius=10")
            except HTTPError as error:
                assert error.code == 400
            else:
                raise AssertionError("Invalid coordinates were accepted")
            retry = wait(request("replay", {"scenario": "recovery"}))
            assert retry["retries"] == 1 and retry["processed"] == 1
            assert len(request("alerts")) == 2
            assert request(query)["detections"][1]["weather"] is None

            gate = threading.Barrier(51, timeout=15)

            def search():
                gate.wait()
                started = time.perf_counter()
                request(query)
                return (time.perf_counter() - started) * 1000

            with ThreadPoolExecutor(max_workers=50) as pool:
                searches = [pool.submit(search) for _ in range(50)]
                started = time.perf_counter()
                gate.wait()
                burst = wait(request("replay", {"scenario": "burst", "count": 200}))
                drain = time.perf_counter() - started
                samples = sorted(job.result() for job in searches)
            assert burst["processed"] == 200 and burst["pending"] == 0
        finally:
            proc.terminate()
            proc.wait(timeout=10)
    data = {
        "status": "passed",
        "host": {"system": platform.system(), "python": platform.python_version(),
                 "logical_cpus": os.cpu_count(), "processor": os.environ.get("PROCESSOR_IDENTIFIER", "")},
        "checks": ["queued work persisted before restart", "Boulder and 10/25 km search",
                   "subscription idempotency", "radius match and outside event",
                   "duplicate and malformed replay", "UTC order and bad coordinates",
                   "retry with missing weather", "200-event burst and 50 searches"],
        "radius": radius, "recovery": retry, "burst": burst, "drain_seconds": round(drain, 3),
        "search": {"requests": len(samples), "errors": 0, "p50_ms": percentile(samples, .5),
                   "p95_ms": percentile(samples, .95)},
    }
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(data, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("outputs/firewatch-validation.json"))
    run(parser.parse_args().output)
