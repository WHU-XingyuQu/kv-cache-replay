#!/usr/bin/env python3
"""Local dashboard for synthetic trace replay. No filesystem or raw log endpoints."""
import argparse
import json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import run_demo


def summary(result):
    rows = []
    for r in result["summary"]:
        if r["workload"] not in run_demo.WORKLOADS or r["policy"] not in run_demo.POLICIES:
            raise ValueError("Unknown result group")
        rows.append({"workload": r["workload"], "policy": r["policy"],
                     "budget_bytes": int(r["budget_bytes"]), "hits": int(r["hits"]),
                     "hit_rate": float(r["hit_rate"]), "byte_hit_rate": float(r["byte_hit_rate"]),
                     "fetched_bytes": int(r["fetched_bytes"])})
    return {"engine": result["engine"], "events": int(result["events"]),
            "elapsed_seconds": result["elapsed_seconds"], "summary": rows}


class ReplayServer(ThreadingHTTPServer):
    def __init__(self, port, spark):
        super().__init__(("127.0.0.1", port), Handler)
        self.spark = spark
        self.lock = threading.Lock()
        self.data = {"state": "idle"}
        folder = run_demo.RUNS / ("spark" if spark else "local")
        if (folder / "results.json").exists():
            try:
                self.data = {"state": "success", **summary(run_demo.read_result(folder))}
            except (KeyError, OSError, ValueError):
                self.data = {"state": "failed"}

    def launch(self):
        with self.lock:
            if self.data["state"] == "running":
                return False
            self.data = {**self.data, "state": "running"}
        threading.Thread(target=self.worker, daemon=True).start()
        return True

    def worker(self):
        try:
            updated = {"state": "success", **summary(run_demo.run(self.spark))}
        except Exception:
            updated = {"state": "failed"}
        with self.lock:
            self.data = updated


class Handler(BaseHTTPRequestHandler):
    def valid_host(self):
        port = self.server.server_port
        return self.headers.get("Host") in (f"127.0.0.1:{port}", f"localhost:{port}")

    def send(self, status, body, kind="application/json"):
        self.send_response(status)
        self.send_header("Content-Type", kind + "; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if not self.valid_host():
            return self.send_error(403)
        if self.path in ("/", "/index.html"):
            return self.send(200, (run_demo.PROJECT / "dashboard.html").read_bytes(), "text/html")
        if self.path == "/api/status":
            with self.server.lock:
                payload = json.dumps(self.server.data, allow_nan=False).encode()
            return self.send(200, payload)
        self.send_error(404)

    def do_POST(self):
        if self.path != "/api/run":
            return self.send_error(404)
        if not self.valid_host() or self.headers.get("Origin") != "http://" + self.headers["Host"]:
            return self.send_error(403)
        self.send(202 if self.server.launch() else 409, b"{}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=41880)
    parser.add_argument("--spark", action="store_true")
    args = parser.parse_args()
    with ReplayServer(args.port, args.spark) as server:
        print(f"http://127.0.0.1:{server.server_port}/", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
