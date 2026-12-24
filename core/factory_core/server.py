"""HTTP query API over a completed simulation run (stdlib http.server).

    GET /api/v1/query_range?query=<expr>&start=<s>&end=<s>&step=<s>
    GET /api/v1/golden?step=<s>          all four golden-signal panels
    GET /api/v1/alerts                   firing intervals for every rule
    GET /api/v1/series                   series count, stats
    GET /api/v1/traces?start=&end=&status=   sampled traces (adapters that keep them)
    GET /metrics                         Prometheus exposition of the model's
                                         final state (what a scraper would see)
    GET /                                the dashboard, served from a built site
"""

from __future__ import annotations

import json
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from .alerts import evaluate_all
from .promql import QueryError, query_range


class _Handler(SimpleHTTPRequestHandler):
    run = None

    def log_message(self, fmt, *args):  # quiet
        pass

    def _json(self, payload, status=200):
        body = json.dumps(payload).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        url = urlparse(self.path)
        q = {k: v[0] for k, v in parse_qs(url.query).items()}
        run = self.run
        try:
            if url.path == "/api/v1/query_range":
                t0 = time.perf_counter()
                res = query_range(run.tsdb, q["query"], int(q.get("start", 0)),
                                  int(q.get("end", run.end)), int(q.get("step", 60)))
                res["took_ms"] = round((time.perf_counter() - t0) * 1000, 2)
                return self._json({"status": "success", "data": res})
            if url.path == "/api/v1/golden":
                step = int(q.get("step", 60))
                out = {}
                for p in run.adapter.panels():
                    if p.signal in ("throughput", "latency", "saturation", "errors"):
                        out[p.signal] = {
                            "title": p.title, "unit": p.unit,
                            "queries": [{"label": qq.label, "expr": qq.expr,
                                         **query_range(run.tsdb, qq.expr, 0, run.end, step)}
                                        for qq in p.queries]}
                return self._json({"status": "success", "data": out})
            if url.path == "/api/v1/alerts":
                return self._json({"status": "success",
                                   "data": evaluate_all(run.adapter.alert_rules(), run.tsdb, 0, run.end)})
            if url.path == "/api/v1/traces":
                try:
                    lo, hi = float(q.get("start", 0)), float(q.get("end", run.end))
                    limit = int(q.get("limit", 1000))
                except ValueError:
                    return self._json({"status": "error", "error": "start, end and limit must be numbers"}, 400)
                want = q.get("status")
                items = [tr for tr in run.traces if lo <= tr["t"] <= hi
                         and (want is None or tr["status"] == want)]
                items.sort(key=lambda tr: (tr["t"], tr["id"]))
                return self._json({"status": "success", "data": items[:max(0, limit)],
                                   "total": len(items)})
            if url.path == "/api/v1/series":
                return self._json({"status": "success", "data": run.tsdb.stats()})
            if url.path == "/metrics":
                body = run.model.registry.exposition().encode()
                self.send_response(200)
                self.send_header("Content-Type", "text/plain; version=0.0.4")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
                return None
        except (KeyError, ValueError, QueryError) as e:
            return self._json({"status": "error", "error": str(e)}, 400)
        return super().do_GET()


def serve(run, site_dir, port=8000):
    handler = type("Handler", (_Handler,), {"run": run})
    httpd = ThreadingHTTPServer(("127.0.0.1", port), partial(handler, directory=str(site_dir)))
    print(f"serving on http://127.0.0.1:{port}  (Ctrl-C to stop)")
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
