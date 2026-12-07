# waf_server.py — WAF jar pool API.
#
# The standalone harvester POSTs minted jars here; vmbackup's jar lane GETs
# fresh jars and reports consumed/dead tokens; the dashboard reads /status.
#
# Endpoints:
#   POST /jar              {"minted_ms","harvested_at","proxy_url","cookies"}   (harvester)
#   GET  /jars?count=N     -> {"jars":[{id, cookies, harvested_at}]}            (consumer)
#   POST /cut              {"ids":[...]}   remove consumed/dead tokens          (consumer)
#   POST /consumer_stats   {"ops","verdicts","valid","invalid","bad",...}       (vmbackup dash)
#   GET  /status           -> {"available","fresh","handed","minted","depleted",
#                               "consumer":{...}}                               (dashboard)
#
# env: WAF_SERVER_HOST (default 127.0.0.1), WAF_SERVER_PORT (default 8777),
#      WAF_SERVER_KEY (optional X-Api-Key), WAF_SERVER_JAR_OPS (default 12),
#      WAF_SERVER_JAR_AGE (default 100s)
import os, json, time, random, threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

HOST = os.environ.get("WAF_SERVER_HOST", "0.0.0.0")
# Render sets PORT; local runs fall back to 8777
PORT = int(os.environ.get("PORT", os.environ.get("WAF_SERVER_PORT", "8777")))
KEY = os.environ.get("WAF_SERVER_KEY", "")
JAR_OPS = int(os.environ.get("WAF_SERVER_JAR_OPS", "12"))
JAR_AGE = float(os.environ.get("WAF_SERVER_JAR_AGE", "100"))

_lock = threading.Lock()
_jars = []            # [{id, cookies, proxy_url, harvested_ms, handed}]
_minted = [0]
_depleted = [0]       # tokens CUT by the consumer (dead/challenge)
_expired = [0]        # tokens removed by age sweep (never fully used)
_consumer = {}


def _fresh():
    now = time.time()
    return [j for j in _jars
            if now - j["harvested_ms"] / 1000.0 < JAR_AGE
            and j["handed"] < JAR_OPS]


def _sweep():
    now = time.time()
    keep = []
    for j in _jars:
        age_ok = now - j["harvested_ms"] / 1000.0 < JAR_AGE
        ops_ok = j["handed"] < JAR_OPS
        if age_ok and ops_ok:
            keep.append(j)
        elif not age_ok:
            _expired[0] += 1            # token expired unused/underused
        # ops_ok False + age_ok: fully consumed -> silently dropped
    _jars[:] = keep


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _auth(self):
        return (not KEY) or self.headers.get("X-Api-Key", "") == KEY

    def do_GET(self):
        u = urlparse(self.path)
        if u.path == "/":
            return self._send(200, {"ok": True, "service": "waf-jar-pool",
                                    "endpoints": ["/jars?count=N", "/status"]})
        if u.path == "/jars":
            if not self._auth():
                return self._send(403, {"error": "bad key"})
            n = min(10, max(1, int(parse_qs(u.query).get("count", ["1"])[0])))
            with _lock:
                _sweep()
                fresh = sorted(_fresh(), key=lambda j: j["harvested_ms"],
                               reverse=True)[:n]
                out = []
                for j in fresh:
                    j["handed"] += 1
                    out.append({"id": j["id"], "cookies": j["cookies"],
                                "harvested_at": j["harvested_ms"]})
                if _jars and _fresh() == []:
                    _sweep()
            return self._send(200, {"jars": out})
        if u.path == "/status":
            with _lock:
                _sweep()
                fresh = len(_fresh())
                handed = sum(j["handed"] for j in _jars)
                st = {"available": len(_jars), "fresh": fresh,
                      "handed": handed, "minted": _minted[0],
                      "depleted": _depleted[0], "expired": _expired[0],
                      "dead": _depleted[0] + _expired[0],
                      "jar_ops": JAR_OPS, "jar_age_s": JAR_AGE,
                      "consumer": dict(_consumer), "ts": time.time()}
            return self._send(200, st)
        return self._send(404, {"error": "not found"})

    def do_POST(self):
        u = urlparse(self.path)
        if not self._auth():
            return self._send(403, {"error": "bad key"})
        try:
            ln = int(self.headers.get("Content-Length", "0"))
            data = json.loads(self.rfile.read(ln) or b"{}")
        except Exception:
            return self._send(400, {"error": "bad json"})
        if u.path == "/jar":
            if not data.get("cookies"):
                return self._send(400, {"error": "no cookies"})
            with _lock:
                jid = "%d_%d" % (int(data.get("harvested_at", time.time() * 1000)),
                                 random.randint(1000, 9999))
                _jars.append({"id": jid, "cookies": data["cookies"],
                              "proxy_url": data.get("proxy_url", ""),
                              "harvested_ms": int(data.get("harvested_at",
                                                           time.time() * 1000)),
                              "handed": 0})
                _minted[0] += 1
                n = len(_jars)
            return self._send(200, {"ok": True, "id": jid, "available": n})
        if u.path == "/cut":
            ids = set(data.get("ids") or [])
            with _lock:
                before = len(_jars)
                _jars[:] = [j for j in _jars if j["id"] not in ids]
                cut = before - len(_jars)
                _depleted[0] += cut
            return self._send(200, {"ok": True, "cut": cut})
        if u.path == "/consumer_stats":
            with _lock:
                _consumer.update(data)
                _consumer["ts"] = time.time()
            return self._send(200, {"ok": True})
        return self._send(404, {"error": "not found"})


if __name__ == "__main__":
    print("[waf-server] http://%s:%d  jar_ops=%d jar_age=%.0fs%s" %
          (HOST, PORT, JAR_OPS, JAR_AGE, " (key set)" if KEY else ""),
          flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
