"""t001_api.py - local/cloud API broker between the standalone T001 solver and vmbackup.

Flow:
  vmbackup POST /api/request {body}            -> {id, status}
  solver  GET  /api/solver/next                -> {id, body} | 204
  solver  POST /api/solver/result {id, ok, u_atoken, u_asig, error, attempts}
  vmbackup GET /api/cert/<id>                  -> cert (single claim) or status
  health  GET  / or /api/health                -> 200 JSON

No node.exe and no browser here; stdlib ThreadingHTTPServer only. Render-ready:
PORT env binds 0.0.0.0:PORT; GET / is a 200 health check.
"""
import argparse
import json
import os
import sys
import threading
import time
import uuid
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.stdout.reconfigure(encoding="utf-8", errors="replace")


class JobStore:
    def __init__(self, lease_seconds=90.0):
        self.lock = threading.Lock()
        self.jobs = {}
        self.pending = deque()
        self.lease_seconds = float(lease_seconds)

    def request(self, body):
        body = str(body or "")
        if not body:
            raise ValueError("empty body")
        now = time.time()
        with self.lock:
            self._requeue_expired(now)
            for j in self.jobs.values():
                if j.get("body") != body:
                    continue
                if j.get("status") in ("pending", "solving"):
                    return {"id": j["id"], "status": j["status"]}
                if j.get("status") == "done" and not j.get("claimed"):
                    return {"id": j["id"], "status": "done"}
            jid = uuid.uuid4().hex
            job = {"id": jid, "body": body, "status": "pending",
                   "created": now, "started": 0.0, "claimed": False,
                   "ok": None, "u_atoken": None, "u_asig": None,
                   "error": None, "attempts": 0}
            self.jobs[jid] = job
            self.pending.append(jid)
            return {"id": jid, "status": "pending"}

    def _requeue_expired(self, now):
        if self.lease_seconds <= 0:
            return
        for j in self.jobs.values():
            if j.get("status") == "solving" and \
                    now - float(j.get("started") or 0) > self.lease_seconds:
                j["status"] = "pending"
                j["started"] = 0.0
                self.pending.append(j["id"])

    def solver_next(self):
        now = time.time()
        with self.lock:
            self._requeue_expired(now)
            while self.pending:
                jid = self.pending.popleft()
                j = self.jobs.get(jid)
                if not j or j.get("status") != "pending":
                    continue
                j["status"] = "solving"
                j["started"] = now
                return {"id": j["id"], "body": j["body"]}
        return None

    def solver_result(self, payload):
        jid = str(payload.get("id") or "")
        with self.lock:
            j = self.jobs.get(jid)
            if not j:
                return False, "unknown job"
            ok = bool(payload.get("ok"))
            j["ok"] = ok
            j["status"] = "done" if ok else "failed"
            j["u_atoken"] = payload.get("u_atoken")
            j["u_asig"] = payload.get("u_asig")
            j["error"] = payload.get("error")
            j["attempts"] = payload.get("attempts", 0)
            j["finished"] = time.time()
            return True, None

    def cert(self, jid):
        with self.lock:
            j = self.jobs.get(jid)
            if not j:
                return 404, {"status": "missing", "error": "unknown job"}
            st = j.get("status")
            if st in ("pending", "solving"):
                return 200, {"id": jid, "status": st}
            if st == "failed":
                return 200, {"id": jid, "status": "failed",
                             "ok": False, "error": j.get("error"),
                             "attempts": j.get("attempts", 0)}
            if st == "done":
                if j.get("claimed"):
                    return 410, {"id": jid, "status": "claimed",
                                 "error": "cert already claimed"}
                j["claimed"] = True
                return 200, {"id": jid, "status": "done", "ok": True,
                             "u_atoken": j.get("u_atoken"),
                             "u_asig": j.get("u_asig"),
                             "attempts": j.get("attempts", 0)}
            return 500, {"id": jid, "status": st}

    def status(self):
        with self.lock:
            self._requeue_expired(time.time())
            counts = {}
            for j in self.jobs.values():
                st = j.get("status")
                if st == "done" and j.get("claimed"):
                    st = "claimed"
                counts[st] = counts.get(st, 0) + 1
            return {"jobs": len(self.jobs), "pending": len(self.pending),
                    "counts": counts}


STORE = None
API_KEY = ""


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        return

    def _json(self, code, obj):
        data = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        try:
            self.wfile.write(data)
        except Exception:
            pass

    def _empty(self, code=204):
        self.send_response(code)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def _auth_ok(self):
        if not API_KEY:
            return True
        return self.headers.get("X-API-Key", "") == API_KEY

    def _read_json(self):
        try:
            n = int(self.headers.get("Content-Length", "0") or 0)
        except Exception:
            n = 0
        raw = self.rfile.read(n) if n > 0 else b""
        if not raw:
            return {}
        return json.loads(raw.decode("utf-8", errors="replace"))

    def do_GET(self):
        if not self._auth_ok():
            return self._json(401, {"error": "unauthorized"})
        path = self.path.split("?", 1)[0]
        if path == "/api/solver/next":
            job = STORE.solver_next()
            if not job:
                return self._empty(204)
            return self._json(200, job)
        if path.startswith("/api/cert/"):
            jid = path[len("/api/cert/"):].strip("/")
            code, obj = STORE.cert(jid)
            return self._json(code, obj)
        if path == "/api/status" or path == "/api/health":
            st = STORE.status()
            st["ok"] = True
            return self._json(200, st)
        if path == "/" or path == "/health" or path == "/healthz":
            return self._json(200, {"ok": True, "service": "t001-api"})
        return self._json(404, {"error": "not found"})

    def do_POST(self):
        if not self._auth_ok():
            return self._json(401, {"error": "unauthorized"})
        path = self.path.split("?", 1)[0]
        try:
            payload = self._read_json()
        except Exception as e:
            return self._json(400, {"error": "bad json: %s" % str(e)[:80]})
        if path == "/api/request":
            try:
                res = STORE.request(payload.get("body"))
            except Exception as e:
                return self._json(400, {"error": str(e)[:120]})
            return self._json(200, res)
        if path == "/api/solver/result":
            ok, err = STORE.solver_result(payload)
            if not ok:
                return self._json(404, {"ok": False, "error": err})
            return self._json(200, {"ok": True})
        if path == "/api/status":
            st = STORE.status()
            st["ok"] = True
            return self._json(200, st)
        return self._json(404, {"error": "not found"})


def main():
    global STORE, API_KEY
    ap = argparse.ArgumentParser()
    default_host = (os.environ.get("T001_API_HOST")
                    or ("0.0.0.0" if os.environ.get("PORT") else "127.0.0.1"))
    default_port = int(os.environ.get("T001_API_PORT")
                       or os.environ.get("PORT") or "8787")
    ap.add_argument("--host", default=default_host)
    ap.add_argument("--port", type=int, default=default_port)
    ap.add_argument("--key", default=os.environ.get("T001_API_KEY", ""))
    ap.add_argument("--lease", type=float,
                    default=float(os.environ.get("T001_LEASE_SECONDS", "90") or 90))
    args = ap.parse_args()
    API_KEY = args.key or ""
    STORE = JobStore(lease_seconds=args.lease)
    srv = ThreadingHTTPServer((args.host, args.port), Handler)
    srv.daemon_threads = True

    def on_sig(signum, frame):
        try:
            srv.shutdown()
        except Exception:
            pass
        os._exit(0)
    try:
        import signal
        signal.signal(signal.SIGINT, on_sig)
        signal.signal(signal.SIGTERM, on_sig)
    except Exception:
        pass
    print("[t001-api] listening on http://%s:%d" % (args.host, args.port),
          flush=True)
    try:
        srv.serve_forever(poll_interval=0.2)
    except KeyboardInterrupt:
        pass
    finally:
        try:
            srv.server_close()
        except Exception:
            pass


if __name__ == "__main__":
    main()
