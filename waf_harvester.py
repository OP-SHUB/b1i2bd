# waf_harvester.py — STANDALONE WAF jar harvester (separate process).
#
# Runs forever. Spawns persistent-Chrome harvest servers (one Chrome per
# lane, context cycling ~0.3s) and writes every minted jar to a shared pool
# folder as jar_<ts>_<rand>.json. Consumers (vmbackup's jar lane, or any
# checker) read jars from that pool.
#
# POOL-TARGET REGULATION: lanes only mint when the fresh-jar pool is below
# WAF_POOL_TARGET — no wasted mints when consumers are slow. A dashboard
# thread prints live pool stats every 5s and writes waf_pool_status.json.
#
# usage:  python waf_harvester.py [lanes]
# env:     WAF_PROXY_T, WAF_JAR_POOL_DIR, WAF_POOL_TARGET, WAF_HARVEST_PAR
import os, sys, json, time, random, subprocess, threading
from collections import deque
from curl_cffi import requests as _cr

HERE = os.path.dirname(os.path.abspath(__file__))
PROXY_T = os.environ.get(
    "WAF_PROXY_T",
    "http://zxdbcl8uqj-session-{sid}:zk42gc9wpy@lite.flashproxy.io:6969")
# SERVER MODE (recommended): POST jars to the waf_server API so vmbackup can
# pull them from anywhere. Empty = local txt mode (waf_tokens.txt).
SERVER_URL = os.environ.get("WAF_SERVER_URL", "https://waf-harvester.onrender.com/")
POOL = os.environ.get("WAF_JAR_POOL_DIR", os.path.join(HERE, "waf_jar_pool"))
TOKENS_TXT = os.path.join(HERE, "waf_tokens.txt")
LANES = max(1, int(sys.argv[1]) if len(sys.argv) > 1 else
            int(os.environ.get("WAF_HARVEST_LANES", "2")))
# Concurrent mints per Chrome process. MEASURED on this 4-core box: 2
# processes x 1 mint = 13-20 jars/min with NO CPU lag while a consumer runs;
# 6 concurrent mints (PAR 2-3 x 3 lanes) saturate the cores and lag the whole
# machine. The pool-target regulator keeps supply above demand anyway, so
# low concurrency is free — raise only on bigger machines.
PAR = max(1, int(os.environ.get("WAF_HARVEST_PAR", "1")))
WARMUP = max(0, int(os.environ.get("WAF_HARVEST_WARMUP", "3")))
SERVER_JS = os.path.join(HERE, "waf_harvest_server.js")
JAR_TTL = float(os.environ.get("WAF_JAR_TTL", "90"))
TARGET = max(1, int(os.environ.get("WAF_POOL_TARGET", "5")))

os.makedirs(POOL, exist_ok=True)
TOKENS_TXT = os.path.join(HERE, "waf_tokens.txt")
_mint_ts = deque(maxlen=200)          # timestamps of mints (rate calc)
_lock = threading.Lock()


def append_token_txt(j):
    """Deliver the jar: POST to the waf_server API when SERVER_URL is set,
    else append to waf_tokens.txt (local txt mode).
    txt line: <id>|<harvested_ms>|ssxmod_itna=<v>|ssxmod_itna2=<v>"""
    if SERVER_URL:
        try:
            s = _cr.Session(impersonate="chrome131", verify=False)
            r = s.post(SERVER_URL.rstrip("/") + "/jar", json=j, timeout=10)
            s.close()
            return r.status_code == 200
        except Exception:
            return False
    tid = "%d_%d" % (j["harvested_at"], random.randint(1000, 9999))
    parts = [tid, str(j["harvested_at"])]
    for c in j.get("cookies", []):
        if c.get("name") in ("ssxmod_itna", "ssxmod_itna2"):
            parts.append("%s=%s" % (c["name"], c["value"]))
    try:
        with open(TOKENS_TXT, "a", encoding="utf-8") as f:
            f.write("|".join(parts) + "\n")
    except Exception:
        pass


_fresh_cache = [0.0, 0]


def fresh_count():
    """Fresh jars AVAILABLE for consumers. SERVER mode: ask the waf_server
    /status (cached 1s) — the local pool dir is empty in server mode, and
    counting it would blind the regulator into over-minting (35 jars/25s,
    CPU saturation measured). TXT mode: count local pool files < 45s old."""
    now = time.time()
    if SERVER_URL:
        if now - _fresh_cache[0] < 1.0:
            return _fresh_cache[1]
        n = 0
        try:
            s = _cr.Session(impersonate="chrome131", verify=False)
            r = s.get(SERVER_URL.rstrip("/") + "/status", timeout=5)
            s.close()
            n = int(json.loads(r.text or "{}").get("available", 0))
        except Exception:
            n = 0
        _fresh_cache[0] = now
        _fresh_cache[1] = n
        return n
    n = 0
    try:
        for name in os.listdir(POOL):
            if not name.startswith("jar_"):
                continue
            try:
                if now - os.path.getmtime(os.path.join(POOL, name)) < 45:
                    n += 1
            except OSError:
                pass
    except OSError:
        pass
    return n


def count_pool():
    try:
        return len([n for n in os.listdir(POOL) if n.startswith("jar_")])
    except OSError:
        return 0


def write_jar(j):
    fn = os.path.join(POOL, "jar_%d_%s.json" % (j["harvested_at"], random.randint(1000, 9999)))
    tmp = fn + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(j, f)
    os.replace(tmp, fn)


def append_token_txt(j):
    """Append the token line for vmbackup's consumer lane.
    Line: <id>|<harvested_ms>|ssxmod_itna=<v>|ssxmod_itna2=<v>"""
    tid = "%d_%d" % (j["harvested_at"], random.randint(1000, 9999))
    parts = [tid, str(j["harvested_at"])]
    for c in j.get("cookies", []):
        if c.get("name") in ("ssxmod_itna", "ssxmod_itna2"):
            parts.append("%s=%s" % (c["name"], c["value"]))
    try:
        with open(TOKENS_TXT, "a", encoding="utf-8") as f:
            f.write("|".join(parts) + "\n")
    except Exception:
        pass


def clean_pool():
    now = time.time()
    try:
        for name in os.listdir(POOL):
            if not name.startswith("jar_"):
                continue
            p = os.path.join(POOL, name)
            try:
                if now - os.path.getmtime(p) > JAR_TTL:
                    os.remove(p)
            except OSError:
                pass
    except OSError:
        pass


def write_status():
    try:
        with _lock:
            mint_ts = list(_mint_ts)
        now = time.time()
        rate = len([t for t in mint_ts if now - t < 60])  # jars in last 60s
        json.dump({"available_fresh": fresh_count(), "pool_total": count_pool(),
                   "minted_total": len(mint_ts), "jars_per_min": rate * 60 / 60.0,
                   "lanes": LANES, "par": PAR, "target": TARGET, "ts": now},
                  open(os.path.join(POOL, "..", "waf_pool_status.json"), "w"))
    except Exception:
        pass


def dash_loop():
    """THE dashboard (runs in the harvester): mint rate + pool availability +
    the consumer's live consumption. In SERVER mode the consumer stats come
    from the waf_server /status endpoint; in txt mode from the local file."""
    consumer_file = os.path.join(HERE, "waf_lane_status.json")
    while True:
        time.sleep(3)
        with _lock:
            minted = len(_mint_ts)
        now = time.time()
        rate = len([t for t in list(_mint_ts) if now - t < 60])
        avail = fresh_count()
        line = ("[dash] jars_avail=%d/%d | minted=%d (%.1f jars/min) | "
                "lanes=%d par=%d" % (avail, TARGET, minted, rate, LANES, PAR))
        if SERVER_URL:
            try:
                s = _cr.Session(impersonate="chrome131", verify=False)
                r = s.get(SERVER_URL.rstrip("/") + "/status", timeout=8)
                s.close()
                st = json.loads(r.text or "{}")
                cst = st.get("consumer", {})
                if now - cst.get("ts", 0) < 20:
                    line += (" | CONSUMER: ops=%d verdicts=%d (%.0f/min) "
                             "valid=%d invalid=%d bad=%d"
                             % (cst.get("ops", 0), cst.get("verdicts", 0),
                                cst.get("verdicts_per_min", 0),
                                cst.get("valid", 0), cst.get("invalid", 0),
                                cst.get("bad", 0)))
            except Exception:
                pass
        else:
            try:
                c = json.load(open(consumer_file, encoding="utf-8"))
                if time.time() - c.get("ts", 0) < 20:
                    line += (" | CONSUMER: ops=%d verdicts=%d (%.0f/min) "
                             "valid=%d invalid=%d bad=%d depleted=%d"
                             % (c.get("ops", 0), c.get("verdicts", 0),
                                c.get("verdicts_per_min", 0), c.get("valid", 0),
                                c.get("invalid", 0), c.get("bad", 0),
                                c.get("jars_depleted", 0)))
                else:
                    line += " | CONSUMER: idle"
            except Exception:
                pass
        print(line, flush=True)
        write_status()


def lane(idx):
    while True:
        # POOL-TARGET: mint only when the fresh pool is below target — no
        # wasted mints (each jar costs proxy traffic + CPU) when consumers
        # are slow. Wait when stocked.
        if fresh_count() >= TARGET:
            time.sleep(1.0)
            continue
        try:
            proc = subprocess.Popen(
                ["node", SERVER_JS, PROXY_T, str(PAR)],
                stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                text=True, encoding="utf-8", errors="replace")
            for line in proc.stdout:
                line = line.strip()
                if not line.startswith("{"):
                    continue
                try:
                    j = json.loads(line)
                except Exception:
                    continue
                if j.get("minted_ms", -1) > 0 and j.get("cookies"):
                    j["_ts"] = time.time()
                    j["_uses"] = 0
                    write_jar(j)
                    append_token_txt(j)
                    with _lock:
                        _mint_ts.append(time.time())
                    clean_pool()
            proc.wait()
        except Exception as e:
            print("[harvester%d] err %s" % (idx, str(e)[:80]), flush=True)
        print("[harvester%d] server died - restarting" % idx, flush=True)
        time.sleep(2)


if __name__ == "__main__":
    print("[harvester] standalone: lanes=%d par=%d target=%d pool=%s" %
          (LANES, PAR, TARGET, POOL), flush=True)
    ths = [threading.Thread(target=lane, args=(i,), daemon=True)
           for i in range(LANES)]
    for t in ths:
        t.start()
    threading.Thread(target=dash_loop, daemon=True).start()
    # WARMUP: block until the pool is pre-filled so consumers never wait at
    # startup. Then keep the process alive.
    deadline = time.time() + 120
    while fresh_count() < WARMUP and time.time() < deadline:
        time.sleep(1)
    print("[harvester] warmup done: fresh=%d jars" % fresh_count(), flush=True)
    try:
        while True:
            time.sleep(30)
    except KeyboardInterrupt:
        print("[harvester] stopping", flush=True)
