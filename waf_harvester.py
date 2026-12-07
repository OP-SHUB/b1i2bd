# waf_harvester.py — STANDALONE WAF jar harvester (separate process).
#
# ONE persistent Chrome runs PAR concurrent mint contexts — jars land
# back-to-back (as one finishes the next starts, ~2-5s apart) with a single
# browser launch instead of one-per-lane. Every minted jar is delivered:
#   SERVER_URL set -> POST to the waf_server API (remote pool)
#   SERVER_URL empty -> append to waf_tokens.txt (local txt mode)
#
# usage:  python waf_harvester.py [par]
# env:     WAF_PROXY_T, WAF_HARVEST_SERVERS, WAF_HARVEST_PAR,
#          WAF_SERVER_URL, WAF_JAR_TTL, WAF_BROWSER_CHANNEL,
#          WAF_BROWSER_EXEC, WAF_BROWSER_NO_SANDBOX
import os, sys, json, time, random, subprocess, threading
from collections import deque
try:
    from curl_cffi import requests as _cr
except Exception:
    _cr = None   # Termux: dlopen can fail — POST falls back to urllib

import urllib.request as _ureq

HERE = os.path.dirname(os.path.abspath(__file__))
PROXY_T = os.environ.get(
    "WAF_PROXY_T",
    "http://zxdbcl8uqj-session-{sid}:zk42gc9wpy@lite.flashproxy.io:6969")
SERVER_URL = os.environ.get("WAF_SERVER_URL", "")
TOKENS_TXT = os.path.join(HERE, "waf_tokens.txt")
SERVER_JS = os.path.join(HERE, "waf_harvest_server.js")
if os.path.exists("/opt/chrome/chrome") and not os.environ.get("WAF_BROWSER_EXEC"):
    os.environ["WAF_BROWSER_EXEC"] = "/opt/chrome/chrome"   # VPS chrome-for-testing
_WAF_CHROME_AUTO = True
# Embedded fallback: the harvester writes this itself so a single copied
# waf_harvester.py works on any device (Termux/phone) without missing files.
_HARVEST_JS_SRC = r'''// waf_harvest_server.js - PERSISTENT harvester: one Chrome, many mints.
// Prints ONE JSON line per jar (minted_ms, harvested_at, proxy_url, cookies).
const { chromium } = require('playwright');
const os = require('os');
const CHANNEL = process.env.WAF_BROWSER_CHANNEL || 'chrome';
const EXEC = process.env.WAF_BROWSER_EXEC || '';
const NOSANDBOX = process.env.WAF_BROWSER_NO_SANDBOX === '1' ||
                  os.platform() === 'android' ||
                  (process.env.PREFIX || '').includes('com.termux');
(async () => {
  const tmpl = process.argv[2] ||
    'http://zxdbcl8uqj-session-{sid}:zk42gc9wpy@lite.flashproxy.io:6969';
  const PAR = parseInt(process.argv[3] || '2', 10);
  const args = ['--disable-blink-features=AutomationControlled'];
  if (NOSANDBOX) args.push('--no-sandbox', '--disable-dev-shm-usage');
  const launchOpts = { headless: true, args };
  if (CHANNEL && CHANNEL !== 'chromium') launchOpts.channel = CHANNEL;
  if (EXEC) launchOpts.executablePath = EXEC;
  const browser = await chromium.launch(launchOpts);
  async function mintOnce(idx) {
    const sid = 'srv' + idx + Math.random().toString(36).slice(2, 8);
    const u = new URL(tmpl.replace('{sid}', sid));
    const proxy = { server: u.origin, username: decodeURIComponent(u.username),
                    password: decodeURIComponent(u.password) };
    const t0 = Date.now();
    let ctx = null;
    try {
      ctx = await browser.newContext({ proxy, viewport: null, locale: 'en-US',
                                       timezoneId: 'Asia/Manila' });
      const page = await ctx.newPage();
      await page.goto('https://mtacc.mobilelegends.com/v3.0/inapp/login-new',
        { waitUntil: 'commit', timeout: 25000 }).catch(() => {});
      let minted = -1;
      for (let i = 0; i < 80; i++) {
        try {
          if ((await ctx.cookies()).some((c) => c.name === 'ssxmod_itna')) {
            minted = Date.now() - t0; break;
          }
        } catch (_) {}
        await page.waitForTimeout(120);
      }
      if (minted > 0) {
        const cookies = await ctx.cookies();
        const line = JSON.stringify({ minted_ms: minted,
          harvested_at: Date.now(),
          proxy_url: tmpl.replace('{sid}', sid),
          cookies: cookies.map((c) => ({ name: c.name, value: c.value,
                                         domain: c.domain, path: c.path })) });
        console.log(line);
      }
    } catch (e) {
      console.error(JSON.stringify({ err: String(e).slice(0, 90) }));
    } finally {
      try { if (ctx) await ctx.close(); } catch (_) {}
    }
  }
  let idx = 0;
  async function lane(laneIdx) {
    while (true) {
      await mintOnce(laneIdx * 1000 + (idx++));
    }
  }
  const lanes = [];
  for (let i = 0; i < PAR; i++) lanes.push(lane(i));
  await Promise.all(lanes);
})().catch((e) => { console.error('fatal ' + String(e).slice(0, 120)); process.exit(1); });'''
# PAR: concurrent mint contexts inside ONE Chrome. 3 keeps jars landing
# every ~2-5s with a single browser launch (the old 3-lane setup paid 3
# launches and the same concurrency).
PAR = max(1, int(sys.argv[1]) if len(sys.argv) > 1 else
          int(os.environ.get("WAF_HARVEST_PAR", "2")))
SERVERS = max(1, int(os.environ.get("WAF_HARVEST_SERVERS", "3") or 3))
WARMUP = max(1, int(os.environ.get("WAF_HARVEST_WARMUP", "4")))
JAR_TTL = float(os.environ.get("WAF_JAR_TTL", "90"))
POOL = os.environ.get("WAF_JAR_POOL_DIR", os.path.join(HERE, "waf_jar_pool"))

os.makedirs(POOL, exist_ok=True)
_lock = threading.Lock()
_mint_ts = deque(maxlen=400)
_delivered = [0]
_failed = [0]


def fresh_count():
    now = time.time()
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


def write_jar(j):
    fn = os.path.join(POOL, "jar_%d_%s.json" % (j["harvested_at"], random.randint(1000, 9999)))
    tmp = fn + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(j, f)
    os.replace(tmp, fn)


def append_token_txt(j):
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


def deliver(j):
    """3 attempts, visible errors — a silent drop loses the jar."""
    last = None
    for att in range(3):
        try:
            if SERVER_URL:
                payload = json.dumps(j).encode()
                if _cr is not None:
                    s = _cr.Session(impersonate="chrome131", verify=False)
                    r = s.post(SERVER_URL.rstrip("/") + "/jar", data=payload,
                               headers={"Content-Type": "application/json"},
                               timeout=20)
                    s.close()
                    if r.status_code == 200:
                        return True
                    last = "http %d: %s" % (r.status_code, (r.text or "")[:60])
                    time.sleep(1)
                    continue
                req = _ureq.Request(SERVER_URL.rstrip("/") + "/jar",
                                    data=payload,
                                    headers={"Content-Type": "application/json"})
                with _ureq.urlopen(req, timeout=20) as resp:
                    if resp.status == 200:
                        return True
                    last = "http %d" % resp.status
                time.sleep(1)
                continue
            append_token_txt(j)
            return True
        except Exception as e:
            last = "%s: %s" % (type(e).__name__, str(e)[:70])
            time.sleep(1)
    print("[harvest] DELIVER FAILED x3: %s" % last, flush=True)
    return False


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
    now = time.time()
    with _lock:
        rate = len([t for t in _mint_ts if now - t < 60])
    try:
        json.dump({"available_fresh": fresh_count(), "pool_total": count_pool(),
                   "minted_total": len(_mint_ts), "jars_per_min": rate,
                   "par": PAR, "servers": SERVERS, "ts": now},
                  open(os.path.join(POOL, "..", "waf_pool_status.json"), "w"))
    except Exception:
        pass


def dash_loop():
    while True:
        time.sleep(5)
        with _lock:
            minted = len(_mint_ts)
        now = time.time()
        rate = len([t for t in _mint_ts if now - t < 60])
        print("[dash] jars_avail=%d | minted=%d (%.1f jars/min) | delivered=%d "
              "failed=%d | par=%d servers=%d" %
              (fresh_count(), minted, rate, _delivered[0], _failed[0],
               PAR, SERVERS), flush=True)
        write_status()
        clean_pool()


def _find_chrome():
    """Known Chrome/Chromium binaries on Linux boxes (VPS chrome-for-testing,
    distro chromium, google-chrome)."""
    for p in ("/opt/chrome/chrome", "/usr/bin/google-chrome",
              "/usr/bin/google-chrome-stable", "/usr/bin/chromium",
              "/usr/bin/chromium-browser", "/snap/bin/chromium"):
        if os.path.exists(p):
            return p
    return None


def _npm_install(pkg):
    print("[setup] npm install %s (one-time, ~30s)..." % pkg, flush=True)
    try:
        subprocess.run(["npm", "install", pkg, "--no-audit", "--no-fund"],
                       cwd=HERE, timeout=300)
        print("[setup] npm install done", flush=True)
        return True
    except Exception as e:
        print("[setup] npm install failed: %s" % str(e)[:100], flush=True)
        return False


def _setup_browser_deps(err_tail):
    """Error-driven auto-setup: missing playwright npm pkg, missing browser
    binary, or missing system libs — each gets its own one-time fix."""
    if "Cannot find module" in err_tail and "playwright" in err_tail:
        if _npm_install("playwright"):
            return "npm-playwright"
    if "Executable doesn't exist" in err_tail or ("chromium" in err_tail.lower()
                                                  and "install" in err_tail.lower()):
        chrome = _find_chrome()
        if chrome:
            return "exec:" + chrome
        print("[setup] playwright chromium download (~170MB)...", flush=True)
        try:
            subprocess.run(["npx", "playwright", "install", "chromium"],
                           cwd=HERE, timeout=900)
            return "npx-chromium"
        except Exception as e:
            print("[setup] npx install failed: %s" % str(e)[:100], flush=True)
    return None


def server_loop(idx):
    """One persistent-Chrome harvest server (PAR concurrent mints inside).
    Auto-heals: installs playwright / finds Chrome binaries on first run."""
    backoff = 2
    extra_env = {}
    while True:
        env = dict(os.environ)
        env.setdefault("WAF_BROWSER_CHANNEL",
                       "chromium" if _is_termux() else "chrome")
        if _is_termux():
            env["WAF_BROWSER_NO_SANDBOX"] = "1"
        env.update(extra_env)
        try:
            proc = subprocess.Popen(
                ["node", SERVER_JS, PROXY_T, str(PAR)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, encoding="utf-8", errors="replace", env=env)
        except FileNotFoundError:
            print("[server%d] node not found - install nodejs", flush=True)
            time.sleep(30)
            continue
        except Exception as e:
            print("[server%d] spawn err %s" % (idx, str(e)[:80]), flush=True)
            time.sleep(backoff)
            backoff = min(30, backoff * 2)
            continue
        backoff = 2
        for line in proc.stdout:
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                j = json.loads(line)
            except Exception:
                continue
            if j.get("minted_ms", -1) > 0 and j.get("cookies"):
                with _lock:
                    _mint_ts.append(time.time())
                if deliver(j):
                    write_jar(j)
                    with _lock:
                        _delivered[0] += 1
                    print("[harvest%d] jar mint=%dms delivered=%d" %
                          (idx, j["minted_ms"], _delivered[0]), flush=True)
                else:
                    with _lock:
                        _failed[0] += 1
            elif '"err"' in line:
                print("[harvest%d] %s" % (idx, line[:120]), flush=True)
        proc.wait()
        err_tail = ""
        try:
            err_tail = (proc.stderr.read() or "")[-600:]
        except Exception:
            pass
        print("[server%d] exited rc=%s | %s" %
              (idx, proc.returncode, err_tail.replace("\n", " ")[:260]),
              flush=True)
        # AUTO-SETUP: react to the exact failure so the next spawn works
        fix = _setup_browser_deps(err_tail)
        if fix == "npm-playwright":
            backoff = 2                       # fixed: retry immediately
        elif fix and fix.startswith("exec:"):
            extra_env["WAF_BROWSER_EXEC"] = fix.split("exec:", 1)[1]
            backoff = 2
        else:
            print("[server%d] restarting in %ds" % (idx, backoff), flush=True)
            time.sleep(backoff)
            backoff = min(30, backoff * 2)



def _is_termux():
    return ("com.termux" in os.environ.get("PREFIX", "")
            or os.path.isdir("/data/data/com.termux"))


if __name__ == "__main__":
    print("[harvester] standalone: par=%d servers=%d deliver=%s pool=%s" %
          (PAR, SERVERS, "server" if SERVER_URL else "txt", POOL), flush=True)
    # self-contained: write the harvest server JS if the device is missing it
    if not os.path.exists(SERVER_JS):
        try:
            with open(SERVER_JS, "w", encoding="utf-8") as f:
                f.write(_HARVEST_JS_SRC)
            print("[harvester] wrote %s (embedded)" % os.path.basename(SERVER_JS),
                  flush=True)
        except Exception as e:
            print("[harvester] CANNOT write %s: %s" %
                  (SERVER_JS, str(e)[:80]), flush=True)
    threading.Thread(target=dash_loop, daemon=True).start()
    ths = [threading.Thread(target=server_loop, args=(i,), daemon=True)
           for i in range(SERVERS)]
    for t in ths:
        t.start()
    # warmup: block until the pool is pre-filled (consumers never wait)
    deadline = time.time() + 120
    while fresh_count() < WARMUP and time.time() < deadline:
        time.sleep(1)
    print("[harvester] warmup done: fresh=%d jars" % fresh_count(), flush=True)
    try:
        while True:
            time.sleep(30)
    except KeyboardInterrupt:
        print("[harvester] stopping", flush=True)
