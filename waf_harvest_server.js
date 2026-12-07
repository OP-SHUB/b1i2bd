// waf_harvest_server.js — PERSISTENT harvester: one Chrome, many mints.
// usage: node waf_harvest_server.js "<proxyTemplate with {sid}>" [lanesPerProcess=2]
// Prints ONE JSON line per jar: {"minted_ms":..,"harvested_at":..,"proxy_url":..,"cookies":[..]}
// Reuses the browser process across mints (context cycling ~0.3s vs 2-4s relaunch).
const { chromium } = require('playwright');
const os = require('os');

// Browser selection is env-configurable so this runs on desktop AND
// Termux/Android (where desktop Chrome does not exist):
//   WAF_BROWSER_CHANNEL  'chrome' (default) | 'chromium' (playwright build)
//   WAF_BROWSER_EXEC     path to a specific chromium/chrome binary
//   WAF_BROWSER_NO_SANDBOX  '1' = add --no-sandbox (needed in proot/termux)
const CHANNEL = process.env.WAF_BROWSER_CHANNEL || 'chrome';
const EXEC = process.env.WAF_BROWSER_EXEC || '';
const NOSANDBOX = process.env.WAF_BROWSER_NO_SANDBOX === '1' ||
                  os.platform() === 'android' ||
                  (process.env.PREFIX || '').includes('com.termux');

(async () => {
  const tmpl = process.argv[2] ||
    'http://zxdbcl8uqj-session-{sid}:zk42gc9wpy@lite.flashproxy.io:6969';
  const PAR = parseInt(process.argv[3] || '2', 10);   // concurrent mints per process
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
})().catch((e) => { console.error('fatal ' + String(e).slice(0, 120)); process.exit(1); });
