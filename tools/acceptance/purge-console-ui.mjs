// acceptance 探针：ctrl Cache Purge 控制台端到端（headless Chrome + CDP）。
// 链路：webui/purge.html → NATS websocket cliCommand → 节点 agent
//       curl 节点本机 ai_ecer_go purge API → <fromNode>.webUI 回复 → 结果表。
// 需栈（本机演练，全部可用 .runtime/ 下临时产物）：
//   1. NATS broker 含 websocket + jetstream：
//      nats.conf: port 4222 + websocket{port:4223,no_tls:true,same_origin:false}
//      docker run -d --name ctrl-smoke-nats -p 127.0.0.1:4222:4222 \
//        -p 127.0.0.1:4223:4223 -v $PWD/nats.conf:/etc/nats/nats.conf:ro \
//        nats:2.10-alpine -c /etc/nats/nats.conf -js
//   2. agent：NODE_NAME=web116 NODE_ALIAS=cdn-all BROKER_ADDRESS=127.0.0.1:4222
//      CENTRAL_NODE_NAME=central START_PUB_HELLO=0 ENABLE_SOCKET=false ./ctrl
//   3. webui 静态服务：cd webui && go run . -port localhost:3310
//   4. ai_ecer_go API（含 strategy=all）:8099，REDIS_ADDR 指本机 PikiwiDB，
//      并预先播种 ecer:page:* / ecer:page:tag:* / ecer:api:* 各至少 1 个 key。
// 用法：node tools/acceptance/purge-console-ui.mjs [webuiBase] [purgeApiUrl]
// 端口 PURGE_PROBE_PORT 覆盖（默认 9361）；CHROME_BIN 覆盖浏览器路径。
import { spawn } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

const CHROME =
  process.env.CHROME_BIN ||
  join(
    process.env.HOME,
    ".cache/puppeteer/chrome/mac_arm-127.0.6533.72/chrome-mac-arm64/Google Chrome for Testing.app/Contents/MacOS/Google Chrome for Testing",
  );
const PORT = Number(process.env.PURGE_PROBE_PORT || 9361);
const BASE = process.argv[2] || "http://localhost:3310";
const API = process.argv[3] || "http://127.0.0.1:8099/api/v1/purge";

let fail = 0;
const check = (desc, got, want) => {
  if (JSON.stringify(got) === JSON.stringify(want)) console.log(`PASS: ${desc}`);
  else {
    console.log(`FAIL: ${desc} (got=${JSON.stringify(got)} want=${JSON.stringify(want)})`);
    fail = 1;
  }
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const profile = mkdtempSync(join(tmpdir(), "purge-smoke-"));
const chrome = spawn(
  CHROME,
  [
    "--headless=new",
    `--remote-debugging-port=${PORT}`,
    "--no-first-run",
    "--no-default-browser-check",
    `--user-data-dir=${profile}`,
    "--window-size=1280,900",
    "about:blank",
  ],
  { stdio: ["ignore", "ignore", "pipe"] },
);
let wsUrl = "";
chrome.stderr.on("data", (d) => {
  const m = String(d).match(/DevTools listening on (ws:\/\/\S+)/);
  if (m) wsUrl = m[1];
});

async function connect() {
  for (let i = 0; i < 100 && !wsUrl; i++) await sleep(100);
  if (!wsUrl) throw new Error("Chrome DevTools endpoint not found");
  const targets = await (await fetch(`http://127.0.0.1:${PORT}/json/list`)).json();
  const page = targets.find((t) => t.type === "page");
  const ws = new WebSocket(page.webSocketDebuggerUrl);
  await new Promise((res, rej) => {
    ws.onopen = res;
    ws.onerror = rej;
  });
  let id = 0;
  const pending = new Map();
  ws.onmessage = (ev) => {
    const msg = JSON.parse(ev.data);
    if (msg.id && pending.has(msg.id)) {
      pending.get(msg.id)(msg);
      pending.delete(msg.id);
    }
  };
  const send = (method, params = {}) =>
    new Promise((res, rej) => {
      const mid = ++id;
      pending.set(mid, (msg) =>
        msg.error ? rej(new Error(`${method}: ${JSON.stringify(msg.error)}`)) : res(msg.result),
      );
      ws.send(JSON.stringify({ id: mid, method, params }));
    });
  const ev = async (expression) => {
    const r = await send("Runtime.evaluate", { expression, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) {
      throw new Error(`eval: ${JSON.stringify(r.exceptionDetails.exception?.description || r.exceptionDetails.text)}`);
    }
    return r.result.value;
  };
  const waitFor = async (expr, timeout = 15000) => {
    const t0 = Date.now();
    for (;;) {
      if (await ev(expr)) return true;
      if (Date.now() - t0 > timeout) return false;
      await sleep(150);
    }
  };
  return { ws, send, ev, waitFor };
}

const rows = `JSON.stringify([...document.querySelectorAll('#purgeResults tr')].map(tr=>[...tr.children].map(td=>td.textContent)))`;

try {
  const { ws, send, ev, waitFor } = await connect();
  await send("Page.enable");
  await send("Runtime.enable");

  // 预置 settings（无 nkey，本机 broker 无鉴权）+ 自动确认 Purge Everything。
  await send("Page.addScriptToEvaluateOnNewDocument", {
    source: `
      localStorage.setItem("settings", JSON.stringify({
        natsServer: "ws://localhost:4223", defaultNode: "console",
        nkeysSeed: "", nkeysPublic: "", useNkeys: false, nkeysSeedRAW: null
      }));
      window.confirm = () => true;
    `,
  });

  await send("Page.navigate", { url: `${BASE}/purge.html` });
  check("1 shall 连接 NATS 成功", await waitFor(`document.getElementById('purgeConn').textContent.startsWith('Connected')`, 20000), true);

  // ── 2. tags 清理（别名 cdn-all → web116） ──
  await ev(`(()=>{
    document.getElementById('purgeNodes').value='cdn-all';
    document.getElementById('purgeApi').value=${JSON.stringify(API)};
    document.getElementById('purgeTags').value='corp:362617';
    document.getElementById('purgeSend').click();
  })()`);
  check("2 shall tags 经别名到达节点并回 OK", await waitFor(`document.getElementById('purgeStatus').textContent==='All nodes purged.'`, 20000), true);
  const tagRow = await ev(rows);
  check("2 shall 结果行 = cdn-all OK purged 数字", JSON.parse(tagRow).length === 1 && JSON.parse(tagRow)[0][0] === "cdn-all" && JSON.parse(tagRow)[0][1] === "OK" && /^\d+$/.test(String(JSON.parse(tagRow)[0][2])), true);

  // ── 3. urls + pikiwidb-page ──
  await ev(`(()=>{
    const mode=document.getElementById('purgeMode');
    mode.value='urls'; mode.dispatchEvent(new Event('change'));
    document.getElementById('purgeStrategy').value='pikiwidb-page';
    document.getElementById('purgeUrls').value='https://www.ecer.com/corp/smoke-a.html';
    document.getElementById('purgeSend').click();
  })()`);
  check("3 shall urls 清理回 OK", await waitFor(`document.getElementById('purgeStatus').textContent==='All nodes purged.'`, 20000), true);

  // ── 4. Purge Everything（strategy=all，confirm 自动通过） ──
  await ev(`document.getElementById('purgeAll').click()`);
  check("4 shall 全清回 OK", await waitFor(`document.getElementById('purgeStatus').textContent==='All nodes purged.'`, 20000), true);
  const allRow = await ev(rows);
  check("4 shall 全清 purged 数字≥3（2 页面 key+tag 索引+L2）", JSON.parse(allRow)[0][1] === "OK" && Number(JSON.parse(allRow)[0][2]) >= 3, true);

  // ── 5. 不存在的节点 ⇒ 40s 超时行（用短等待验证 waiting 态即可，缩时不注入） ──
  // 错误路径：API 返回 400（tags+strategy=all 组合非法由页面构造不出，改用不可达 API）
  await ev(`(()=>{
    document.getElementById('purgeApi').value='http://127.0.0.1:1/api/v1/purge';
    document.getElementById('purgeMode').value='tags';
    document.getElementById('purgeMode').dispatchEvent(new Event('change'));
    document.getElementById('purgeSend').click();
  })()`);
  check("5 shall API 不可达 ⇒ 节点行 ERROR", await waitFor(`document.getElementById('purgeStatus').textContent.startsWith('Done with')`, 45000), true);
  const errRow = await ev(rows);
  check("5 shall ERROR 行含 curl 失败详情", JSON.parse(errRow)[0][1] === "ERROR" && JSON.parse(errRow)[0][3].length > 0, true);

  ws.close();
} catch (e) {
  console.error("SMOKE ERROR:", e.message);
  fail = 1;
} finally {
  chrome.kill();
  try { rmSync(profile, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 }); } catch {}
}
process.exit(fail);