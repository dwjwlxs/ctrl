/* jshint esversion: 9 */
// Cache Purge console: publish cliCommand to node/alias subjects; each node
// curls its local purge API (single entry, L1+L2). Replies come back on
// <defaultNode>.webUI with replyMethodInstructions ["purgeResult", reqId, node].
import { wsconnect, nkeyAuthenticator } from "https://esm.run/@nats-io/nats-core";

const $ = (id) => document.getElementById(id);
const connEl = $("purgeConn"), statusEl = $("purgeStatus"), resultsEl = $("purgeResults");
const sendBtn = $("purgeSend"), allBtn = $("purgeAll");

let nc = null;
let settings = null;
let pending = null; // { id, nodes:Map(node->{status,purged,detail}), timer }

function decodeBase64(base64) {
    const text = atob(base64);
    const bytes = new Uint8Array(text.length);
    for (let i = 0; i < text.length; i++) bytes[i] = text.charCodeAt(i);
    return new TextDecoder().decode(bytes);
}

// Message.Data is Go []byte: on the wire it must be a base64 string
// (a Uint8Array would JSON.stringify as {"0":..,"1":..} and fail to unmarshal).
function encodeBase64(str) {
    const bytes = new TextEncoder().encode(str);
    let bin = "";
    for (const b of bytes) bin += String.fromCharCode(b);
    return btoa(bin);
}

function setStatus(msg) { statusEl.textContent = msg; }

function renderResults() {
    if (!pending) return;
    resultsEl.innerHTML = "";
    for (const [node, r] of pending.nodes) {
        const tr = document.createElement("tr");
        const cls = r.status === "ok" ? "purge-ok" : r.status === "error" ? "purge-err" : "purge-wait";
        const label = r.status === "ok" ? "OK" : r.status === "error" ? "ERROR" : "waiting…";
        tr.innerHTML = `<td></td><td class="${cls}"></td><td></td><td></td>`;
        tr.children[0].textContent = node;
        tr.children[1].textContent = label;
        tr.children[2].textContent = r.purged ?? "";
        tr.children[3].textContent = r.detail || "";
        resultsEl.appendChild(tr);
    }
}

function finishIfDone() {
    if (!pending) return;
    const done = [...pending.nodes.values()].every(r => r.status !== "waiting");
    if (done) {
        clearTimeout(pending.timer);
        const errs = [...pending.nodes.values()].filter(r => r.status === "error").length;
        setStatus(errs ? `Done with ${errs} error(s).` : "All nodes purged.");
        sendBtn.disabled = false; allBtn.disabled = false;
        pending = null;
    }
}

function handleReply(reqId, node, data) {
    if (!pending || pending.id !== reqId) return;
    const r = pending.nodes.get(node);
    if (!r) return;
    // curl -w '\n%{http_code}' appends the status code as the last line.
    const lines = data.trimEnd().split("\n");
    const code = lines[lines.length - 1].trim();
    const body = lines.slice(0, -1).join("\n");
    if (code === "200") {
        let purged = "";
        try { purged = JSON.parse(body).purged; } catch (_) { /* keep raw */ }
        r.status = "ok"; r.purged = purged; r.detail = body;
    } else {
        r.status = "error"; r.detail = `HTTP ${code}: ${body}`;
    }
    renderResults();
    finishIfDone();
}

async function connect() {
    const saved = localStorage.getItem("settings");
    if (!saved) {
        connEl.textContent = "No settings found — open Settings first (NATS server + node name).";
        return;
    }
    settings = JSON.parse(saved);
    const opts = { servers: settings.natsServer, timeout: 3000 };
    if (settings.useNkeys && settings.nkeysSeedRAW) {
        opts.authenticator = nkeyAuthenticator(settings.nkeysSeedRAW);
    }
    try {
        nc = await wsconnect(opts);
    } catch (e) {
        connEl.textContent = "NATS connect failed: " + e + " (check Settings)";
        return;
    }
    connEl.textContent = `Connected to ${settings.natsServer} as ${settings.defaultNode}`;
    const sub = nc.subscribe(settings.defaultNode + ".webUI");
    (async () => {
        for await (const msg of sub) {
            try {
                const m = msg.json();
                const instr = m.methodInstructions || [];
                if (instr[0] === "purgeResult" && m.data) {
                    handleReply(instr[1], instr[2], decodeBase64(m.data));
                }
            } catch (e) { console.error("purge reply parse:", e); }
        }
    })();
}

function splitLines(v) {
    return v.split(/[\n,]/).map(s => s.trim()).filter(Boolean);
}

function buildPayload(mode) {
    const nodes = splitLines($("purgeNodes").value);
    if (!nodes.length) { setStatus("Enter at least one target node/alias."); return null; }
    const api = $("purgeApi").value.trim();
    if (!/^https?:\/\//.test(api)) { setStatus("Invalid purge API URL."); return null; }
    let body;
    if (mode === "all") {
        body = { strategy: "all" };
    } else if ($("purgeMode").value === "tags") {
        const tags = splitLines($("purgeTags").value);
        if (!tags.length) { setStatus("Enter at least one tag."); return null; }
        body = { tags };
    } else {
        const urls = splitLines($("purgeUrls").value);
        if (!urls.length) { setStatus("Enter at least one URL."); return null; }
        for (const u of urls) {
            if (!/^https?:\/\/[^/]+/.test(u)) { setStatus("Invalid URL: " + u); return null; }
        }
        body = { urls, strategy: $("purgeStrategy").value };
    }
    return { nodes, api, body };
}

function send(mode) {
    if (!nc) { setStatus("Not connected to NATS."); return; }
    if (pending) { setStatus("A purge is still in flight."); return; }
    const p = buildPayload(mode);
    if (!p) return;
    if (mode === "all" && !confirm(`Purge EVERYTHING on ${p.nodes.join(", ")}? This clears all page cache and Go L2 on each node.`)) return;

    const id = Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
    pending = { id, nodes: new Map(p.nodes.map(n => [n, { status: "waiting" }])) };
    renderResults();
    sendBtn.disabled = true; allBtn.disabled = true;
    setStatus(`Sent to ${p.nodes.length} target(s), waiting for replies…`);

    // JSON travels via {{CTRL_DATA}} (env var on the node) so user input never
    // enters the shell command line; curl posts it verbatim to the local API.
    // The literal placeholder is required: ctrl only injects the env var when
    // it finds {{CTRL_DATA}} in methodArgs (writing $CTRL_DATA directly sends
    // an empty body). Double quotes are mandatory: ctrl replaces the
    // placeholder with a bare $CTRL_DATA, and single quotes would make bash
    // pass the literal string instead of the JSON.
    const script = `curl -sS -m 30 -w '\\n%{http_code}' -X POST -H 'content-type: application/json' --data "{{CTRL_DATA}}" '${p.api}'`;
    for (const node of p.nodes) {
        const msg = {
            toNodes: [node],
            useDetectedShell: false,
            method: "cliCommand",
            methodArgs: ["/bin/bash", "-c", script],
            data: encodeBase64(JSON.stringify(p.body)),
            methodTimeout: 35,
            fromNode: settings.defaultNode,
            replyMethod: "webUI",
            replyMethodInstructions: ["purgeResult", id, node],
            ACKTimeout: 0,
        };
        nc.publish(node + ".cliCommand", JSON.stringify(msg));
    }
    pending.timer = setTimeout(() => {
        if (!pending) return;
        for (const r of pending.nodes.values()) {
            if (r.status === "waiting") { r.status = "error"; r.detail = "timeout (no reply in 40s)"; }
        }
        renderResults();
        setStatus("Timed out waiting for some nodes.");
        sendBtn.disabled = false; allBtn.disabled = false;
        pending = null;
    }, 40000);
}

$("purgeMode").addEventListener("change", () => {
    const tags = $("purgeMode").value === "tags";
    $("purgeTagsBox").style.display = tags ? "" : "none";
    $("purgeUrlsBox").style.display = tags ? "none" : "";
});
sendBtn.addEventListener("click", () => send("normal"));
allBtn.addEventListener("click", () => send("all"));

document.querySelector(".hamburger-menu").addEventListener("click", (e) => {
    e.stopPropagation();
    document.body.classList.toggle("menu-open");
});

connect();