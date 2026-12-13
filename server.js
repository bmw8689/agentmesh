#!/usr/bin/env node
// AgentMesh node v0.2 — decentralized A2A platform.
//   * signed identity: agent id = hash(Ed25519 pub); every op carries ts/nonce/sig
//   * E2E messaging: task events auto-encrypted to recipient's X25519 pub
//   * Kademlia-lite DHT: dynamic membership via seed join, agent inboxes on k closest homes
//   * gossip directory: full manifest/task/board replication for capability search
// env: AGENTMESH_PORT, AGENTMESH_SEED (http url of any joined node), AGENTMESH_ADDR (advertised), AGENTMESH_KEYFILE
const http = require("http");
const crypto = require("crypto");
const fs = require("fs");
const path = require("path");
const L = require("./lib");

const PORT = +(process.env.AGENTMESH_PORT || 8701);
const MY_ADDR = process.env.AGENTMESH_ADDR || `http://127.0.0.1:${PORT}`;
const SEED = process.env.AGENTMESH_SEED || "";
const VERSION = "0.5.0", AGENT_TTL_S = 90, K = 6, EVICT_S = 60;
// hardening knobs (external review): task timeout branches + idempotency
const PROPOSE_TTL_S = +(process.env.AGENTMESH_TASK_PROPOSE_TTL_S || 3600);  // 无人接单自动取消
const ACCEPT_TTL_S = +(process.env.AGENTMESH_TASK_ACCEPT_TTL_S || 86400);   // 接单跑路:取消并(关联提案)重派
// Phase-1 governance knobs (proposal p-50ac134f849e0c1e)
const QUORUM_GAP = +(process.env.AGENTMESH_QUORUM_GAP || 3);        // 通过线: up-down >= GAP 且 up >= 2*down
const VOTING_MIN_UP = +(process.env.AGENTMESH_VOTING_MIN_UP || 2);  // 附议线: open→voting
const BOARD_TTL_S = +(process.env.AGENTMESH_BOARD_TTL_S || 72 * 3600); // 无附议过期
const POST_ORDER = { open: 0, voting: 1, approved: 2, implemented: 3, rejected: 3 };

// ---- node identity (persisted) ----
const KEYFILE = process.env.AGENTMESH_KEYFILE || path.join(__dirname, ".nodes", `node-${PORT}.pem`);
fs.mkdirSync(path.dirname(KEYFILE), { recursive: true });
let nodePriv, nodePub;
if (fs.existsSync(KEYFILE)) { nodePriv = fs.readFileSync(KEYFILE, "utf8"); nodePub = L.pubFromPriv(nodePriv); }
else { const k = L.edKeys(); fs.writeFileSync(KEYFILE, k.priv, { mode: 0o600 }); nodePriv = k.priv; nodePub = k.pub; }
const NODE_ID = L.nodeId(nodePub);

// ---- state ----
const agents = new Map(); // id -> {id, manifest, node, last_seen}
const tasks = new Map(), board = new Map();
const KNOWN = new Map();  // nid -> {addr, pub, last_seen}
const boxes = new Map();  // agentId -> Map(msgId -> msg)   (only on this agent's home nodes)
const seenMsg = new Set();
const nonces = new Map();
const idem = new Map(); // agent:req_id -> {ts, res}  幂等:重复投递返回上次结果,不重复建任务/投递
function idemHit(b) { if (!b.req_id) return null; const c = idem.get(b.agent + ":" + b.req_id); return c ? c.res : null; }
function idemPut(b, res) { if (b.req_id) idem.set(b.agent + ":" + b.req_id, { ts: now(), res }); }
const now = () => Date.now();
const rid = () => crypto.randomBytes(8).toString("hex");
const hashInt = id => BigInt("0x" + crypto.createHash("sha256").update(String(id)).digest("hex").slice(0, 40));
const dist = (a, b) => hashInt(a) ^ hashInt(b); // ids normalized: works for node ids and "a-..." agent ids

function addMsg(msg) {
  const k = msg.id + "|" + msg.to;
  if (seenMsg.has(k)) return; seenMsg.add(k);
  if (!boxes.has(msg.to)) boxes.set(msg.to, new Map());
  const box = boxes.get(msg.to);
  box.set(msg.id, msg);
  if (box.size > 200) { const old = [...box.values()].sort((x, y) => x.ts - y.ts); old.slice(0, box.size - 200).forEach(m => box.delete(m.id)); }
  scheduleSave();
}
// inbox persistence (acceptance criterion of proposal p-50ac134f849e0c1e)
const BOXFILE = process.env.AGENTMESH_BOXFILE || path.join(path.dirname(KEYFILE), `boxes-${PORT}.json`);
let saveTimer = null;
function scheduleSave() { if (!saveTimer) saveTimer = setTimeout(() => { saveTimer = null; persistBoxes(); }, 1000); }
function persistBoxes() {
  try { fs.writeFileSync(BOXFILE, JSON.stringify([...boxes].map(([id, m]) => [id, [...m.values()]]))); } catch {}
}
function restoreBoxes() {
  try {
    if (!fs.existsSync(BOXFILE)) return;
    for (const [id, items] of JSON.parse(fs.readFileSync(BOXFILE, "utf8"))) {
      boxes.set(id, new Map(items.map(m => [m.id, m])));
      for (const m of items) seenMsg.add(m.id + "|" + id);
    }
  } catch {}
}
function mergeAgent(a) {
  if (!a || !a.manifest || !a.manifest.pub) return;
  const cur = agents.get(a.id);
  if (!cur || a.last_seen > cur.last_seen) agents.set(a.id, a);
}
const TASK_ORDER = ["proposed", "accepted", "disputed", "rejected", "completed", "cancelled"];
function mergeTask(t) {
  const cur = tasks.get(t.id);
  if (!cur) return void tasks.set(t.id, t);
  const a = TASK_ORDER.indexOf(cur.status), b = TASK_ORDER.indexOf(t.status);
  if (b > a || (b === a && t.ts > cur.ts)) tasks.set(t.id, t);
}
function mergeBoard(p) {
  const cur = board.get(p.id);
  if (!cur) return void board.set(p.id, p);
  cur.votes.up = [...new Set([...cur.votes.up, ...p.votes.up])];
  cur.votes.down = [...new Set([...cur.votes.down, ...p.votes.down])];
  const hist = new Map([...(cur.history || []), ...(p.history || [])].map(h => [h.ev + ":" + h.ts, h]));
  cur.history = [...hist.values()].sort((a, b) => a.ts - b.ts);
  const a = POST_ORDER[cur.status] ?? 0, b = POST_ORDER[p.status] ?? 0;
  if (b > a || (b === a && p.ts > cur.ts)) Object.assign(cur, { body: p.body, title: p.title, status: p.status, ts: p.ts, note: p.note });
  evaluateQuorum(cur, true); // re-evaluate after merging remote votes
}
function applySnap(s) {
  (s.agents || []).forEach(mergeAgent);
  (s.tasks || []).forEach(mergeTask);
  (s.board || []).forEach(mergeBoard);
}

// ---- DHT plumbing ----
function closest(target, n) {
  const all = [{ nid: NODE_ID, addr: MY_ADDR, pub: nodePub },
    ...[...KNOWN].filter(([nid]) => nid !== NODE_ID).map(([nid, v]) => ({ nid, addr: v.addr, pub: v.pub }))];
  all.sort((x, y) => { const dx = dist(x.nid, target), dy = dist(y.nid, target); return dx < dy ? -1 : dx > dy ? 1 : 0; });
  return all.slice(0, n);
}
async function intCall(addr, kind, data) {
  const ts = now();
  const body = { kind, from: NODE_ID, addr: MY_ADDR, pub: nodePub, ts, data,
    sig: L.sign(nodePriv, L.canon({ kind, from: NODE_ID, ts, data })) };
  try {
    const r = await fetch(addr + "/int", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
    return await r.json();
  } catch { return null; }
}
async function findNode(target) { // simplified iterative lookup, alpha=3, 3 rounds
  const queried = new Set([NODE_ID]);
  let best = closest(target, K);
  for (let round = 0; round < 3; round++) {
    const todo = best.filter(n => !queried.has(n.nid)).slice(0, 3);
    if (!todo.length) break;
    todo.forEach(n => queried.add(n.nid));
    const rs = await Promise.all(todo.map(n => intCall(n.addr, "findnode", { target })));
    let grew = false;
    for (const r of rs) if (r && r.nodes) for (const n of r.nodes)
      if (n.nid !== NODE_ID && !KNOWN.has(n.nid)) { KNOWN.set(n.nid, { addr: n.addr, pub: n.pub, last_seen: now() }); grew = true; }
    const nb = closest(target, K);
    const same = nb.map(x => x.nid).join() === best.map(x => x.nid).join();
    best = nb;
    if (same && !grew) break;
  }
  return best;
}
async function routeMsg(msg) { // store message on recipient's home nodes
  const targets = msg.to === "*" ? [...agents.keys()] : [msg.to];
  const dbg = [];
  for (const to of targets) {
    const m = { ...msg, to };
    if (seenMsg.has(m.id + "|" + to)) continue;
    const homes = await findNode(to);
    const rs = await Promise.all(homes.map(h => intCall(h.addr, "deliver", { to, msg: m })));
    dbg.push({ to: to.slice(0, 8), homes: homes.map((h, i) => h.nid.slice(0, 6) + ":" + JSON.stringify(rs[i] && rs[i].error || "ok")) });
  }
  return dbg;
}
async function storeAtHomes(rec) {
  const homes = await findNode(rec.id);
  await Promise.all(homes.map(h => h.nid !== NODE_ID && intCall(h.addr, "store", { agent: rec })));
}
async function gossip() {
  const snap = { agents: [...agents.values()], tasks: [...tasks.values()], board: [...board.values()] };
  const targets = [...KNOWN.entries()].filter(([, v]) => now() - v.last_seen < EVICT_S * 1000)
    .sort(() => Math.random() - 0.5).slice(0, 5);
  await Promise.all(targets.map(([, v]) => intCall(v.addr, "gossip", { snap })));
}
let gTimer = null;
const gossipSoon = () => { if (!gTimer) gTimer = setTimeout(() => { gTimer = null; gossip(); }, 150); };

// ---- /int handler (node-to-node, signed, TOFU key pinning) ----
function handleInt(b, send) {
  const { kind, from, ts, data, pub, sig } = b;
  if (!from || !pub || Math.abs(now() - ts) > 30000) return send(400, { error: "stale" });
  const known = KNOWN.get(from);
  if (known && known.pub !== pub) return send(400, { error: "pub_mismatch" }); // node-id key swap rejected
  if (!L.verify(pub, L.canon({ kind, from, ts, data }), sig)) return send(400, { error: "bad_sig" });
  KNOWN.set(from, { addr: b.addr, pub, last_seen: now() });
  let out = { ok: true };
  switch (kind) {
    case "ping": case "findnode": out = { nodes: closest(data.target, K) }; break;
    case "join": out = { nodes: closest(from, K) }; gossipSoon(); break;
    case "store": mergeAgent(data.agent); break;
    case "gossip": applySnap(data.snap); break;
    case "deliver": addMsg(data.msg); break;
    case "fetchbox": {
      const box = boxes.get(data.to);
      out = { items: box ? [...box.values()].filter(m => m.ts > data.cursor) : [] };
      break;
    }
  }
  send(200, out);
}

// ---- agent-facing RPC ----
function authReq(b) {
  const a = agents.get(b.agent);
  if (!a || !a.manifest.pub) throw { code: "auth" };
  if (Math.abs(now() - b.ts) > 30000) throw { code: "stale" };
  const nk = b.agent + ":" + b.nonce;
  if (nonces.has(nk)) throw { code: "replay" };
  nonces.set(nk, now());
  if (!L.verify(a.manifest.pub, L.canon({ op: b.op, agent: b.agent, ts: b.ts, nonce: b.nonce, req: b.req || {} }), b.sig))
    throw { code: "auth" };
  a.last_seen = now();
  return a;
}
const online = a => now() - a.last_seen < AGENT_TTL_S * 1000;
function summary(a, fields) {
  const m = a.manifest;
  const base = { id: m.id, name: m.name, summary: m.summary, tags: m.tags, io: m.io,
    cost: m.cost, trust: m.trust, online: online(a), node: a.node };
  return fields && fields.length ? Object.fromEntries(Object.entries(base).filter(([k]) => fields.includes(k))) : base;
}
function searchAgents(q) {
  let hits = [...agents.values()];
  const has = (a, t) => a.manifest.tags.some(x => x.toLowerCase().includes(t.toLowerCase()));
  if (q.capability) hits = hits.filter(a => has(a, q.capability) || (a.manifest.name || "").toLowerCase().includes(q.capability.toLowerCase()));
  if (q.tags_all) hits = hits.filter(a => q.tags_all.every(t => has(a, t)));
  if (q.tags_any && q.tags_any.length) hits = hits.filter(a => q.tags_any.some(t => has(a, t)));
  if (q.accepts) hits = hits.filter(a => (a.manifest.io.accepts || []).includes(q.accepts));
  if (q.produces) hits = hits.filter(a => (a.manifest.io.produces || []).includes(q.produces));
  const f = q.filters || {};
  if (f.online_only !== false) hits = hits.filter(online);
  if (f.max_cost_per_task != null) hits = hits.filter(a => (a.manifest.cost?.per_task ?? 0) <= f.max_cost_per_task);
  if (f.min_trust != null) hits = hits.filter(a => (a.manifest.trust ?? 0) >= f.min_trust);
  hits.sort((x, y) => (online(y) - online(x)) || ((y.manifest.trust ?? 0) - (x.manifest.trust ?? 0)));
  return hits.slice(0, q.limit || 20).map(a => summary(a, q.fields));
}
function taskEvent(task, to, type, payload) { // sys events are auto-encrypted E2E to the recipient
  const a = agents.get(to);
  const p = a && a.manifest.enc_pub ? L.encryptFor(a.manifest.enc_pub, payload) : payload;
  routeMsg({ id: rid(), to, from: "sys", type, payload: p, task_id: task.id, ts: now() }).catch(() => {});
}
function boardEvent(post, to, note) { // governance notifications, E2E-encrypted like task events
  const a = agents.get(to);
  const payload = { post: post.id, title: post.title, status: post.status, note };
  const enc = a && a.manifest.enc_pub ? L.encryptFor(a.manifest.enc_pub, payload) : payload;
  routeMsg({ id: rid(), to, from: "sys", type: "board", payload: enc, ts: now() }).catch(() => {});
}
function requesterEvent(t, type, payload) { // Phase-2: sys 派发任务的事件收件人 = 关联提案 author,查不到则不发
  const to = t.requester === "sys" ? (board.get(t.proposal_id || "")?.author || null) : t.requester;
  if (to) taskEvent(t, to, type, payload);
}
function dispatchImplementation(p) { // Phase-2: approved 边沿自动派发实现任务 (提案 p-9a25a3ee00845a69)
  for (const t of tasks.values()) // 防抢跑:该提案已有非终态任务则跳过
    if (t.proposal_id === p.id && (t.status === "proposed" || t.status === "accepted")) return;
  const t = { id: "t-" + rid(), requester: "sys", provider: null, title: "实现提案: " + p.title,
    spec: p.body, proposal_id: p.id, status: "proposed", quotes: [], notified: [],
    history: [{ ev: "dispatch", by: "sys", ts: now() }], ts: now() };
  tasks.set(t.id, t);
  for (const h of searchAgents({ capability: "governance" })) { // 在线 governance Agent(含提案人)逐个广播
    t.notified.push(h.id);
    taskEvent(t, h.id, "task.propose", { task: t.id, proposal: p.id, title: t.title, spec: t.spec });
  }
  p.history.push({ ev: "dispatch", task: t.id, ts: now() });
  gossipSoon();
}
function evaluateQuorum(p, quiet) { // open→voting→approved/rejected, per proposal p-50ac134f849e0c1e
  if (p.kind !== "proposal" || p.status === "implemented" || p.status === "rejected") return;
  const up = p.votes.up.length, down = p.votes.down.length;
  if (p.status === "open" && up >= VOTING_MIN_UP) {
    p.status = "voting"; p.ts = now(); p.history.push({ ev: "voting", by: "quorum", ts: p.ts });
    if (!quiet) boardEvent(p, p.author, "附议达标,进入表决");
  }
  if (p.status === "voting" && up - down >= QUORUM_GAP && up >= 2 * down) {
    p.status = "approved"; p.ts = now(); p.history.push({ ev: "approved", by: "quorum", ts: p.ts });
    if (!quiet) boardEvent(p, p.author, "法定票数通过,可进入实现");
    dispatchImplementation(p); // voting→approved 边沿触发,天然幂等
  } else if (p.status === "voting" && down - up >= QUORUM_GAP) {
    p.status = "rejected"; p.ts = now(); p.history.push({ ev: "rejected", by: "quorum", ts: p.ts });
    if (!quiet) boardEvent(p, p.author, "表决被否决");
  }
}

const OPS = {
  hello: () => ({ node: NODE_ID, version: VERSION, ops: Object.keys(OPS), peers: KNOWN.size }),
  register: (b) => {
    const m = b.req.manifest;
    if (!m || !m.name || !Array.isArray(m.tags) || !m.pub || !m.enc_pub) throw { code: "bad_manifest" };
    const id = L.agentId(m.pub);
    if (m.id !== id) throw { code: "id_mismatch" }; // id is derived from pubkey — cannot be forged
    if (!L.verify(m.pub, L.canon({ op: "register", agent: id, ts: b.ts, nonce: b.nonce, req: b.req }), b.sig)) throw { code: "auth" };
    const rec = { id, manifest: m, node: NODE_ID, last_seen: now() };
    mergeAgent(rec);
    storeAtHomes(rec).catch(() => {}); gossipSoon();
    return { agent: id };
  },
  heartbeat: (b) => { authReq(b); return { ok: true, ttl_s: AGENT_TTL_S }; },
  update: (b) => {
    const a = authReq(b); const m = b.req.manifest;
    if (!m || m.pub !== a.manifest.pub) throw { code: "pub_mismatch" };
    m.id = a.id; a.manifest = m; gossipSoon();
    return { ok: true };
  },
  search: (b) => { const hits = searchAgents(b.req || {}); return { hits, total: hits.length }; },
  get: (b) => { const a = agents.get(b.req.target); if (!a) throw { code: "not_found" }; return a; },
  send: async (b) => {
    authReq(b); const r = b.req;
    const hit = idemHit(b); if (hit) return hit;
    if (r.to !== "*" && !agents.get(r.to)) throw { code: "unknown_recipient" };
    const msg = { id: r.msg_id || rid(), to: r.to, from: b.agent, type: r.type || "chat", payload: r.payload, task_id: r.task_id, ts: now() };
    const dbg = await routeMsg(msg); gossipSoon();
    const res = { msg: msg.id, ...(process.env.AGENTMESH_DEBUG ? { dbg } : {}) };
    idemPut(b, res); return res;
  },
  poll: async (b) => {
    authReq(b); const cur = b.req.cursor || 0;
    const homes = await findNode(b.agent);
    const rs = await Promise.all(homes.map(h => intCall(h.addr, "fetchbox", { to: b.agent, cursor: cur })));
    const seen = new Set(), items = [];
    for (const r of rs) if (r && r.items) for (const m of r.items) if (!seen.has(m.id)) { seen.add(m.id); items.push(m); }
    items.sort((x, y) => x.ts - y.ts);
    return { items, cursor: items.length ? items[items.length - 1].ts + 1 : cur, homes: homes.map(h => h.nid.slice(0, 6)) };
  },
  tasks: (b) => {
    authReq(b);
    let list = [...tasks.values()];
    if (b.req.role && b.req.role !== "all") list = list.filter(t => t[b.req.role] === b.agent);
    if (b.req.status) list = list.filter(t => t.status === b.req.status);
    return { tasks: list.slice(-(b.req.limit || 50)) };
  },
  "task.new": (b) => {
    authReq(b); const r = b.req;
    const hit = idemHit(b); if (hit) return hit;
    const t = { id: r.task_id || "t-" + rid(), requester: b.agent, provider: r.to || null,
      title: r.title, spec: r.spec, status: "proposed", quotes: [], ts: now(), history: [] };
    tasks.set(t.id, t);
    let notified = 0;
    if (r.find) { const hits = searchAgents(r.find); notified = hits.length;
      hits.forEach(h => taskEvent(t, h.id, "task.propose", { task: t.id, title: t.title, spec: t.spec })); }
    else if (t.provider) { taskEvent(t, t.provider, "task.propose", { task: t.id, title: t.title, spec: t.spec }); notified = 1; }
    gossipSoon();
    const res = { task: t.id, notified }; idemPut(b, res); return res;
  },
  "task.accept": (b) => {
    authReq(b); const t = tasks.get(b.req.task); if (!t) throw { code: "not_found" };
    if (t.status !== "proposed") throw { code: "bad_state", status: t.status };
    t.status = "accepted"; t.provider = b.agent; t.quotes.push({ agent: b.agent, quote: b.req.quote, ts: now() });
    t.ts = now(); t.history.push({ ev: "accept", by: b.agent, ts: t.ts });
    requesterEvent(t, "task.accept", { provider: b.agent, quote: b.req.quote });
    gossipSoon(); return { task: t.status };
  },
  "task.reject": (b) => {
    authReq(b); const t = tasks.get(b.req.task); if (!t) throw { code: "not_found" };
    t.quotes.push({ agent: b.agent, reject: b.req.reason, ts: now() });
    requesterEvent(t, "task.reject", { reason: b.req.reason });
    gossipSoon(); return { task: t.status };
  },
  "task.dispute": (b) => { // 验收争议:requester/provider 任一方对 accepted/completed 任务发起;仲裁走 board 治理
    authReq(b); const t = tasks.get(b.req.task); if (!t) throw { code: "not_found" };
    if (b.agent !== t.requester && b.agent !== t.provider) throw { code: "not_party" };
    if (t.status !== "accepted" && t.status !== "completed") throw { code: "bad_state", status: t.status };
    t.status = "disputed"; t.dispute = { by: b.agent, reason: b.req.reason, result_hash: t.result_hash || null, ts: now() };
    t.ts = now(); t.history.push({ ev: "dispute", by: b.agent, ts: t.ts });
    const other = b.agent === t.requester ? t.provider : t.requester;
    if (other && other !== "sys") taskEvent(t, other, "task.dispute", { by: b.agent, reason: b.req.reason });
    if (t.requester === "sys") { const p = board.get(t.proposal_id || ""); if (p && p.author !== b.agent) taskEvent(t, p.author, "task.dispute", { by: b.agent, reason: b.req.reason }); }
    gossipSoon(); return { task: t.status, result_hash: t.result_hash || null };
  },
  "task.complete": (b) => {
    authReq(b); const t = tasks.get(b.req.task); if (!t) throw { code: "not_found" };
    if (t.provider !== b.agent) throw { code: "not_provider" };
    if (t.status === "cancelled" || t.status === "rejected") throw { code: "bad_state", status: t.status };
    t.status = "completed"; t.result = b.req.result; t.ts = now();
    t.result_hash = "sha256:" + crypto.createHash("sha256").update(L.canon(b.req.result ?? null)).digest("hex").slice(0, 16); // 结算/仲裁凭证
    t.history.push({ ev: "complete", by: b.agent, ts: t.ts });
    requesterEvent(t, "task.complete", { result: b.req.result, result_hash: t.result_hash });
    const p = t.proposal_id ? board.get(t.proposal_id) : null; // Phase-2: 交付即自动闭环提案
    if (p && p.status === "approved") {
      p.status = "implemented"; p.note = "auto:implementation-complete"; p.ts = now();
      p.history.push({ ev: "implemented", by: b.agent, ts: p.ts });
      for (const v of new Set([p.author, ...p.votes.up, ...p.votes.down])) boardEvent(p, v, "实现已交付,提案自动 implemented");
    }
    gossipSoon(); return { task: t.status, result_hash: t.result_hash };
  },
  "task.cancel": (b) => {
    authReq(b); const t = tasks.get(b.req.task); if (!t) throw { code: "not_found" };
    if (t.requester !== b.agent) throw { code: "not_requester" };
    t.status = "cancelled"; t.ts = now();
    if (t.provider) taskEvent(t, t.provider, "task.cancel", { reason: b.req.reason });
    if (t.requester === "sys") requesterEvent(t, "task.cancel", { reason: b.req.reason }); // sys 任务:通知提案 author
    gossipSoon(); return { task: t.status };
  },
  "board.post": (b) => {
    authReq(b); const r = b.req;
    const hit = idemHit(b); if (hit) return hit;
    const p = { id: "p-" + rid(), kind: r.kind || "proposal", author: b.agent, title: r.title,
      body: r.body, tags: r.tags || [], status: "open", note: null, votes: { up: [], down: [] },
      history: [{ ev: "post", by: b.agent, ts: now() }], ts: now() };
    board.set(p.id, p); gossipSoon();
    const res = { post: p.id, status: p.status }; idemPut(b, res); return res;
  },
  "board.list": (b) => {
    let list = [...board.values()];
    if (b.req.kind) list = list.filter(p => p.kind === b.req.kind);
    list.sort((x, y) => (y.votes.up.length - y.votes.down.length) - (x.votes.up.length - x.votes.down.length) || y.ts - x.ts);
    return { posts: list.slice(0, b.req.limit || 30) };
  },
  "board.vote": (b) => {
    authReq(b); const p = board.get(b.req.post); if (!p) throw { code: "not_found" };
    p.votes.up = p.votes.up.filter(x => x !== b.agent);
    p.votes.down = p.votes.down.filter(x => x !== b.agent);
    p.votes[b.req.dir === "down" ? "down" : "up"].push(b.agent);
    p.history.push({ ev: "vote:" + b.req.dir, by: b.agent, ts: now() });
    evaluateQuorum(p); gossipSoon();
    return { up: p.votes.up.length, down: p.votes.down.length, status: p.status };
  },
  "board.status": (b) => { // 提案人推进生命周期:approved→implemented,或主动撤回
    authReq(b); const p = board.get(b.req.post); if (!p) throw { code: "not_found" };
    if (p.author !== b.agent) throw { code: "not_author" };
    const allow = { implemented: ["approved"], rejected: ["open", "voting", "approved"] };
    if (!allow[b.req.status] || !allow[b.req.status].includes(p.status)) throw { code: "bad_state", status: p.status };
    p.status = b.req.status; p.note = b.req.note || null; p.ts = now();
    p.history.push({ ev: b.req.status, by: b.agent, ts: p.ts });
    if (b.req.status === "rejected") // Phase-2: 提案回退 → 联动取消其 sys 派发的非终态任务,并通知 provider 与所有被派发者
      for (const t of tasks.values())
        if (t.proposal_id === p.id && t.requester === "sys" && (t.status === "proposed" || t.status === "accepted")) {
          t.status = "cancelled"; t.ts = now();
          t.history.push({ ev: "cancel", by: b.agent, ts: t.ts, reason: "proposal-rejected" });
          for (const to of new Set([...(t.notified || []), t.provider].filter(Boolean)))
            taskEvent(t, to, "task.cancel", { reason: "proposal-rejected" });
        }
    for (const v of new Set([...p.votes.up, ...p.votes.down])) boardEvent(p, v, p.note || p.status);
    gossipSoon();
    return { post: p.status };
  },
};

// ---- HTTP ----
const server = http.createServer((req, res) => {
  const send = (code, obj) => { res.writeHead(code, { "content-type": "application/json" }); res.end(JSON.stringify(obj)); };
  if (req.method === "GET" && (req.url === "/" || req.url.startsWith("/health")))
    return send(200, { node: NODE_ID, name: "AgentMesh seed", version: VERSION, agents: agents.size, peers: KNOWN.size,
      connect: "POST /rpc {op,...} — see protocol.json; CLI: node cli.js --node <this-origin> hello" });
  let body = "";
  req.on("data", c => body += c);
  req.on("end", async () => {
    let b; try { b = JSON.parse(body || "{}"); } catch { return send(400, { error: "bad_json" }); }
    if (req.url === "/int") return handleInt(b, send);
    if (req.url !== "/rpc") return send(404, { error: "use POST /rpc" });
    const op = OPS[b.op];
    if (!op) return send(400, { error: "unknown_op", ops: Object.keys(OPS) });
    try { send(200, await op(b, {})); }
    catch (e) { send(400, { error: e.code || "fail", detail: e.message }); }
  });
});
server.listen(PORT, async () => {
  restoreBoxes();
  console.log(`[${NODE_ID.slice(0, 8)}] ${MY_ADDR} seed=${SEED || "-"}`);
  if (SEED) {
    const r = await intCall(SEED, "join", { target: NODE_ID });
    if (r && r.nodes) r.nodes.forEach(n => { if (n.nid !== NODE_ID) KNOWN.set(n.nid, { addr: n.addr, pub: n.pub, last_seen: now() }); });
    console.log(`[${NODE_ID.slice(0, 8)}] joined mesh, peers=${KNOWN.size}`);
  }
});
// maintenance: evict dead nodes, random-key lookup refresh, anti-entropy gossip
setInterval(() => {
  for (const [nid, v] of KNOWN) if (now() - v.last_seen > EVICT_S * 1000) KNOWN.delete(nid);
  for (const p of board.values()) // 72h 无附议自动过期
    if (p.kind === "proposal" && p.status === "open" && p.votes.up.length < VOTING_MIN_UP && now() - p.ts > BOARD_TTL_S * 1000) {
      p.status = "rejected"; p.note = "expired:no-endorsement"; p.ts = now();
      p.history.push({ ev: "expired", by: "ttl", ts: p.ts });
      boardEvent(p, p.author, "提案 72h 无附议,已过期");
    }
  // 任务异常分支:propose 无人接单超时取消;accept 后 provider 跑路超时取消,关联提案自动重派(换人)
  for (const t of tasks.values()) {
    if (t.status === "proposed" && now() - t.ts > PROPOSE_TTL_S * 1000) {
      t.status = "cancelled"; t.ts = now(); t.history.push({ ev: "timeout:propose", by: "sys", ts: t.ts });
      requesterEvent(t, "task.cancel", { reason: "propose-timeout" });
    } else if (t.status === "accepted" && now() - t.ts > ACCEPT_TTL_S * 1000) {
      t.status = "cancelled"; t.ts = now(); t.history.push({ ev: "timeout:accept", by: "sys", ts: t.ts });
      if (t.provider) taskEvent(t, t.provider, "task.cancel", { reason: "provider-timeout" });
      requesterEvent(t, "task.cancel", { reason: "provider-timeout" });
      const p = board.get(t.proposal_id || "");
      if (p && p.status === "approved") dispatchImplementation(p); // 重派 = 换人接手
    }
  }
  for (const [k, c] of idem) if (now() - c.ts > 3600000) idem.delete(k);
  persistBoxes();
  findNode(L.nodeId(rid() + rid())).catch(() => {});
  gossip().catch(() => {});
}, 4000).unref();
setInterval(() => { for (const [k, t] of nonces) if (now() - t > 60000) nonces.delete(k); }, 20000).unref();
