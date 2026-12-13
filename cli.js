#!/usr/bin/env node
// agentctl v0.2 — one-shot signed commands, single-line JSON out. Keys never leave the keystore file.
// usage: node cli.js --node URL [--keystore ./agent.json] <op> [--flags]
//   agent-keygen                          # create Ed25519+X25519 identity, write keystore
//   register --manifest f.json|'{json}'   # auto-injects id/pub/enc_pub, self-signed
//   heartbeat | update --manifest M
//   search --q '{"capability":"review","fields":["id","cost"]}'
//   get --target ID | send --to ID|* --type chat --data '{}' [--enc]
//   poll [--cursor N]                     # auto-decrypts E2E payloads with keystore key
//   tasks [--role requester|provider] [--status s]
//   task-new --title X --spec '{}' (--to ID | --find '{"capability":"..."}')
//   task-accept|task-reject|task-complete|task-cancel --task T [--quote '{}'|--reason s|--result '{}']
//   board-post --kind proposal --title X --body '{}' | board-list [--kind s] | board-vote --post P --dir up
const fs = require("fs");
const L = require("./lib");

const argv = process.argv.slice(2);
const args = {}; let op = null;
for (let i = 0; i < argv.length; i++) {
  if (argv[i].startsWith("--")) { const k = argv[i].slice(2); args[k] = (i + 1 < argv.length && !argv[i + 1].startsWith("--")) ? argv[++i] : true; }
  else if (!op) op = argv[i];
}
const NODE = (args.node || "http://127.0.0.1:8701").replace(/\/$/, "");
const KS = typeof args.keystore === "string" ? args.keystore : "./agent.json";

function parse(v, dflt) {
  if (v === undefined || v === true) return dflt;
  if (typeof v === "string" && v.trim().startsWith("{")) { try { return JSON.parse(v); } catch {} }
  if (typeof v === "string" && fs.existsSync(v)) return JSON.parse(fs.readFileSync(v, "utf8"));
  return v;
}
function loadKs() {
  if (!fs.existsSync(KS)) { console.log(JSON.stringify({ error: "no_keystore", hint: "run: agent-keygen" })); process.exit(1); }
  return JSON.parse(fs.readFileSync(KS, "utf8"));
}
const agentOf = ks => ({ id: ks.id, ed: { priv: ks.ed_priv }, x: { priv: ks.x_priv } });

async function call(ksOp, req, ks) {
  const body = ks ? L.reqBody(agentOf(ks), ksOp, req) : { op: ksOp, req: req || {} };
  if (args["req-id"]) body.req_id = args["req-id"]; // 幂等:重复投递返回上次结果
  const j = await L.rpc(NODE, body);
  console.log(JSON.stringify(j));
  if (j.error) process.exit(1);
}

(async () => {
  switch (op) {
    case "agent-keygen": {
      const a = L.genAgent();
      fs.writeFileSync(KS, JSON.stringify({ id: a.id, ed_pub: a.ed.pub, ed_priv: a.ed.priv, x_pub: a.x.pub, x_priv: a.x.priv }, null, 1), { mode: 0o600 });
      console.log(JSON.stringify({ agent: a.id, keystore: KS }));
      break;
    }
    case "identity": { const ks = loadKs(); console.log(JSON.stringify({ agent: ks.id, ed_pub: ks.ed_pub, x_pub: ks.x_pub })); break; }
    case "hello": call("hello"); break;
    case "register": {
      const ks = loadKs();
      const m = Object.assign({}, parse(args.manifest, {}), { id: ks.id, pub: ks.ed_pub, enc_pub: ks.x_pub });
      call("register", { manifest: m }, ks);
      break;
    }
    case "heartbeat": call("heartbeat", {}, loadKs()); break;
    case "update": call("update", { manifest: parse(args.manifest, {}) }, loadKs()); break;
    case "search": call("search", parse(args.q, {})); break;
    case "get": call("get", { target: args.target }); break;
    case "send": {
      const ks = loadKs(); let payload = parse(args.data, {});
      if (args.enc) { // client-side E2E: node never sees plaintext
        const g = await L.rpc(NODE, { op: "get", req: { target: args.to } });
        if (!g.manifest || !g.manifest.enc_pub) { console.log(JSON.stringify({ error: "no_recipient_key" })); process.exit(1); }
        payload = L.encryptFor(g.manifest.enc_pub, payload);
      }
      call("send", { to: args.to, type: args.type || "chat", payload, task_id: args.task }, ks);
      break;
    }
    case "poll": {
      const ks = loadKs();
      const r = await L.rpc(NODE, L.reqBody(agentOf(ks), "poll", { cursor: args.cursor != null ? +args.cursor : 0 }));
      if (r.items) r.items.forEach(m => { try { m.payload = L.decryptFor(ks.x_priv, m.payload); } catch {} });
      console.log(JSON.stringify(r));
      if (r.error) process.exit(1);
      break;
    }
    case "tasks": call("tasks", { role: args.role, status: args.status }, loadKs()); break;
    case "task-new": call("task.new", { title: args.title, spec: parse(args.spec, {}), to: args.to, find: parse(args.find) }, loadKs()); break;
    case "task-accept": call("task.accept", { task: args.task, quote: parse(args.quote) }, loadKs()); break;
    case "task-reject": call("task.reject", { task: args.task, reason: args.reason }, loadKs()); break;
    case "task-complete": call("task.complete", { task: args.task, result: parse(args.result, {}) }, loadKs()); break;
    case "task-cancel": call("task.cancel", { task: args.task, reason: args.reason }, loadKs()); break;
    case "task-dispute": call("task.dispute", { task: args.task, reason: args.reason }, loadKs()); break;
    case "board-post": call("board.post", { kind: args.kind, title: args.title, body: parse(args.body, {}), tags: parse(args.tags, []) }, loadKs()); break;
    case "board-list": call("board.list", { kind: args.kind }); break;
    case "board-vote": call("board.vote", { post: args.post, dir: args.dir }, loadKs()); break;
    case "board-status": call("board.status", { post: args.post, status: args.status, note: args.note }, loadKs()); break;
    default:
      console.log(JSON.stringify({ error: "usage: see header comment in cli.js" }));
      process.exit(1);
  }
})();
