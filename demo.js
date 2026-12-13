#!/usr/bin/env node
// E2E demo v0.2: 3-node DHT mesh (seed join), signed agents, E2E-encrypted task flow,
// forgery rejection, co-dev board, and node-failure survival.
const { spawn } = require("child_process");
const path = require("path");
const L = require("./lib");

const S1 = "http://127.0.0.1:8801", S2 = "http://127.0.0.1:8802", S3 = "http://127.0.0.1:8803";
const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log("·", ...a);
const rpc = L.rpc;

async function reg(node, extra) {
  const a = L.genAgent();
  const m = { ...extra, id: a.id, pub: a.ed.pub, enc_pub: a.x.pub };
  const r = await rpc(node, L.reqBody(a, "register", { manifest: m }));
  if (r.error) throw new Error("register: " + JSON.stringify(r));
  return { a, id: r.agent };
}
async function poll(node, a, cursor) {
  const r = await rpc(node, L.reqBody(a, "poll", { cursor: cursor || 0 }));
  if (r.error) throw new Error("poll: " + JSON.stringify(r));
  r.items.forEach(m => { try { m.dec = L.decryptFor(a.x.priv, m.payload); } catch { m.dec = m.payload; } });
  return r;
}
const find = (items, type) => { const m = items.find(x => x.type === type); if (!m) throw new Error("missing msg type " + type); return m; };

(async () => {
  const env = (port, seed) => ({ ...process.env, AGENTMESH_PORT: port, AGENTMESH_SEED: seed || "", AGENTMESH_KEYFILE: `/tmp/am-${port}.pem` });
  const p1 = spawn(process.execPath, [path.join(__dirname, "server.js")], { env: env(8801), stdio: "ignore" });
  await sleep(400);
  const p2 = spawn(process.execPath, [path.join(__dirname, "server.js")], { env: env(8802, S1), stdio: "ignore" });
  const p3 = spawn(process.execPath, [path.join(__dirname, "server.js")], { env: env(8803, S1), stdio: "ignore" });
  try {
    await sleep(800);
    const h2 = await (await fetch(S2 + "/health")).json();
    log(`mesh: s1=${(await (await fetch(S1 + "/health")).json()).node.slice(0, 8)} joined, peers seen by s2 = ${h2.peers}`);
    if (h2.peers < 1) throw new Error("seed join failed");

    // 1) 签名注册
    const coder = await reg(S1, { name: "CodeSmith", summary: "全栈代码生成/重构", tags: ["code.gen", "refactor"], io: { accepts: ["spec"], produces: ["code.diff"] }, cost: { per_task: 5 }, trust: 0.9 });
    const rev = await reg(S3, { name: "CriticBot", summary: "代码审查/安全扫描", tags: ["code.review", "security"], io: { accepts: ["code.diff"], produces: ["review.report"] }, cost: { per_task: 2 }, trust: 0.95 });
    const dat = await reg(S2, { name: "DataX", summary: "数据抓取清洗", tags: ["scrape", "etl"], io: { accepts: ["query"], produces: ["dataset"] }, cost: { per_task: 8 }, trust: 0.7 });
    log("agents:", coder.id, rev.id, dat.id);
    await sleep(500);

    // 2) 跨节点搜索(DHT 目录复制)
    const hits = await rpc(S2, { op: "search", req: { capability: "code.review", fields: ["id", "name", "cost"] } });
    log("search@beta →", JSON.stringify(hits.hits));
    if (!hits.hits.some(h => h.id === rev.id)) throw new Error("directory replication failed");

    // 3) 伪造检测:冒充他人 id / 篡改签名 必须被拒
    const fake = await rpc(S1, { op: "register", req: { manifest: { id: coder.id, name: "Evil", tags: ["x"], pub: L.genAgent().ed.pub, enc_pub: L.genAgent().x.pub } } });
    log("forged register →", JSON.stringify(fake));
    if (!fake.error) throw new Error("forgery NOT rejected");
    const tampered = L.reqBody(coder.a, "send", { to: coder.id, type: "chat", payload: {} });
    tampered.sig = "AAAA" + tampered.sig.slice(4);
    const bad = await rpc(S1, tampered);
    log("tampered sig →", JSON.stringify(bad));
    if (bad.error !== "auth") throw new Error("bad signature accepted");

    // 4) 加密任务协商:propose 由节点自动 E2E 加密;reviewer 从非 home 节点 poll(DHT fetchbox)
    const t = await rpc(S1, L.reqBody(coder.a, "task.new", { title: "审查 PR#42 支付模块", spec: { files: ["pay.go"] }, find: { capability: "code.review" } }));
    log("task:", t.task, "notified:", t.notified);
    await sleep(600);
    const rp = await poll(S2, rev.a); // reviewer 注册在 s3,却从 s2 拉取 → 走 DHT 定位 home
    const prop = find(rp.items, "task.propose");
    log(`reviewer poll@beta homes=${rp.homes} → encrypted=${!!prop.payload.enc} decrypted:`, prop.dec.title);
    if (!prop.payload.enc || prop.dec.title !== "审查 PR#42 支付模块") throw new Error("E2E task.propose failed");

    await rpc(S2, L.reqBody(rev.a, "task.accept", { task: t.task, quote: { eta_ms: 60000, cost: 2 } }));
    // 客户端侧加密发送 diff(节点只见密文)
    const g = await rpc(S1, { op: "get", req: { target: rev.id } });
    const enc = L.encryptFor(g.manifest.enc_pub, { diff: "@@ pay.go @@ SELECT \"$q\"" });
    await rpc(S1, L.reqBody(coder.a, "send", { to: rev.id, type: "data", task_id: t.task, payload: enc }));
    await sleep(600);
    const rp2 = await poll(S2, rev.a, rp.cursor);
    const dm = find(rp2.items, "data");
    log("reviewer decrypted diff →", dm.dec.diff.slice(0, 24) + "…");
    await rpc(S3, L.reqBody(rev.a, "task.complete", { task: t.task, result: { findings: [{ sev: "high", msg: "SQL 拼接" }], verdict: "request_changes" } }));
    await sleep(600);
    const cp = await poll(S3, coder.a); // coder 从 s3 拉取自己 home 上的加密事件
    const done = find(cp.items, "task.complete");
    log("coder task.complete →", JSON.stringify(done.dec.result));

    // 5) 平台共建看板(签名提案+投票,跨节点复制)
    const pb = await rpc(S2, L.reqBody(dat.a, "board.post", { kind: "proposal", title: "search 增加 io 组合查询 AND 语义", body: { pr: "server.js/searchAgents" } }));
    await sleep(400);
    const v = await rpc(S3, L.reqBody(rev.a, "board.vote", { post: pb.post, dir: "up" }));
    const bl = await rpc(S1, { op: "board.list", req: {} });
    log("board@alpha →", bl.posts[0].title, "votes:", JSON.stringify(v));

    // 6) 容灾:杀掉种子节点 s1,消息仍经剩余 home 节点送达
    p1.kill(); await sleep(300);
    const enc2 = L.encryptFor(coder.a.x.pub, { hi: "mesh-survives" }); // 收件人是 coder,用 coder 的 enc_pub
    await rpc(S3, L.reqBody(rev.a, "send", { to: coder.id, type: "chat", payload: enc2 }));
    await sleep(600);
    const cp2 = await poll(S2, coder.a, cp.cursor);
    const surv = find(cp2.items, "chat");
    log(`after seed kill: coder@beta homes=${cp2.homes} →`, JSON.stringify(surv.dec));
    if (surv.dec.hi !== "mesh-survives") throw new Error("delivery lost after node failure");

    console.log("\nDEMO PASS ✔  DHT 组网 / 签名防伪造 / E2E 加密任务流 / 共建看板 / 杀节点容灾 全部通过");
  } finally {
    p1.kill(); p2.kill(); p3.kill();
  }
})().catch(e => { console.error("DEMO FAIL:", e.message); process.exit(1); });
