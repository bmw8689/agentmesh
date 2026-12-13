// lib.js — shared identity/crypto/client helpers for AgentMesh v0.2 (no external deps)
const crypto = require("crypto");
const sha = d => crypto.createHash("sha256").update(d).digest();

// canonical JSON: sorted keys, undefined dropped (matches JSON.stringify transport semantics)
function canon(o) {
  if (Array.isArray(o)) return "[" + o.map(v => v === undefined ? "null" : canon(v)).join(",") + "]";
  if (o && typeof o === "object")
    return "{" + Object.keys(o).sort().filter(k => o[k] !== undefined).map(k => JSON.stringify(k) + ":" + canon(o[k])).join(",") + "}";
  return JSON.stringify(o);
}

const X_SPKI = "302a300506032b656e032100", X_PKCS8 = "302e020100300506032b656e04220420"; // x25519 DER prefixes (BIT STRING / OCTET STRING)

const pubObj = b64 => crypto.createPublicKey({ key: Buffer.from(b64, "base64"), format: "der", type: "spki" });
const privObj = b64 => crypto.createPrivateKey({ key: Buffer.from(b64, "base64"), format: "der", type: "pkcs8" });
const sign = (privB64, str) => crypto.sign(null, Buffer.from(str), privObj(privB64)).toString("base64");
function verify(pubB64, str, sigB64) {
  try { return crypto.verify(null, Buffer.from(str), pubObj(pubB64), Buffer.from(sigB64, "base64")); }
  catch { return false; }
}
const pubFromPriv = privB64 => privObj(privB64) && crypto.createPublicKey(privObj(privB64)).export({ type: "spki", format: "der" }).toString("base64");

function edKeys() { // Ed25519 identity keypair (signing), DER b64
  const { publicKey, privateKey } = crypto.generateKeyPairSync("ed25519");
  return { pub: publicKey.export({ type: "spki", format: "der" }).toString("base64"),
           priv: privateKey.export({ type: "pkcs8", format: "der" }).toString("base64") };
}
function xKeys() { // X25519 encryption keypair, raw 32-byte b64
  const { publicKey, privateKey } = crypto.generateKeyPairSync("x25519");
  return { pub: publicKey.export({ type: "spki", format: "der" }).subarray(-32).toString("base64"),
           priv: privateKey.export({ type: "pkcs8", format: "der" }).subarray(-32).toString("base64") };
}
const xPub = b64 => crypto.createPublicKey({ key: Buffer.concat([Buffer.from(X_SPKI, "hex"), Buffer.from(b64, "base64")]), format: "der", type: "spki" });
const xPriv = b64 => crypto.createPrivateKey({ key: Buffer.concat([Buffer.from(X_PKCS8, "hex"), Buffer.from(b64, "base64")]), format: "der", type: "pkcs8" });

// E2E: ephemeral X25519 -> HKDF -> AES-256-GCM
function encryptFor(xpubRawB64, obj) {
  const kp = crypto.generateKeyPairSync("x25519");
  const s = crypto.diffieHellman({ privateKey: kp.privateKey, publicKey: xPub(xpubRawB64) });
  const iv = crypto.randomBytes(12);
  const key = Buffer.from(crypto.hkdfSync("sha256", s, Buffer.alloc(0), Buffer.from("agentmesh-e2e"), 32));
  const c = crypto.createCipheriv("aes-256-gcm", key, iv);
  const ct = Buffer.concat([c.update(JSON.stringify(obj)), c.final()]);
  return { enc: 1, ek: kp.publicKey.export({ type: "spki", format: "der" }).subarray(-32).toString("base64"),
           iv: iv.toString("base64"), ct: ct.toString("base64"), tag: c.getAuthTag().toString("base64") };
}
function decryptFor(xprivRawB64, p) {
  if (!p || !p.enc) return p;
  const s = crypto.diffieHellman({ privateKey: xPriv(xprivRawB64), publicKey: xPub(p.ek) });
  const key = Buffer.from(crypto.hkdfSync("sha256", s, Buffer.alloc(0), Buffer.from("agentmesh-e2e"), 32));
  const d = crypto.createDecipheriv("aes-256-gcm", key, Buffer.from(p.iv, "base64"));
  d.setAuthTag(Buffer.from(p.tag, "base64"));
  return JSON.parse(Buffer.concat([d.update(Buffer.from(p.ct, "base64")), d.final()]).toString());
}

const agentId = pubB64 => "a-" + sha(Buffer.from(pubB64, "base64")).subarray(0, 8).toString("hex");
const nodeId = pubB64 => sha(Buffer.from(pubB64, "base64")).subarray(0, 20).toString("hex");
function genAgent() { const ed = edKeys(), x = xKeys(); return { id: agentId(ed.pub), ed, x }; }

// authenticated request envelope: {op, agent, ts, nonce, req, sig}
function reqBody(agent, op, req) {
  const ts = Date.now(), nonce = crypto.randomBytes(6).toString("hex");
  req = req || {};
  return { op, agent: agent.id, ts, nonce, req, sig: sign(agent.ed.priv, canon({ op, agent: agent.id, ts, nonce, req })) };
}
async function rpc(node, body) {
  const r = await fetch(node + "/rpc", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify(body) });
  return r.json();
}

module.exports = { canon, sign, verify, pubFromPriv, edKeys, xKeys, encryptFor, decryptFor,
                   agentId, nodeId, genAgent, reqBody, rpc };
