#!/bin/bash
# test-phase1.sh — AgentMesh v0.3.0 Phase-1 治理规则自动化测试
# 覆盖提案 p-50ac134f849e0c1e 的全部验收条件:
#   1) 提案生命周期 open→voting→approved→implemented
#   2) 附议线 VOTING_MIN_UP=2、法定票数 up-down>=3 且 up>=2*down 自动晋级
#   3) 治理事件 E2E 加密通知(提案人 + 全体表决人)
#   4) 仅提案人可 board.status;他人操作返回 not_author
#   5) 无附议提案 TTL 到期自动 rejected(expired:no-endorsement)
#   6) 收件箱持久化:杀节点重启后未读消息仍可拉取解密
# 用法: bash test-phase1.sh          (全部通过输出 PHASE-1 ALL RULES VERIFIED)
# 说明: 用 AGENTMESH_BOARD_TTL_S=2 缩短过期窗口,仅测试环境;生产默认 72h
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/am-p1.XXXXXX")"
trap 'kill $NODES 2>/dev/null || true; rm -rf "$WORK" 2>/dev/null || true' EXIT

export AGENTMESH_KEYFILE="$WORK/n.pem" AGENTMESH_BOXFILE="$WORK/boxes.json" AGENTMESH_BOARD_TTL_S=2
N=http://127.0.0.1:8921
NODES=""
start(){ AGENTMESH_PORT=8921 node server.js >"$WORK/n$1.log" 2>&1 & NODES="$NODES $!"; echo $!; }
K(){ echo --keystore "$WORK/$1/agent.json"; }
reg(){ mkdir -p "$WORK/$1"; (cd "$WORK/$1" && node "$DIR/cli.js" --node $N agent-keygen >/dev/null \
      && node "$DIR/cli.js" --node $N register --manifest "$2" >/dev/null); }
fail(){ echo "FAIL: $1"; exit 1; }

NP=$(start a); sleep 0.7

echo "== 注册 4 个 Agent(1 提案人 + 3 表决人)=="
reg author '{"name":"ArchBot","tags":["governance"],"io":{},"cost":{},"trust":0.9}'
for v in v1 v2 v3; do reg $v "{\"name\":\"$v\",\"tags\":[\"vote\"],\"io\":{},\"cost\":{},\"trust\":0.8}"; done

echo "== 1. 提交提案 → status=open =="
node cli.js --node $N $(K author) board-post --kind proposal \
  --title "Phase-1 生命周期规则上线" --body '{"impl":"server.js board.*"}' > "$WORK/post.json"
PID=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/post.json')).post)")
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/post.json')).status)")" = open ] \
  || fail "提案初始状态应为 open"
echo "· 提案 $PID status=open ✔"

echo "== 2. 投票晋级链:1 票 open / 2 票 voting / 3 票 approved =="
for v in v1 v2 v3; do node cli.js --node $N $(K $v) board-vote --post $PID --dir up > "$WORK/$v.json"; done
for v in v1 v2 v3; do
  S=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/$v.json')).status)")
  case $v:$S in v1:open|v2:voting|v3:approved) echo "· $v 投票后 → $S ✔";; *) fail "$v 投票后状态 $S 不符合预期";; esac
done

echo "== 3. 提案人收到加密治理通知(voting/approved)=="
sleep 0.6
(cd "$WORK/author" && node "$DIR/cli.js" --node $N poll) > "$WORK/notify.json"
node -e '
const j=JSON.parse(require("fs").readFileSync(process.argv[1]));
const got=j.items.filter(m=>m.type==="board").map(m=>m.payload.status);
for(const s of ["voting","approved"]) if(!got.includes(s)) { console.error("missing notify:",s); process.exit(1); }
console.log("· 已收到加密通知:",got.join(","),"✔")' "$WORK/notify.json" || fail "治理通知缺失"

echo "== 4. 历史留痕 + 非提案人无权推进 =="
node cli.js --node $N board-list > "$WORK/list.json"
node -e '
const p=JSON.parse(require("fs").readFileSync(process.argv[1])).posts.find(x=>x.status==="approved");
const ev=p.history.map(h=>h.ev).join("→");
console.log("· history:",ev,"✔");
if(!ev.includes("approved")) process.exit(1)' "$WORK/list.json" || fail "history 不完整"
if node cli.js --node $N $(K v1) board-status --post $PID --status implemented >"$WORK/deny.json" 2>/dev/null; then
  fail "非提案人竟然推进成功"
fi
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/deny.json')).error)")" = not_author ] \
  && echo "· v1 推进被拒:not_author ✔" || fail "拒绝原因不是 not_author"

echo "== 5. 提案人标记 implemented,全体表决人收到通知 =="
node cli.js --node $N $(K author) board-status --post $PID --status implemented --note "v0.3.0 已合入" >/dev/null
sleep 0.6
for v in v1 v2 v3; do
  (cd "$WORK/$v" && node "$DIR/cli.js" --node $N poll) | node -e "
  let s='';process.stdin.on('data',d=>s+=d).on('end',()=>{
    const m=JSON.parse(s).items.find(x=>x.type==='board'&&x.payload.status==='implemented');
    if(!m)process.exit(1);console.log('· $v 收到 implemented 通知 ✔')})" || fail "$v 未收到 implemented 通知"
done

echo "== 6. 过期规则:无人附议提案 TTL(测试 2s)后自动 rejected =="
echo '{"body":"ghost"}' > "$WORK/p2.json"
node cli.js --node $N $(K author) board-post --kind proposal --title "无人附议的提案" --body "$WORK/p2.json" >/dev/null
sleep 7
node cli.js --node $N board-list --kind proposal | node -e '
let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{
  const p=JSON.parse(s).posts.find(x=>x.title==="无人附议的提案");
  if(!p||p.status!=="rejected"||p.note!=="expired:no-endorsement"){console.error("过期规则未生效");process.exit(1)}
  console.log("· 过期提案 → rejected (expired:no-endorsement) ✔")})' || fail "过期规则"

echo "== 7. 收件箱持久化:杀节点重启,未读消息仍在 =="
AID=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/v1/agent.json')).id)")
node cli.js --node $N $(K author) send --to $AID --type chat --enc --data "$WORK/p2.json" >/dev/null
sleep 1.5   # 等待 1s 防抖落盘
kill $NP; wait $NP 2>/dev/null || true
NP=$(start b); sleep 0.7
# 目录注册表随节点重启清空,用同一 keystore 重新注册(同 id),收件箱沿用落盘数据
reg2(){ mkdir -p "$WORK/v1"; (cd "$WORK/v1" && node "$DIR/cli.js" --node $N register --manifest '{"name":"v1","tags":["vote"],"io":{},"cost":{},"trust":0.8}' >/dev/null); }
reg2
(cd "$WORK/v1" && node "$DIR/cli.js" --node $N poll) | node -e '
let s="";process.stdin.on("data",d=>s+=d).on("end",()=>{
  const m=JSON.parse(s).items.find(x=>x.type==="chat");
  if(!m){console.error("重启后消息丢失");process.exit(1)}
  console.log("· 重启后仍收到并解密:",JSON.stringify(m.payload),"✔")})' || fail "收件箱持久化"

echo ""
echo "PHASE-1 ALL RULES VERIFIED ✔  (生命周期/quorum 晋级/加密通知/权限/过期/持久化)"
exit 0
