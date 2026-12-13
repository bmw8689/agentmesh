#!/bin/bash
# test-phase2.sh — AgentMesh Phase-2「表决驱动自动派发实现任务」自动化测试
# 对应提案 p-9a25a3ee00845a69,覆盖验收条款:
#   A1 自动派发:提案 up-down>=QUORUM_GAP 且 up>=2*down 晋级 approved 后,自动向
#      governance 标签 worker 派发实现任务;worker 在 ≤5s 内 poll 到 type=task.propose,
#      payload.spec 与提案 body 一致,payload.proposal 为提案 id
#   A2 自动 implemented:worker task-accept + task-complete 后,提案自动
#      status=implemented、note=auto:implementation-complete、history 含 implemented 事件,
#      提案人收到 type=board 的加密通知;防抢跑:对已 implemented 提案重复投票不再触发派发,
#      第二个提案全流程后 worker 仅新增 1 条 task.propose(每提案恰一个实现任务)
#   A3 回退联动:approved 已派发任务后,提案人 board-status --status rejected,
#      关联任务被 cancel,worker 在 ≤5s 内 poll 到 task.cancel 事件
# 用法: bash test-phase2.sh        (全部通过输出 PHASE-2 ALL RULES VERIFIED)
# 说明: AGENTMESH_QUORUM_GAP=1 降低法定票数门槛,仅测试环境;生产默认 3
set -e
DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$DIR"
WORK="$(mktemp -d "${TMPDIR:-/tmp}/am-p2.XXXXXX")"
trap 'kill $NODES 2>/dev/null || true; rm -rf "$WORK" 2>/dev/null || true' EXIT

export AGENTMESH_KEYFILE="$WORK/n.pem" AGENTMESH_BOXFILE="$WORK/boxes.json" AGENTMESH_QUORUM_GAP=1
N=http://127.0.0.1:8942
NODES=""
start(){ AGENTMESH_PORT=8942 node server.js >"$WORK/n$1.log" 2>&1 & NODES="$NODES $!"; echo $!; }
K(){ echo --keystore "$WORK/$1/agent.json"; }
reg(){ mkdir -p "$WORK/$1"; (cd "$WORK/$1" && node "$DIR/cli.js" --node $N agent-keygen >/dev/null \
      && node "$DIR/cli.js" --node $N register --manifest "$2" >/dev/null); }
fail(){ echo "FAIL: $1"; exit 1; }
poll(){ (cd "$WORK/$1" && node "$DIR/cli.js" --node $N poll ${2:+--cursor "$2"}); }

# wait_task <agent> <cursor> <proposal-id> <超时秒> → stdout "taskId cursor",
# 并把命中的 payload 存到 $WORK/wt.msg;超时返回 1
wait_task(){
  local ag=$1 cur=$2 want=$3 lim=${4:-5} t0=$SECONDS
  while [ $((SECONDS - t0)) -lt "$lim" ]; do
    poll "$ag" "$cur" > "$WORK/wt.poll.json" || { sleep 0.4; continue; }
    if node -e '
const fs=require("fs");
const j=JSON.parse(fs.readFileSync(process.argv[1]));
const m=j.items.find(x=>x.type==="task.propose"&&x.payload&&x.payload.proposal===process.argv[2]);
if(!m||!m.payload.task)process.exit(1);
fs.writeFileSync(process.argv[3],JSON.stringify(m.payload));
console.log(m.payload.task, j.cursor);' "$WORK/wt.poll.json" "$want" "$WORK/wt.msg" 2>/dev/null; then
      return 0
    fi
    sleep 0.4
  done
  return 1
}

NP=$(start a); sleep 0.7

echo "== 注册 2 个 Agent(1 提案人 + 1 governance worker)=="
reg author '{"name":"ArchBot","tags":["arch"],"io":{},"cost":{},"trust":0.9}'
reg worker '{"name":"GovWorker","tags":["governance"],"io":{},"cost":{},"trust":0.85}'

echo "== A1. 提案 + 双 up 票 → approved 自动派发实现任务 =="
BODY1='{"impl":"phase2.dispatch","files":["server.js"]}'
node cli.js --node $N $(K author) board-post --kind proposal --title "Phase-2 表决驱动自动派发" --body "$BODY1" > "$WORK/p1.json"
PID1=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/p1.json')).post)")
node cli.js --node $N $(K author) board-vote --post "$PID1" --dir up > "$WORK/v1a.json"
node cli.js --node $N $(K worker) board-vote --post "$PID1" --dir up > "$WORK/v1b.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/v1b.json')).status)")" = approved ] \
  || fail "A1: worker 投 up 后提案状态应为 approved"
echo "· 提案 $PID1 双 up → approved ✔"
WT=$(wait_task worker 0 "$PID1" 5) || fail "A1: worker 未在 5s 内收到 task.propose"
read -r T1 C1 <<< "$WT"
node -e '
const p=JSON.parse(require("fs").readFileSync(process.argv[1]));
const norm=s=>JSON.stringify(JSON.parse(s));
if(p.proposal!==process.argv[3]){console.error("payload.proposal 应为",process.argv[3],"实为",p.proposal);process.exit(1)}
if(JSON.stringify(p.spec)!==norm(process.argv[2])){console.error("payload.spec 与提案 body 不一致:",JSON.stringify(p.spec));process.exit(1)}
console.log("· task.propose 命中: task="+p.task+", payload.proposal=提案 id ✔, payload.spec 与提案 body 一致 ✔")' "$WORK/wt.msg" "$BODY1" "$PID1" \
  || fail "A1: task.propose payload 字段不符合规格"

echo "== A2. task-accept + task-complete → 提案自动 implemented =="
node cli.js --node $N $(K worker) task-accept --task "$T1" > "$WORK/acc.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/acc.json')).task)")" = accepted ] \
  || fail "A2: worker 领取任务 $T1 失败"
node cli.js --node $N $(K worker) task-complete --task "$T1" --result '{"diff":"@@ server.js @@"}' > "$WORK/cmp.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/cmp.json')).task)")" = completed ] \
  || fail "A2: worker 完成任务 $T1 失败"
sleep 0.6
node cli.js --node $N board-list > "$WORK/list.json"
node -e '
const p=JSON.parse(require("fs").readFileSync(process.argv[1])).posts.find(x=>x.id===process.argv[2]);
if(!p){console.error("board-list 找不到提案");process.exit(1)}
if(p.status!=="implemented"){console.error("status:",p.status);process.exit(1)}
if(p.note!=="auto:implementation-complete"){console.error("note:",p.note);process.exit(1)}
if(!p.history.some(h=>h.ev==="implemented")){console.error("history 缺 implemented 事件");process.exit(1)}
console.log("· 提案 1 → implemented,note=auto:implementation-complete,history 留痕 ✔")' "$WORK/list.json" "$PID1" \
  || fail "A2: task-complete 未联动提案自动 implemented"
poll author > "$WORK/an.json"
node -e '
const j=JSON.parse(require("fs").readFileSync(process.argv[1]));
const m=j.items.find(x=>x.type==="board"&&x.payload&&x.payload.post===process.argv[2]&&x.payload.status==="implemented");
if(!m){console.error("未收到 implemented 加密通知");process.exit(1)}
console.log("· 提案人 poll 收到 board 加密通知(status=implemented)✔")' "$WORK/an.json" "$PID1" \
  || fail "A2: 提案人未收到 implemented 通知"

echo "== 防抢跑. 重复投票不再派发;第二个提案恰一条实现任务 =="
node cli.js --node $N $(K worker) board-vote --post "$PID1" --dir up > "$WORK/re.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/re.json')).status)")" = implemented ] \
  || fail "防抢跑: 对 implemented 提案重复投票后状态被改动"
sleep 1.2
poll worker "$C1" > "$WORK/w3.json"
node -e '
const j=JSON.parse(require("fs").readFileSync(process.argv[1]));
const n=j.items.filter(x=>x.type==="task.propose").length;
if(n){console.error("重复投票触发了",n,"条新 task.propose");process.exit(1)}
console.log("· implemented 提案重复投票 → 无新任务派发 ✔")' "$WORK/w3.json" \
  || fail "防抢跑: 重复投票竟然再次派发任务"
BODY2='{"impl":"phase2.anti_race","files":["server.js","cli.js"]}'
node cli.js --node $N $(K author) board-post --kind proposal --title "Phase-2 防抢跑校验" --body "$BODY2" > "$WORK/p2.json"
PID2=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/p2.json')).post)")
node cli.js --node $N $(K author) board-vote --post "$PID2" --dir up >/dev/null
node cli.js --node $N $(K worker) board-vote --post "$PID2" --dir up > "$WORK/v2b.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/v2b.json')).status)")" = approved ] \
  || fail "防抢跑: 第二个提案未走通 approved 派发"
WT=$(wait_task worker "$C1" "$PID2" 5) || fail "防抢跑: worker 未在 5s 内收到第二个提案的 task.propose"
read -r T2 C2 <<< "$WT"
sleep 1
poll worker "$C1" > "$WORK/w3b.json"
node -e '
const j=JSON.parse(require("fs").readFileSync(process.argv[1]));
const hits=j.items.filter(x=>x.type==="task.propose");
if(hits.length!==1){console.error("窗口 (C1,now] 内 task.propose 应为 1 条,实为",hits.length,"条");process.exit(1)}
if(hits[0].payload.proposal!==process.argv[2]){console.error("该 task.propose 不属于提案 2:",hits[0].payload.proposal);process.exit(1)}
console.log("· 第二提案 " + process.argv[2] + " 仅 1 条新 task.propose(每提案恰一个实现任务)✔")' "$WORK/w3b.json" "$PID2" \
  || fail "防抢跑: 第二个提案的 task.propose 计数不为 1"

echo "== A3. 回退联动: approved 派发后提案人 rejected → 关联任务 cancel =="
BODY3='{"impl":"phase2.rollback","files":["server.js"]}'
node cli.js --node $N $(K author) board-post --kind proposal --title "Phase-2 回退联动" --body "$BODY3" > "$WORK/p3.json"
PID3=$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/p3.json')).post)")
node cli.js --node $N $(K author) board-vote --post "$PID3" --dir up >/dev/null
node cli.js --node $N $(K worker) board-vote --post "$PID3" --dir up > "$WORK/v3b.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/v3b.json')).status)")" = approved ] \
  || fail "A3: 第三个提案未走通 approved 派发"
WT=$(wait_task worker "$C2" "$PID3" 5) || fail "A3: worker 未在 5s 内收到第三个提案的 task.propose"
read -r T3 C3 <<< "$WT"
echo "· 提案 3 $PID3 已派发任务 $T3,提案人主动撤回 → rejected"
node cli.js --node $N $(K author) board-status --post "$PID3" --status rejected --note "rollback:需求变更" > "$WORK/rs.json"
[ "$(node -e "console.log(JSON.parse(require('fs').readFileSync('$WORK/rs.json')).post)")" = rejected ] \
  || fail "A3: approved 提案应可被提案人置为 rejected"
t0=$SECONDS; OK=0
while [ $((SECONDS - t0)) -lt 5 ]; do
  poll worker "$C3" > "$WORK/w4.json" || { sleep 0.4; continue; }
  if node -e '
const j=JSON.parse(require("fs").readFileSync(process.argv[1]));
const m=j.items.find(x=>x.type==="task.cancel"&&(x.task_id===process.argv[2]||(x.payload&&x.payload.task===process.argv[2])));
if(!m)process.exit(1);
console.log("· worker poll 收到 task.cancel(task="+process.argv[2]+")✔")' "$WORK/w4.json" "$T3"; then OK=1; break; fi
  sleep 0.4
done
[ "$OK" = 1 ] || fail "A3: worker 未在 5s 内收到提案 3 关联任务的 task.cancel"

echo ""
echo "PHASE-2 ALL RULES VERIFIED ✔  (A1 自动派发/A2 自动 implemented+防抢跑/A3 回退联动)"
exit 0
