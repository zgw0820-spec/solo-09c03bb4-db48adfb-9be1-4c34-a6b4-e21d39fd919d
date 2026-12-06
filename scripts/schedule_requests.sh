#!/usr/bin/env bash
# 槽位感知 WAIT 调度（/api/schedule）的两个请求：有解与无解。
# 用法： BASE_URL=http://localhost:8000 bash scripts/schedule_requests.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
PY="${PYTHON:-python3}"

pretty() {
  "$PY" -c 'import json,sys; print(json.dumps(json.load(sys.stdin), ensure_ascii=False, indent=2))'
}

echo "===== 1) 有解：两 rank 各连发两次（原峰值 2），槽位上限 1，各提前 1 条 WAIT ====="
curl -fsS -X POST "$BASE_URL/api/schedule" \
  -H 'Content-Type: application/json' \
  --data-binary @"$ROOT/samples/schedule/feasible.json" | pretty

echo
echo "===== 2) 无解：三连发但每 rank 只允许提前 1 条 WAIT，槽位上限 1 不可达 ====="
curl -fsS -X POST "$BASE_URL/api/schedule" \
  -H 'Content-Type: application/json' \
  --data-binary @"$ROOT/samples/schedule/no-solution.json" | pretty

echo
echo "===== 3) 无解（原计划 deadlock）：成员缺席发起，提前 WAIT 无法补齐 ====="
# r1 为空计划，永远不会发起 G0 第 1 轮；r0 没有可前移的空间，直接 original_plan_deadlock。
curl -fsS -X POST "$BASE_URL/api/schedule" \
  -H 'Content-Type: application/json' -d '{
    "groups": {"G0": ["r0", "r1"]},
    "slot_limits": {"r0": 8, "r1": 8},
    "candidates": [],
    "plans": {
      "r0": [
        {"type": "IBARRIER", "group": "G0", "handle": "h0"},
        {"type": "WAIT", "handle": "h0"}
      ],
      "r1": []
    }
  }' | pretty
