# MPI_Ibarrier / MPI_Wait 调用计划卡点演练服务

MPI 作业上线前，用本服务读入**通信组成员表**和**每个 rank 的调用顺序文件**，
按 MPI 非阻塞语义做一次离线演练，定位计划第一次无法再推进时：

- 卡在哪个 rank 的**哪一文件行**、哪个**通信组**、哪个**轮次**；
- **互等环**（等待图上的强连通分量，标注是否跨组）；
- 已经执行完自身计划、却缺席该轮发起的成员；
- 以及**实际读取的调用条数** `calls_read`。

## 语义模型

| 规则 | 实现方式 |
| --- | --- |
| 句柄只在本 rank 内有效 | 每个 rank 独立维护 `handle -> (group, round)` 表；同名句柄在不同 rank 互不影响；跨 rank 引用直接 422 |
| 同组按各成员发起次序配对 | rank 对组 `G` 第 *k* 次发起 `IBARRIER`，即与其他成员对 `G` 的第 *k* 次发起同属第 *k* 轮，与全局到达顺序无关 |
| 发起后可继续执行 | `IBARRIER` 不阻塞，rank 一路执行到下一条 `WAIT` 或计划结束 |
| 等待句柄须等齐同轮成员 | 某轮 `G` 的全部组成员都已发起时，该轮 barrier 完成，所有等待它的 `WAIT` 同时唤醒 |
| 推进到无法再走 | 主循环“发起 → 完成判定 → 唤醒”一轮无任何进展即停止；仍有 rank 在等待即为 `deadlock` |

## 文件格式

成员表 `groups.txt`（`#` 起始为注释）：

```text
G0: r0, r1
G1: r1, r2
```

每个 rank 一个文件，文件名必须是 `rank_<id>.txt`：

```text
IBARRIER G0 h0     # 别名 MPI_Ibarrier；参数：通信组、本 rank 内的句柄名
WAIT h0            # 别名 MPI_Wait；参数：先前发起得到的句柄
```

物理行号从 1 开始，报告中的 `line` 即 `WAIT` 在该文件中的物理行号；
空行和纯注释行不计入调用条数。

## 用 Docker Compose 启动

```bash
docker compose up --build
# 服务监听 http://localhost:8000 ，样例数据挂在容器 /data/samples
curl http://localhost:8000/health
```

容器内置健康检查；`./samples` 以只读方式挂载到 `/data/samples`，
目录入口只能访问环境变量 `MPI_DATA_ROOT`（默认 `/data`）下的路径，越界访问返回 400。

## API

| 方法/路径 | 入口形式 |
| --- | --- |
| `POST /api/analyze` | JSON：直接提交成员表与各 rank 调用数组（数组下标即行号） |
| `POST /api/analyze/files` | multipart：上传 `groups.txt` 与若干 `rank_<id>.txt` |
| `POST /api/analyze/dir` | 表单 `path=<子目录>`：读取 `MPI_DATA_ROOT` 下目录中的文件 |
| `POST /api/schedule` | JSON：提交分析 API 同款计划、各 rank 槽位上限与至多 8 条 WAIT 提前候选，求移动最少的可行调整方案 |
| `GET /health` | 健康检查 |

交互式文档：`http://localhost:8000/docs`。

### 样例 1：正常推进（completed）

```bash
curl -s -X POST http://localhost:8000/api/analyze/dir -F path=samples/normal
```

实测响应（节选）：

```json
{
  "status": "completed",
  "calls_read": 8,
  "blocked": [],
  "cycles": [],
  "absent_finished": []
}
```

等价 JSON 调用：

```bash
curl -s -X POST http://localhost:8000/api/analyze \
  -H 'Content-Type: application/json' \
  -d '{"groups": {"G0": ["r0", "r1"]},
       "plans": {
         "r0": [{"type": "IBARRIER", "group": "G0", "handle": "h0"},
                {"type": "WAIT", "handle": "h0"}],
         "r1": [{"type": "MPI_Ibarrier", "group": "G0", "handle": "h0"},
                {"type": "MPI_Wait", "handle": "h0"}]}}'
```

### 样例 2：跨组互等环（deadlock）

三个组 `G0(r0,r1)`、`G1(r1,r2)`、`G2(r2,r0)`，每个 rank 发起一轮后等待下一个人，
形成 `r0 -> r1 -> r2 -> r0` 的跨组环。

```bash
curl -s -X POST http://localhost:8000/api/analyze/files \
  -F groups_file=@samples/cross-group/groups.txt \
  -F rank_files=@samples/cross-group/rank_r0.txt \
  -F rank_files=@samples/cross-group/rank_r1.txt \
  -F rank_files=@samples/cross-group/rank_r2.txt
```

实测响应（节选，完整字段见 `samples/` 与 `scripts/selfcheck.py` 输出）：

```json
{
  "status": "deadlock",
  "calls_read": 12,
  "blocked": [
    {"rank": "r0", "line": 3, "handle": "h0", "group": "G0", "round": 1,
     "missing_members": ["r1"], "missing_waiting": ["r1"], "missing_finished": []},
    {"rank": "r1", "line": 3, "handle": "h0", "group": "G1", "round": 1,
     "missing_members": ["r2"], "missing_waiting": ["r2"], "missing_finished": []},
    {"rank": "r2", "line": 3, "handle": "h0", "group": "G2", "round": 1,
     "missing_members": ["r0"], "missing_waiting": ["r0"], "missing_finished": []}
  ],
  "cycles": [{
    "nodes": ["r0", "r1", "r2"],
    "edges": [
      {"from_rank": "r0", "to_rank": "r1", "group": "G0", "round": 1},
      {"from_rank": "r1", "to_rank": "r2", "group": "G1", "round": 1},
      {"from_rank": "r2", "to_rank": "r0", "group": "G2", "round": 1}
    ],
    "cross_group": true
  }],
  "absent_finished": []
}
```

### 样例 3：遗漏发起（deadlock，无环）

`G0(r0,r1)`，r1 计划为空：它一启动就“执行完计划”，永远不会发起第 1 轮，
r0 在第 2 行 `WAIT h0` 永久等待。

```bash
curl -s -X POST http://localhost:8000/api/analyze/dir -F path=samples/missing-initiator
```

实测响应（节选）：

```json
{
  "status": "deadlock",
  "calls_read": 2,
  "blocked": [{
    "rank": "r0", "line": 2, "handle": "h0", "group": "G0", "round": 1,
    "missing_members": ["r1"], "missing_waiting": [], "missing_finished": ["r1"]
  }],
  "cycles": [],
  "absent_finished": [{"group": "G0", "round": 1, "members": ["r1"]}]
}
```

输入错误（未知组、非组成员发起、重复/未定义句柄、非法调用等）返回
`HTTP 422`，并在 `detail` 中带 `rank` 与物理 `line`，例如：

```json
{"detail": {"error": "WAIT 引用了本 rank 未定义的句柄 'ghost'",
             "source": "json rank r0", "rank": "r0", "line": 1}}
```

## 提交前槽位规划：`POST /api/schedule`

MPI 作业真正提交前，还需要确认每个 rank 的**非阻塞请求槽位**够用：
一次 `IBARRIER` 发起占一个槽位，对应 `WAIT` 返回才释放。本入口在原同步
语义之上做槽位规划，回答“能不能只靠提前少数几条 `WAIT`，让计划用现有
槽位跑完”。

### 请求字段

| 字段 | 说明 |
| --- | --- |
| `groups` / `plans` | 与 `/api/analyze` 的 JSON 计划**完全一致**，行号即 `plans` 数组下标（从 1 开始） |
| `slot_limits` | 每个相关 rank 的槽位上限（正整数）；组成员与出现计划的 rank 都必须给出 |
| `candidates` | 至多 **8** 条允许提前的 WAIT 候选，每条含 `rank`、`wait_line`（WAIT 原行号）、`target_ibarrier_line`（同 rank 的目标 IBARRIER 行号，WAIT 移到该行**之前**） |
| `max_moved_waits` | 可选，实际最多提前的条数（0–8），缺省取候选数 |

候选的硬性合法性（任一不满足返回 422，并带 `rank`/`line`）：

* `wait_line` 指向的必须是 WAIT，`target_ibarrier_line` 指向的必须是同 rank 的 IBARRIER；
* 目标 IBARRIER 必须**严格位于该 WAIT 对应发起之后、WAIT 原位置之前**——
  即 WAIT 只能提前、且仍晚于自己的发起；
* 同一 WAIT 不允许出现两条候选；
* 计划中每个 IBARRIER 必须在同 rank 内有且仅有一条引用其句柄的 WAIT
  （每次发起对应一条 WAIT，槽位才有明确的释放点）。

同一插入点（同一目标 IBARRIER 行）的多条 WAIT 按它们在**原计划中的先后
顺序**插入。

### 求解与响应

候选上限 8 → 子集空间只有 2⁸=256，服务端按“移动条数升序、同条数按候选
序号字典序”穷举，对每个子集用与分析引擎同语义的事件驱动仿真检查
**全程不超槽位上限且能 completed**，首个可行子集即**移动 WAIT 最少**的
确定性最优解。

* 可行：`status="feasible"`，返回可**直接回送 `/api/analyze`** 的完整
  `groups`+`plans`、各 rank 槽位峰值 `slot_peaks`、移动明细
  `moved_waits`（含调整后的新行号 `new_line`）与 `moved_count`；
* 无解：HTTP 200，`status="no_solution"`，并区分原因——
  `original_plan_deadlock`（原计划同步语义已死锁，提前 WAIT 无法补齐
  缺失的发起）、`slot_limit_unreachable`（穷举尽所有子集仍超限，附每个
  rank 能达到的最小峰值 `min_peaks_seen`）、`max_moved_waits_exceeded`
  （满足上限所需移动数超过预算）；
* 输入不合法：HTTP 422，错误体与分析 API 同构。

### 样例：有解

两个 rank 都“连发两次再依次 WAIT”，原计划槽位峰值为 2；槽位上限只有
1，各把第一条 WAIT 提前到第二个 IBARRIER 前即可：

```bash
curl -s -X POST http://localhost:8000/api/schedule \
  -H 'Content-Type: application/json' \
  --data-binary @samples/schedule/feasible.json
```

响应（节选）：

```json
{
  "status": "feasible",
  "slot_limits": {"r0": 1, "r1": 1},
  "slot_peaks": {"r0": 1, "r1": 1},
  "moved_count": 2,
  "moved_waits": [
    {"rank": "r0", "wait_line": 3, "target_ibarrier_line": 2, "new_line": 2},
    {"rank": "r1", "wait_line": 3, "target_ibarrier_line": 2, "new_line": 2}
  ],
  "plans": { "r0": [ {"type": "IBARRIER", "group": "G0", "handle": "h0"},
                     {"type": "WAIT", "handle": "h0"},
                     {"type": "IBARRIER", "group": "G0", "handle": "h1"},
                     {"type": "WAIT", "handle": "h1"} ],
             "r1": [ "...同上..." ] }
}
```

### 样例：无解

三连发后才 WAIT（峰值 3），但每个 rank 只允许提前一条 WAIT，峰值最低
只能压到 2，上限 1 不可达：

```bash
curl -s -X POST http://localhost:8000/api/schedule \
  -H 'Content-Type: application/json' \
  --data-binary @samples/schedule/no-solution.json
```

响应（节选）：

```json
{
  "status": "no_solution",
  "reason": "slot_limit_unreachable",
  "slot_limits": {"r0": 1, "r1": 1},
  "min_peaks_seen": {"r0": 2, "r1": 2},
  "over_limit_ranks": {
    "r0": {"limit": 1, "min_peak_seen": 2},
    "r1": {"limit": 1, "min_peak_seen": 2}
  },
  "moved_waits": []
}
```

一键复现三个规划请求（有解 / 槽位不可达 / 原计划死锁）：

```bash
bash scripts/schedule_requests.sh
```

## 响应字段说明

| 字段 | 含义 |
| --- | --- |
| `status` | `completed`（全部 rank 跑完）或 `deadlock`（存在无法推进的 WAIT） |
| `calls_read` | 实际读取并解析的调用条数（IBARRIER+WAIT，空行/注释不计） |
| `blocked[]` | 每个卡住的 rank：文件行 `line`、句柄、组 `group`、轮次 `round`、缺席成员及其分类 |
| `wait_for_edges[]` | 等待图边：等待者 -> 同样在等待中的缺席成员 |
| `cycles[]` | 互等环（Tarjan SCC，节点数 ≥2），`cross_group=true` 表示跨组互等 |
| `absent_finished[]` | 已执行完自身计划却缺席某轮发起的成员，按组/轮次聚合 |
| `barriers[]` | 每个已发起轮次的发起人、成员名单与是否完成 |
| `ranks[]` | 每个 rank 的调用总数、已执行条数、状态与卡点信息 |

## 本地开发与自测（无 Docker 时）

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt   # 若系统缺 pip，可先用 get-pip.py 引导
.venv/bin/python -m pytest tests/ -v             # 用例：引擎 + 三种分析入口 + 槽位规划器 + 错误路径
.venv/bin/python scripts/selfcheck.py            # 不依赖 pytest，直接演练 samples/ 三个场景
MPI_DATA_ROOT=. .venv/bin/python -m uvicorn app.main:app --port 8000
# 此时目录入口的 path 与容器内一致，使用 samples/normal、samples/cross-group 等
```

## 目录结构

```text
app/engine.py        纯 Python 演练引擎（解析、推进、Tarjan 互等环、报告）
app/planner.py       槽位感知 WAIT 调度规划器（1:1 校验、候选子集穷举、事件驱动仿真）
app/main.py          FastAPI：JSON / multipart / 数据目录三个分析入口 + /api/schedule
samples/             分析场景样例数据 + schedule/ 下的有解/无解规划请求
tests/               pytest 自测（引擎 10 用例 + 规划器 19 用例，含随机等价性与上千条调用性能用例）
scripts/selfcheck.py 独立自检脚本
scripts/schedule_requests.sh  /api/schedule 的有解与无解请求样例
Dockerfile, docker-compose.yml, requirements*.txt
```
