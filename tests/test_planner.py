"""槽位感知 WAIT 调度规划器（/api/schedule）的自测。

覆盖：
* 可行/无解/原计划死锁三类主路径；
* 移动 WAIT 最少化、同插入点保序、槽位峰值统计；
* 调整后计划回送 /api/analyze 仍为 completed；
* 仿真器与原引擎在完成性判定上的等价性（随机模糊）；
* 422 输入校验、max_moved_waits 预算；
* 上千条调用计划的穷举性能。
"""

import random

from fastapi.testclient import TestClient

from app.engine import analyze, build_plans_from_ops
from app.main import app
from app.planner import (
    MAX_MOVED_WAITS_LIMIT,
    MoveCandidate,
    apply_moves,
    find_schedule,
    prepare_plans,
    simulate,
    validate_candidates,
)

client = TestClient(app)


# --------------------------------------------------------------------------- #
# 构造工具
# --------------------------------------------------------------------------- #

def _barrier_wait_chain(n: int) -> list:
    """I,W,I,W,... 交替计划：峰值恒为 1。"""
    out = []
    for i in range(n):
        out.append({"type": "IBARRIER", "group": "G0", "handle": f"h{i}"})
        out.append({"type": "WAIT", "handle": f"h{i}"})
    return out


def _batch_then_wait(n: int) -> list:
    """连续 n 次发起再依次 WAIT：原计划峰值为 n。"""
    out = [{"type": "IBARRIER", "group": "G0", "handle": f"h{i}"} for i in range(n)]
    out += [{"type": "WAIT", "handle": f"h{i}"} for i in range(n)]
    return out


def _ib(line: int, h: str, g: str = "G0") -> dict:
    return {"type": "IBARRIER", "group": g, "handle": h}


def _wait(h: str) -> dict:
    return {"type": "WAIT", "handle": h}


# --------------------------------------------------------------------------- #
# 主路径
# --------------------------------------------------------------------------- #

def test_feasible_when_original_plan_already_fits():
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _barrier_wait_chain(3), "r1": _barrier_wait_chain(3)}
    plans = prepare_plans(groups, raw)
    result = find_schedule(groups, plans, {"r0": 1, "r1": 1}, [])
    assert result["status"] == "feasible"
    assert result["selected"] == []          # 原计划已合规，零移动
    assert result["sim"].peaks == {"r0": 1, "r1": 1}
    assert result["subsets_checked"] == 1


def test_feasible_requires_moving_two_waits():
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _batch_then_wait(2), "r1": _batch_then_wait(2)}
    plans = prepare_plans(groups, raw)
    # 行3 WAIT h0 移到行2 IBARRIER h1 前
    cands = [MoveCandidate(0, "r0", 3, 2), MoveCandidate(1, "r1", 3, 2)]
    validate_candidates(cands, plans)
    result = find_schedule(groups, plans, {"r0": 1, "r1": 1}, cands)
    assert result["status"] == "feasible"
    assert len(result["selected"]) == 2
    assert result["sim"].peaks == {"r0": 1, "r1": 1}
    # 调整后两个 rank 都变成 I,W,I,W
    for rank in ("r0", "r1"):
        kinds = [op.kind for op in result["adjusted_ops"][rank]]
        assert kinds == ["IBARRIER", "WAIT", "IBARRIER", "WAIT"]


def test_minimal_moves_is_one_not_two():
    # r0 三连投峰值 3，limit=2：提前任意一条 WAIT 即可，最优移动数为 1
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _batch_then_wait(3), "r1": _barrier_wait_chain(3)}
    plans = prepare_plans(groups, raw)
    cands = [
        MoveCandidate(0, "r0", 4, 2),   # W h0 提前到 h1 前
        MoveCandidate(1, "r0", 5, 3),   # W h1 提前到 h2 前
    ]
    result = find_schedule(groups, plans, {"r0": 2, "r1": 1}, cands)
    assert result["status"] == "feasible"
    assert len(result["selected"]) == 1
    assert result["selected"][0].wait_line == 4
    assert result["sim"].peaks["r0"] == 2
    # 枚举顺序：先空集（峰值3超限），再 {候选0} 即成功 -> 仅检查 2 个子集
    assert result["subsets_checked"] == 2


def test_no_solution_when_slot_limit_unreachable():
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _batch_then_wait(3), "r1": _batch_then_wait(3)}
    plans = prepare_plans(groups, raw)
    # 只允许移动一条 WAIT：每条 rank 至少还剩两条在途，峰值最低为 2，limit=1 不可达
    cands = [MoveCandidate(0, "r0", 4, 2), MoveCandidate(1, "r1", 4, 2)]
    result = find_schedule(groups, plans, {"r0": 1, "r1": 1}, cands)
    assert result["status"] == "no_solution"
    assert result["reason"] == "slot_limit_unreachable"
    assert result["min_peaks_seen"] == {"r0": 2, "r1": 2}
    assert set(result["over_limit_ranks"]) == {"r0", "r1"}
    assert result["subsets_checked"] == 4


def test_no_solution_when_original_plan_deadlocks():
    # 沿用 missing-initiator 场景：r1 空计划，r0 永远等不到第 1 轮
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": [_ib(1, "h0"), _wait("h0")], "r1": []}
    plans = prepare_plans(groups, raw)
    result = find_schedule(groups, plans, {"r0": 8, "r1": 8}, [])
    assert result["status"] == "no_solution"
    assert result["reason"] == "original_plan_deadlock"
    assert result["baseline_blocked_ranks"] == ["r0"]


def test_same_insertion_point_keeps_original_order():
    groups = {"G0": ["r0", "r1"]}
    raw = {
        # I h0(1) I h1(2) I h2(3) W h1(4) W h0(5) W h2(6)
        "r0": [_ib(1, "h0"), _ib(2, "h1"), _ib(3, "h2"),
               _wait("h1"), _wait("h0"), _wait("h2")],
        "r1": _barrier_wait_chain(3),
    }
    plans = prepare_plans(groups, raw)
    cands = [
        MoveCandidate(0, "r0", 4, 3),   # W h1 -> h2 行前
        MoveCandidate(1, "r0", 5, 3),   # W h0 -> 同一插入点
    ]
    validate_candidates(cands, plans)
    adjusted = apply_moves(plans, cands)
    handles = [op.handle for op in adjusted["r0"]]
    # 同一插入点按原顺序：h1(原行4) 在 h0(原行5) 前
    assert handles == ["h0", "h1", "h1", "h0", "h2", "h2"]


def test_adjusted_plan_re_analyzes_as_completed():
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _batch_then_wait(3), "r1": _batch_then_wait(3)}
    plans = prepare_plans(groups, raw)
    cands = [MoveCandidate(i, rank, line, target) for i, (rank, line, target) in enumerate([
        ("r0", 4, 2), ("r0", 5, 3),
        ("r1", 4, 2), ("r1", 5, 3),
    ])]
    result = find_schedule(groups, plans, {"r0": 1, "r1": 1}, cands)
    assert result["status"] == "feasible"
    # 直接用原引擎复核调整后的 Op 序列
    report = analyze(groups, result["adjusted_ops"])
    assert report["status"] == "completed"
    assert all(v["status"] == "done" for v in report["ranks"].values())


def test_cross_group_deadlock_plan_is_no_solution():
    # 跨组互等环：任何 WAIT 前移都无法补齐发起，直接无解
    groups = {"G0": ["r0", "r1"], "G1": ["r1", "r2"], "G2": ["r2", "r0"]}
    raw = {
        "r0": [_ib(1, "h0", "G0"), _wait("h0"), _ib(3, "h1", "G2"), _wait("h1")],
        "r1": [_ib(1, "h0", "G1"), _wait("h0"), _ib(3, "h1", "G0"), _wait("h1")],
        "r2": [_ib(1, "h0", "G2"), _wait("h0"), _ib(3, "h1", "G1"), _wait("h1")],
    }
    plans = prepare_plans(groups, raw)
    result = find_schedule(
        groups, plans, {"r0": 4, "r1": 4, "r2": 4},
        [MoveCandidate(0, "r0", 4, 3),
         MoveCandidate(1, "r1", 4, 3),
         MoveCandidate(2, "r2", 4, 3)],
    )
    assert result["status"] == "no_solution"
    assert result["reason"] == "original_plan_deadlock"


# --------------------------------------------------------------------------- #
# 仿真器与原引擎的等价性（随机模糊）
# --------------------------------------------------------------------------- #

def test_simulator_matches_naive_fixed_point_oracle():
    """独立朴素固定点参照实现（复刻原引擎循环）与事件驱动仿真的随机等价核对。

    覆盖完成性、槽位峰值、阻塞 rank、超限观测四个输出；随机生成组结构、
    发起/WAIT 穿插方式、合法候选子集与槽位上限。
    """
    rng = random.Random(424242)

    def naive(groups, plan_ops, limits):
        ranks: list = []
        for ms in groups.values():
            for r in ms:
                if r not in ranks:
                    ranks.append(r)
        for r in plan_ops:
            if r not in ranks:
                ranks.append(r)
        pc = {r: 0 for r in ranks}
        done = {r: False for r in ranks}
        waiting = {r: None for r in ranks}
        inflight = {r: 0 for r in ranks}
        peak = {r: 0 for r in ranks}
        init: dict = {}
        completed = set()
        viol = {}
        progress = True
        while progress:
            progress = False
            for rank in sorted(ranks):
                while not done[rank] and waiting[rank] is None:
                    ops = plan_ops.get(rank, [])
                    if pc[rank] >= len(ops):
                        done[rank] = True
                        progress = True
                        break
                    op = ops[pc[rank]]
                    if op.kind == "IBARRIER":
                        init.setdefault(op.target, set()).add(rank)
                        pc[rank] += 1
                        inflight[rank] += 1
                        peak[rank] = max(peak[rank], inflight[rank])
                        if inflight[rank] > limits.get(rank, 0):
                            viol[rank] = max(viol.get(rank, 0), inflight[rank])
                        progress = True
                    else:
                        waiting[rank] = op.target
                        break
            for key, who in list(init.items()):
                if key not in completed and who == set(groups[key.group]):
                    completed.add(key)
            for rank in sorted(ranks):
                if waiting[rank] is not None and waiting[rank] in completed:
                    waiting[rank] = None
                    pc[rank] += 1
                    inflight[rank] -= 1
                    progress = True
        blocked = sorted(r for r in ranks if waiting[r] is not None)
        return (not blocked), peak, blocked, viol

    mismatches = 0
    for trial in range(120):
        nmem = rng.randint(2, 4)
        members = [f"r{i}" for i in range(nmem)]
        groups = {}
        for gi in range(rng.randint(1, 3)):
            k = rng.randint(2, min(3, nmem))
            groups[f"G{gi}"] = rng.sample(members, k)
        for m in members:  # 保证每个 rank 至少属于一个组
            if not any(m in v for v in groups.values()):
                groups["G0"] = sorted(set(groups.get("G0", []) + [m]))

        nrounds = rng.randint(1, 10)
        raw = {}
        for rank in members:
            my_groups = [g for g, ms in groups.items() if rank in ms]
            ops = []
            pending = []
            for used in range(nrounds):
                ops.append(_ib(0, f"h{used}", rng.choice(my_groups)))
                pending.append(f"h{used}")
                while pending and rng.random() < 0.55:
                    ops.append(_wait(pending.pop(rng.randrange(len(pending)))))
            while pending:
                ops.append(_wait(pending.pop(0)))
            raw[rank] = ops

        plans = prepare_plans(groups, raw)
        cands = []
        ci = 0
        for rank, rp in plans.items():
            ib_idxs = [i for i, o in enumerate(rp.ops) if o.kind == "IBARRIER"]
            for wi, op in enumerate(rp.ops):
                if op.kind != "WAIT":
                    continue
                own = rp.init_idx_by_handle[op.handle]
                legal = [ti for ti in ib_idxs if own < ti < wi]
                if legal and rng.random() < 0.4 and len(cands) < MAX_MOVED_WAITS_LIMIT:
                    ti = rng.choice(legal)
                    cands.append(MoveCandidate(ci, rank,
                                               rp.ops[wi].line, rp.ops[ti].line))
                    ci += 1
        validate_candidates(cands, plans)
        k = rng.randint(0, len(cands))
        selected = rng.sample(cands, k) if k else []
        adjusted = apply_moves(plans, selected)
        limits = {r: rng.randint(1, 4) for r in members}

        sim = simulate(groups, adjusted, limits)
        ok, naive_peak, naive_blocked, naive_viol = naive(groups, adjusted, limits)
        if (sim.completed != ok or sim.peaks != naive_peak
                or sim.blocked_ranks != naive_blocked
                or sim.limit_violations != naive_viol):
            mismatches += 1
    assert mismatches == 0


def test_simulator_matches_engine_on_random_completable_plans():
    rng = random.Random(20261206)
    groups = {"G0": ["r0", "r1", "r2"]}
    for trial in range(40):
        n_rounds = rng.randint(1, 8)
        raw = {}
        for rank in groups["G0"]:
            # 随机生成“先若干发起、再穿插 WAIT”的合法计划：
            # 发起集合是 0..n_rounds-1 的一个排列，WAIT 是同样句柄集合的排列，
            # 但 WAIT 的句柄必须已经发起 -> 用“随机发起后随机选已发起句柄等待”。
            pending = []
            ops = []
            remaining = list(range(n_rounds))
            rng.shuffle(remaining)
            for k in remaining:
                ops.append(_ib(0, f"h{k}"))
                pending.append(f"h{k}")
                # 随机把一些已发起的 WAIT 穿插进来
                while pending and rng.random() < 0.5:
                    h = pending.pop(rng.randrange(len(pending)))
                    ops.append(_wait(h))
            while pending:
                ops.append(_wait(pending.pop(0)))
            raw[rank] = ops
        plans = prepare_plans(groups, raw)
        ops_by_rank = {r: rp.ops for r, rp in plans.items()}
        engine_status = analyze(groups, ops_by_rank)["status"]
        sim = simulate(groups, ops_by_rank, {r: 999 for r in groups["G0"]})
        assert sim.completed == (engine_status == "completed"), trial
        if sim.completed:
            # 所有句柄都被释放 -> 末尾在途归零；峰值不超过发起总数
            assert all(p <= n_rounds for p in sim.peaks.values())


def test_simulator_peak_counts_are_precise():
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _batch_then_wait(4), "r1": _barrier_wait_chain(4)}
    plans = prepare_plans(groups, raw)
    sim = simulate(groups, {r: rp.ops for r, rp in plans.items()},
                   {"r0": 9, "r1": 9})
    assert sim.peaks == {"r0": 4, "r1": 1}
    # 把 r0 改成 2+2 分批：峰值应为 2
    raw2 = dict(raw)
    raw2["r0"] = [_ib(1, "h0"), _ib(2, "h1"), _wait("h0"), _wait("h1"),
                  _ib(5, "h2"), _ib(6, "h3"), _wait("h2"), _wait("h3")]
    plans2 = prepare_plans(groups, raw2)
    sim2 = simulate(groups, {r: rp.ops for r, rp in plans2.items()},
                    {"r0": 9, "r1": 9})
    assert sim2.peaks["r0"] == 2


# --------------------------------------------------------------------------- #
# 422 校验
# --------------------------------------------------------------------------- #

def _api_payload(**over):
    payload = {
        "groups": {"G0": ["r0", "r1"]},
        "plans": {"r0": _barrier_wait_chain(2), "r1": _barrier_wait_chain(2)},
        "slot_limits": {"r0": 1, "r1": 1},
        "candidates": [],
    }
    payload.update(over)
    return payload


def test_api_rejects_missing_slot_limit():
    resp = client.post("/api/schedule",
                       json=_api_payload(slot_limits={"r0": 1}))
    assert resp.status_code == 422
    assert "r1" in resp.json()["detail"]["error"]


def test_api_rejects_non_positive_slot_limit():
    resp = client.post("/api/schedule",
                       json=_api_payload(slot_limits={"r0": 0, "r1": 1}))
    assert resp.status_code == 422
    assert resp.json()["detail"]["rank"] == "r0"


def test_api_rejects_more_than_eight_candidates():
    cands = [{"rank": "r0", "wait_line": 2, "target_ibarrier_line": 1}] * (
        MAX_MOVED_WAITS_LIMIT + 1)
    resp = client.post("/api/schedule", json=_api_payload(candidates=cands))
    assert resp.status_code == 422
    assert str(MAX_MOVED_WAITS_LIMIT) in resp.json()["detail"]["error"]


def test_api_rejects_wait_without_matching_ibarrier():
    bad = _barrier_wait_chain(2)[:-1]  # 删掉最后一条 WAIT -> h1 发起无 WAIT
    resp = client.post("/api/schedule", json=_api_payload(
        plans={"r0": bad, "r1": _barrier_wait_chain(2)}))
    assert resp.status_code == 422
    detail = resp.json()["detail"]
    assert "h1" in detail["error"] and detail["rank"] == "r0"


def test_api_rejects_illegal_candidate_positions():
    seq = _batch_then_wait(3)  # WAIT h0 在行 4，其发起在行 1
    base = _api_payload(plans={"r0": seq, "r1": _barrier_wait_chain(3)})

    def post(cands):
        payload = dict(base)
        payload["candidates"] = cands
        return client.post("/api/schedule", json=payload)

    # 目标行不是 IBARRIER
    r1 = post([{"rank": "r0", "wait_line": 4, "target_ibarrier_line": 5}])
    assert r1.status_code == 422 and "不是 IBARRIER" in r1.json()["detail"]["error"]
    # 目标行不晚于自己的发起（开区间违例）
    r2 = post([{"rank": "r0", "wait_line": 4, "target_ibarrier_line": 1}])
    assert r2.status_code == 422 and "只能提前" in r2.json()["detail"]["error"]
    # wait_line 指向的不是 WAIT
    r3 = post([{"rank": "r0", "wait_line": 1, "target_ibarrier_line": 2}])
    assert r3.status_code == 422 and "不是 WAIT" in r3.json()["detail"]["error"]
    # 同一 WAIT 重复候选
    r4 = post([
        {"rank": "r0", "wait_line": 4, "target_ibarrier_line": 2},
        {"rank": "r0", "wait_line": 4, "target_ibarrier_line": 3},
    ])
    assert r4.status_code == 422 and "多条移动候选" in r4.json()["detail"]["error"]
    # 候选引用不存在的 rank
    r5 = post([{"rank": "r9", "wait_line": 4, "target_ibarrier_line": 2}])
    assert r5.status_code == 422 and "r9" in r5.json()["detail"]["error"]


def test_api_budget_zero_returns_no_solution_but_budget_fits():
    groups = {"G0": ["r0", "r1"]}
    payload = _api_payload(
        groups=groups,
        plans={"r0": _batch_then_wait(3), "r1": _barrier_wait_chain(3)},
        slot_limits={"r0": 2, "r1": 1},
        candidates=[{"rank": "r0", "wait_line": 4, "target_ibarrier_line": 2}],
    )
    r0 = client.post("/api/schedule", json={**payload, "max_moved_waits": 0})
    assert r0.status_code == 200
    body0 = r0.json()
    assert body0["status"] == "no_solution"
    assert body0["reason"] == "max_moved_waits_exceeded"
    assert body0["min_moves_required"] == 1

    r1 = client.post("/api/schedule", json=payload)
    assert r1.status_code == 200
    body1 = r1.json()
    assert body1["status"] == "feasible"
    assert body1["moved_count"] == 1


def test_api_feasible_response_is_directly_reanalyzable():
    groups = {"G0": ["r0", "r1"]}
    payload = {
        "groups": groups,
        "plans": {"r0": _batch_then_wait(2), "r1": _batch_then_wait(2)},
        "slot_limits": {"r0": 1, "r1": 1},
        "candidates": [
            {"rank": "r0", "wait_line": 3, "target_ibarrier_line": 2},
            {"rank": "r1", "wait_line": 3, "target_ibarrier_line": 2},
        ],
    }
    sched = client.post("/api/schedule", json=payload).json()
    assert sched["status"] == "feasible"
    assert sched["slot_peaks"] == {"r0": 1, "r1": 1}
    # 返回的 plans/groups 直接回送原分析 API
    re_analyze = client.post("/api/analyze", json={
        "groups": sched["groups"], "plans": sched["plans"],
    })
    assert re_analyze.status_code == 200
    assert re_analyze.json()["status"] == "completed"
    # 移动明细行号与调整后计划一致
    mv = {m["rank"]: m for m in sched["moved_waits"]}
    assert mv["r0"]["new_line"] == 2 and mv["r1"]["new_line"] == 2


# --------------------------------------------------------------------------- #
# 性能：上千条调用 + 8 候选的完整穷举
# --------------------------------------------------------------------------- #

def test_large_plan_thousands_of_calls_performs_full_enumeration():
    n_rounds = 600  # 每 rank 1200 条调用
    groups = {"G0": ["r0", "r1"]}
    raw = {"r0": _batch_then_wait(n_rounds),
           "r1": _batch_then_wait(n_rounds)}
    plans = prepare_plans(groups, raw)
    assert sum(len(rp.ops) for rp in plans.values()) == 4 * n_rounds

    # 8 条候选：每个 rank 各 4 条，把最早的 4 个 WAIT 分别前移一个插入点
    cands = []
    idx = 0
    for rank in ("r0", "r1"):
        for k in range(4):
            wait_line = n_rounds + 1 + k          # 第一批 WAIT 的行号
            target_line = 1 + k                    # 前移到第 k+1 个 IBARRIER 前
            if target_line <= k + 1 and wait_line > target_line:
                # WAIT h_k 的发起行是 k+1，目标必须严格晚于它 -> 选 k+2 号 IBARRIER
                target_line = k + 2
            cands.append(MoveCandidate(idx, rank, wait_line, target_line))
            idx += 1
    validate_candidates(cands, plans)

    import time
    t0 = time.perf_counter()
    # 即使无解也必须跑完 256 个子集；limit=1 对 600 连发显然不可达
    result = find_schedule(groups, plans, {"r0": 1, "r1": 1}, cands)
    elapsed = time.perf_counter() - t0

    assert result["status"] == "no_solution"
    assert result["subsets_checked"] == 2 ** len(cands)
    assert elapsed < 10.0  # 2400 条调用 × 256 子集，秒级完成
