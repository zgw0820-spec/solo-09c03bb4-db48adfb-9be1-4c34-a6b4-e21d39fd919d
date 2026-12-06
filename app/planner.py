"""MPI 作业提交前的槽位感知 WAIT 调度规划器。

背景
----
原 ``app.engine`` 只演练 IBARRIER/WAIT 的同步语义，不关心请求槽位。
本模块在其基础上回答另一个问题：

    每个 rank 只有有限的非阻塞请求槽位（一次 IBARRIER 发起占一个槽位，
    对应 WAIT 返回才释放）。在**只允许把至多 ``max_moved_waits`` 条 WAIT
    提前**（移动到同 rank 某个 IBARRIER 行之前、且仍晚于该 WAIT 对应发起）
    的前提下，能否得到一份各 rank 全程不超槽位上限、且按原同步规则跑完的
    计划？若能，给出移动 WAIT 条数最少的那份；否则报告无解。

关键约束（与需求逐条对应）
--------------------------
* 请求沿用原分析 API 的 JSON 计划（groups + plans），行号即 plans 数组下标（从 1 开始）。
* 候选 WAIT 的目标位置是“同 rank 的某个 IBARRIER 物理行”，选中后把 WAIT 移到该
  IBARRIER **行之前**；目标 IBARRIER 必须严格位于该 WAIT 的发起 IBARRIER 之后、
  该 WAIT 原位置之前（即只能提前，且仍晚于对应发起）。
* 同一插入点（同一目标 IBARRIER 行）的多条 WAIT 按它们在原计划中的先后顺序插入。
* 每次发起对应一条 WAIT：发起占一个槽位，WAIT 返回才释放。因此输入计划中每个
  IBARRIER 都必须在同 rank 内有且仅有一条引用其句柄的 WAIT（1:1），否则 422。
* 候选数上限为 8（连同实际允许提前的条数），子集空间 2**8=256，可穷举。
* 最优目标：移动 WAIT 条数最少；同移动数下取候选序号字典序最小的子集，保证确定性。

仿真语义与 ``app.engine.analyze`` 完全一致（“发起 → 完成判定 → 唤醒”固定点推进），
只额外维护每个 rank 的在途句柄数（in-flight）与历史峰值。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from itertools import combinations
from typing import Dict, List, Optional, Sequence, Set, Tuple

from .engine import BarrierKey, EngineError, Op, analyze, build_plans_from_ops

# 需求硬性上限：最多允许 8 条 WAIT 提前。
MAX_MOVED_WAITS_LIMIT = 8


# --------------------------------------------------------------------------- #
# 数据结构
# --------------------------------------------------------------------------- #

@dataclass(frozen=True)
class MoveCandidate:
    """一条“把某 WAIT 提前到某 IBARRIER 行前”的候选。"""
    index: int                 # 在请求 candidates 数组中的序号（从 0 开始，用于确定性排序）
    rank: str
    wait_line: int             # WAIT 在原计划中的物理行（数组下标，从 1 开始）
    target_line: int           # 目标 IBARRIER 的物理行，WAIT 将插在它前面


@dataclass
class _RankPlan:
    """单个 rank 预处理后的计划视图。"""
    ops: List[Op]
    line_to_idx: Dict[int, int]                 # 物理行 -> ops 下标
    wait_idx_by_handle: Dict[str, int]          # 句柄 -> 引用它的 WAIT 下标
    init_idx_by_handle: Dict[str, int]          # 句柄 -> 产生它的 IBARRIER 下标


@dataclass
class SimResult:
    completed: bool
    peaks: Dict[str, int]                       # 各 rank 槽位峰值（在途句柄数最大值）
    blocked_ranks: List[str] = field(default_factory=list)
    limit_violations: Dict[str, int] = field(default_factory=dict)  # rank -> 观测到的最大在途数（超限部分）


# --------------------------------------------------------------------------- #
# 输入预处理与校验
# --------------------------------------------------------------------------- #

def _preprocess_rank(rank: str, ops: Sequence[Op]) -> _RankPlan:
    """建立行号/句柄索引，并校验“每个发起恰好对应一条 WAIT”。"""
    line_to_idx: Dict[int, int] = {}
    init_idx_by_handle: Dict[str, int] = {}
    wait_idx_by_handle: Dict[str, int] = {}
    for idx, op in enumerate(ops):
        line_to_idx[op.line] = idx
        if op.kind == "IBARRIER":
            assert op.handle is not None
            if op.handle in init_idx_by_handle:  # 解析层已拦重复句柄，这里双保险
                raise EngineError(
                    f"句柄 {op.handle!r} 在本 rank 内重复定义",
                    rank=rank, line=op.line, source="json",
                )
            init_idx_by_handle[op.handle] = idx
        else:
            assert op.handle is not None
            if op.handle in wait_idx_by_handle:
                raise EngineError(
                    f"句柄 {op.handle!r} 被多条 WAIT 引用，每次发起必须恰好对应一条 WAIT",
                    rank=rank, line=op.line, source="json",
                )
            wait_idx_by_handle[op.handle] = idx
    # 1:1 配对：每个发起都要有 WAIT，每条 WAIT 的句柄都来自本 rank 的发起
    # （后者在 parse_plan_text 里已保证，这里补“发起无 WAIT”的检查）。
    for handle, idx in init_idx_by_handle.items():
        if handle not in wait_idx_by_handle:
            op = ops[idx]
            raise EngineError(
                f"IBARRIER 句柄 {handle!r} 缺少对应的 WAIT：每次发起必须恰好对应一条 WAIT",
                rank=rank, line=op.line, source="json",
            )
    return _RankPlan(
        ops=list(ops),
        line_to_idx=line_to_idx,
        wait_idx_by_handle=wait_idx_by_handle,
        init_idx_by_handle=init_idx_by_handle,
    )


def prepare_plans(groups: Dict[str, List[str]],
                  raw_plans: Dict[str, List[dict]]) -> Dict[str, _RankPlan]:
    """复用原引擎的 JSON 解析，再做调度场景特有的 1:1 校验。"""
    parsed = build_plans_from_ops(groups, raw_plans)
    return {rank: _preprocess_rank(rank, ops) for rank, ops in parsed.items()}


def _all_ranks(groups: Dict[str, List[str]],
               plans: Dict[str, _RankPlan]) -> List[str]:
    out: List[str] = []
    for members in groups.values():
        for r in members:
            if r not in out:
                out.append(r)
    for r in plans:
        if r not in out:
            out.append(r)
    return out


def validate_candidates(candidates: Sequence[MoveCandidate],
                        plans: Dict[str, _RankPlan]) -> None:
    """对候选做完整语义校验；任何不合法都抛带 rank/line 上下文的 EngineError(422)。"""
    seen_wait_lines: Set[Tuple[str, int]] = set()
    for cand in candidates:
        if cand.rank not in plans:
            raise EngineError(
                f"候选引用了不存在的 rank {cand.rank!r}",
                rank=cand.rank, line=cand.wait_line, source="json",
            )
        rp = plans[cand.rank]
        key = (cand.rank, cand.wait_line)
        if key in seen_wait_lines:
            raise EngineError(
                f"同一 WAIT（行 {cand.wait_line}）出现了多条移动候选",
                rank=cand.rank, line=cand.wait_line, source="json",
            )
        seen_wait_lines.add(key)

        if cand.wait_line not in rp.line_to_idx:
            raise EngineError(
                f"wait_line={cand.wait_line} 在该 rank 计划中不存在",
                rank=cand.rank, line=cand.wait_line, source="json",
            )
        wait_idx = rp.line_to_idx[cand.wait_line]
        wait_op = rp.ops[wait_idx]
        if wait_op.kind != "WAIT":
            raise EngineError(
                f"wait_line={cand.wait_line} 指向的不是 WAIT 调用",
                rank=cand.rank, line=cand.wait_line, source="json",
            )
        if cand.target_line not in rp.line_to_idx:
            raise EngineError(
                f"target_ibarrier_line={cand.target_line} 在该 rank 计划中不存在",
                rank=cand.rank, line=cand.target_line, source="json",
            )
        target_idx = rp.line_to_idx[cand.target_line]
        target_op = rp.ops[target_idx]
        if target_op.kind != "IBARRIER":
            raise EngineError(
                f"target_ibarrier_line={cand.target_line} 指向的不是 IBARRIER 调用",
                rank=cand.rank, line=cand.target_line, source="json",
            )
        # WAIT 必须晚于自己对应的发起；目标插入点必须严格早于 WAIT 原位置（只允许提前）。
        assert wait_op.handle is not None
        own_init_idx = rp.init_idx_by_handle[wait_op.handle]
        if not own_init_idx < target_idx < wait_idx:
            raise EngineError(
                f"WAIT(行 {cand.wait_line}) 只能提前到其发起(行 {rp.ops[own_init_idx].line})"
                f"之后、自身原位置之前的 IBARRIER 行前，目标行 {cand.target_line} 不满足",
                rank=cand.rank, line=cand.wait_line, source="json",
            )


# --------------------------------------------------------------------------- #
# 计划变换：应用选中的候选子集
# --------------------------------------------------------------------------- #

def apply_moves(plans: Dict[str, _RankPlan],
                selected: Sequence[MoveCandidate]) -> Dict[str, List[Op]]:
    """按选中候选生成调整后的每 rank Op 序列。

    规则：
    * 被选中的 WAIT 从原位置摘下，插入到目标 IBARRIER 之前；
    * 同一插入点的多条 WAIT 按原计划顺序（下标升序）插入——通过按下标升序
      stable 插入天然保证；
    * 未选中的调用相对顺序完全不变。
    """
    # rank -> 目标 IBARRIER 下标 -> 待插入 WAIT 的原下标（按下标升序收集）
    hoppers: Dict[str, Dict[int, List[int]]] = {}
    moved_wait_idx: Dict[str, Set[int]] = {}
    for cand in selected:
        rp = plans[cand.rank]
        w_idx = rp.line_to_idx[cand.wait_line]
        t_idx = rp.line_to_idx[cand.target_line]
        hoppers.setdefault(cand.rank, {}).setdefault(t_idx, [])
        bucket = hoppers[cand.rank][t_idx]
        if w_idx not in bucket:
            bucket.append(w_idx)
        moved_wait_idx.setdefault(cand.rank, set()).add(w_idx)

    adjusted: Dict[str, List[Op]] = {}
    for rank, rp in plans.items():
        rank_hoppers = hoppers.get(rank, {})
        moved = moved_wait_idx.get(rank, set())
        new_ops: List[Op] = []
        for idx, op in enumerate(rp.ops):
            if idx in rank_hoppers:
                # 同一插入点：原下标升序 = 原计划顺序
                for w_idx in sorted(rank_hoppers[idx]):
                    new_ops.append(rp.ops[w_idx])
            if idx not in moved:
                new_ops.append(op)
        adjusted[rank] = new_ops
    return adjusted


# --------------------------------------------------------------------------- #
# 槽位感知固定点仿真
# --------------------------------------------------------------------------- #

def simulate(groups: Dict[str, List[str]],
             plan_ops: Dict[str, List[Op]],
             slot_limits: Dict[str, int]) -> SimResult:
    """按原引擎的“发起 -> 完成判定 -> 唤醒”固定点语义推进，并统计槽位峰值。

    槽位模型：IBARRIER 发起瞬间 in_flight += 1（占用槽位）；其对应 WAIT 因
    barrier 完成而返回的瞬间 in_flight -= 1（释放槽位）。峰值为整个执行过程中
    in_flight 的最大值。

    实现上把原引擎的固定点扫描改写为等价的事件驱动形式：barrier 一旦在发起
    阶段满足“全员到齐”就标记完成；等待它的 rank 进入唤醒队列，唤醒后继续
    推进，可能再发起或再阻塞。与逐轮扫描的固定点完全等价（完成集合只增不减、
    唤醒条件单调），但总体复杂度为 O(调用总数)，可支撑上千条调用 × 256 子集
    的穷举。rank 处理沿用字典序以保持确定性。
    """
    all_ranks = _all_ranks(groups, {r: _RankPlan(plan_ops[r], {}, {}, {})
                                    for r in plan_ops})

    pc: Dict[str, int] = {r: 0 for r in all_ranks}
    done: Dict[str, bool] = {r: False for r in all_ranks}
    waiting: Dict[str, Optional[BarrierKey]] = {r: None for r in all_ranks}
    in_flight: Dict[str, int] = {r: 0 for r in all_ranks}
    peaks: Dict[str, int] = {r: 0 for r in all_ranks}
    violations: Dict[str, int] = {}

    initiators: Dict[BarrierKey, Set[str]] = {}
    member_sets = {g: set(m) for g, m in groups.items()}
    completed: Set[BarrierKey] = set()
    wake_queue: List[str] = []

    def note_violation(rank: str, value: int) -> None:
        if value > slot_limits.get(rank, 0):
            violations[rank] = max(violations.get(rank, 0), value)

    def complete_if_ready(key: BarrierKey) -> None:
        if key not in completed and initiators[key] == member_sets[key.group]:
            completed.add(key)

    def advance(rank: str) -> None:
        """让一个当前可运行的 rank 一路跑到下一条阻塞 WAIT 或计划结束。"""
        ops = plan_ops.get(rank, [])
        while not done[rank] and waiting[rank] is None:
            if pc[rank] >= len(ops):
                done[rank] = True
                return
            op = ops[pc[rank]]
            if op.kind == "IBARRIER":
                assert op.target is not None
                initiators.setdefault(op.target, set()).add(rank)
                pc[rank] += 1
                in_flight[rank] += 1
                peaks[rank] = max(peaks[rank], in_flight[rank])
                note_violation(rank, in_flight[rank])
                complete_if_ready(op.target)
            else:  # WAIT
                assert op.target is not None
                if op.target in completed:
                    # 屏障已完成：WAIT 立即返回并释放槽位，不进入阻塞
                    pc[rank] += 1
                    in_flight[rank] -= 1
                    continue
                waiting[rank] = op.target
                # 阻塞登记的瞬间也可能恰好凑齐最后一个发起
                complete_if_ready(op.target)
                if op.target in completed:
                    waiting[rank] = None
                    pc[rank] += 1
                    in_flight[rank] -= 1
                    continue
                return  # 真正阻塞，等待唤醒队列

    # 主循环：每轮先推进所有“可运行”的 rank（字典序，确定性），
    # 再统一处理唤醒队列，与原引擎的阶段划分保持一致。
    progress = True
    while progress:
        progress = False
        for rank in sorted(all_ranks):
            if not done[rank] and waiting[rank] is None:
                before = pc[rank]
                advance(rank)
                if pc[rank] != before or done[rank]:
                    progress = True

        # 收集所有等待已完成 barrier 的 rank（同时唤醒，顺序不影响结果）
        for rank in sorted(all_ranks):
            if waiting[rank] is not None and waiting[rank] in completed:
                wake_queue.append(rank)
        while wake_queue:
            rank = wake_queue.pop(0)
            if waiting[rank] is None or waiting[rank] not in completed:
                continue
            waiting[rank] = None
            pc[rank] += 1
            in_flight[rank] -= 1
            progress = True

    blocked = sorted(r for r in all_ranks if waiting[r] is not None)
    return SimResult(
        completed=not blocked,
        peaks=peaks,
        blocked_ranks=blocked,
        limit_violations=violations,
    )


# --------------------------------------------------------------------------- #
# 子集枚举与最优解搜索
# --------------------------------------------------------------------------- #

def _subsets_in_order(n: int):
    """按 (元素个数, 位掩码数值) 升序产出 0..2^n-1 的所有子集掩码。

    元素个数升序保证第一个可行解即移动条数最少；同大小按掩码升序保证
    候选序号字典序最小、输出确定。
    """
    for size in range(n + 1):
        for combo in combinations(range(n), size):
            mask = 0
            for bit in combo:
                mask |= 1 << bit
            yield mask


def find_schedule(groups: Dict[str, List[str]],
                  plans: Dict[str, _RankPlan],
                  slot_limits: Dict[str, int],
                  candidates: Sequence[MoveCandidate]) -> dict:
    """穷举候选子集，返回移动 WAIT 最少的可行方案；全部不可行则返回无解诊断。"""
    all_ranks = _all_ranks(groups, plans)
    limits = {r: slot_limits[r] for r in all_ranks}

    # 用原引擎复核原计划本身的同步可完成性（移动 WAIT 只能提前阻塞点，
    # 无法补齐缺失的发起，原计划 deadlock 时任何前移都不可能救活）。
    original_ops = {r: rp.ops for r, rp in plans.items()}
    baseline = analyze(groups, original_ops)
    baseline_sim = simulate(groups, original_ops, limits)
    if baseline["status"] != "completed":
        return {
            "status": "no_solution",
            "reason": "original_plan_deadlock",
            "message": "原计划在同步语义下已无法跑完（deadlock），提前 WAIT 不能补齐缺失的发起",
            "slot_limits": limits,
            "baseline_peaks": baseline_sim.peaks,
            "baseline_blocked_ranks": baseline_sim.blocked_ranks,
            "subsets_checked": 0,
            "moved_waits": [],
        }

    best: Optional[dict] = None
    subsets_checked = 0
    # 无解诊断：记录所有尝试过的子集中，每个 rank 出现过的最小峰值，
    # 方便调用方判断“差多少槽位”。
    min_seen_peak = dict(baseline_sim.peaks)

    for mask in _subsets_in_order(len(candidates)):
        selected = [candidates[i] for i in range(len(candidates))
                    if mask & (1 << i)]
        adjusted_ops = apply_moves(plans, selected)
        sim = simulate(groups, adjusted_ops, limits)
        subsets_checked += 1
        for r, peak in sim.peaks.items():
            if r not in min_seen_peak or peak < min_seen_peak[r]:
                min_seen_peak[r] = peak

        if sim.completed and not sim.limit_violations:
            best = {
                "mask": mask,
                "selected": selected,
                "adjusted_ops": adjusted_ops,
                "sim": sim,
            }
            break  # 按移动数升序枚举，首个可行解即最优

    if best is None:
        over = {r: {"limit": limits[r], "min_peak_seen": min_seen_peak.get(r, 0)}
                for r in sorted(all_ranks)
                if min_seen_peak.get(r, 0) > limits[r]}
        return {
            "status": "no_solution",
            "reason": "slot_limit_unreachable",
            "message": "在允许的 WAIT 提前范围内，没有任何调整方案能让各 rank 全程不超槽位上限并跑完",
            "slot_limits": limits,
            "min_peaks_seen": min_seen_peak,
            "over_limit_ranks": over,
            "subsets_checked": subsets_checked,
            "moved_waits": [],
        }

    return {
        "status": "feasible",
        "mask": best["mask"],
        "selected": best["selected"],
        "adjusted_ops": best["adjusted_ops"],
        "sim": best["sim"],
        "subsets_checked": subsets_checked,
    }


# --------------------------------------------------------------------------- #
# 响应组装
# --------------------------------------------------------------------------- #

def _op_to_json(op: Op) -> dict:
    if op.kind == "IBARRIER":
        return {"type": "IBARRIER", "group": op.group, "handle": op.handle}
    return {"type": "WAIT", "handle": op.handle}


def build_feasible_response(groups: Dict[str, List[str]],
                            plans: Dict[str, _RankPlan],
                            slot_limits: Dict[str, int],
                            result: dict) -> dict:
    """把可行方案组装成可直接回送 /api/analyze 的完整计划。"""
    adjusted_ops: Dict[str, List[Op]] = result["adjusted_ops"]
    sim: SimResult = result["sim"]
    selected: List[MoveCandidate] = result["selected"]

    adjusted_plans = {
        rank: [_op_to_json(op) for op in adjusted_ops.get(rank, [])]
        for rank in plans
    }

    # 生成每条移动的前后行号对照（行号按调整后数组重新计数，从 1 开始）。
    moved_records = []
    for cand in sorted(selected, key=lambda c: c.index):
        new_pos = next(
            idx for idx, op in enumerate(adjusted_ops[cand.rank], start=1)
            if op.kind == "WAIT"
            and op.line == cand.wait_line
        )
        moved_records.append({
            "rank": cand.rank,
            "wait_line": cand.wait_line,
            "target_ibarrier_line": cand.target_line,
            "new_line": new_pos,
        })

    all_ranks = _all_ranks(groups, plans)
    return {
        "status": "feasible",
        "groups": {g: list(m) for g, m in sorted(groups.items())},
        "plans": adjusted_plans,
        "slot_limits": {r: slot_limits[r] for r in sorted(all_ranks)},
        "slot_peaks": {r: sim.peaks[r] for r in sorted(sim.peaks)},
        "moved_count": len(moved_records),
        "moved_waits": moved_records,
        "subsets_checked": result["subsets_checked"],
    }
