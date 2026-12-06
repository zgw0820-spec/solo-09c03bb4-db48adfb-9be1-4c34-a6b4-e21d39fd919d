"""FastAPI 入口：提供 JSON、multipart 文件、数据目录三种分析入口。"""

from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Dict, List, Optional

from fastapi import FastAPI, File, Form, HTTPException, UploadFile
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .engine import (
    EngineError,
    analyze,
    build_plans_from_ops,
    parse_groups_text,
    parse_plan_text,
)
from .planner import (
    MAX_MOVED_WAITS_LIMIT,
    MoveCandidate,
    build_feasible_response,
    find_schedule,
    prepare_plans,
    validate_candidates,
)

DATA_ROOT = Path(os.environ.get("MPI_DATA_ROOT", "/data")).resolve()
_RANK_FILE = re.compile(r"^rank_(?P<id>[A-Za-z0-9_\-\.]+)\.txt$")


class CallItem(BaseModel):
    type: str = Field(..., description="IBARRIER 或 WAIT（可带 MPI_ 前缀）")
    group: Optional[str] = Field(None, description="IBARRIER 的通信组")
    handle: str = Field(..., description="IBARRIER 产生的句柄，或 WAIT 引用的句柄")


class AnalyzeRequest(BaseModel):
    groups: Dict[str, List[str]] = Field(
        ..., description="通信组成员表：组名 -> 成员 rank 列表"
    )
    plans: Dict[str, List[CallItem]] = Field(
        ..., description="每个 rank 的调用顺序，数组下标即行号（从 1 开始）"
    )


class MoveCandidateItem(BaseModel):
    rank: str = Field(..., description="WAIT 所在 rank")
    wait_line: int = Field(
        ..., ge=1,
        description="待提前 WAIT 在原计划中的物理行（plans 数组下标，从 1 开始）",
    )
    target_ibarrier_line: int = Field(
        ..., ge=1,
        description="同 rank 的目标 IBARRIER 物理行，WAIT 将移到该行之前；"
                    "必须严格位于该 WAIT 对应发起之后、WAIT 原位置之前",
    )


class ScheduleRequest(BaseModel):
    groups: Dict[str, List[str]] = Field(
        ..., description="通信组成员表：组名 -> 成员 rank 列表（与 /api/analyze 一致）"
    )
    plans: Dict[str, List[CallItem]] = Field(
        ..., description="每个 rank 的调用顺序，数组下标即行号（从 1 开始），与 /api/analyze 一致"
    )
    slot_limits: Dict[str, int] = Field(
        ..., description="各 rank 的请求槽位上限：一次 IBARRIER 发起占 1 槽，对应 WAIT 返回释放"
    )
    candidates: List[MoveCandidateItem] = Field(
        ...,
        description=f"允许提前的 WAIT 候选，最多 {MAX_MOVED_WAITS_LIMIT} 条，超出返回 422",
    )
    max_moved_waits: Optional[int] = Field(
        default=MAX_MOVED_WAITS_LIMIT,
        ge=0, le=MAX_MOVED_WAITS_LIMIT,
        description=f"实际最多提前的 WAIT 条数，0..{MAX_MOVED_WAITS_LIMIT}，缺省取候选数与硬上限的较小值",
    )


app = FastAPI(
    title="MPI Ibarrier Wait 调用计划演练器",
    version="1.0.0",
    description="读入通信组成员表和各 rank 调用顺序，演练 MPI_Ibarrier/MPI_Wait，"
                "定位第一次无法推进时卡住的行、组、轮次，以及互等环和缺席成员。",
)


def _run_analysis(groups: dict, plans_text_or_ops, *, from_files: bool):
    try:
        if from_files:
            plan_ops = {}
            for rank, (text, src) in plans_text_or_ops.items():
                plan_ops[rank] = parse_plan_text(rank, text, groups, source=src)
        else:
            plan_ops = build_plans_from_ops(groups, plans_text_or_ops)
        return analyze(groups, plan_ops)
    except EngineError as exc:
        raise HTTPException(status_code=422, detail=exc.to_detail()) from exc


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "data_root": str(DATA_ROOT),
            "data_root_exists": DATA_ROOT.is_dir()}


@app.post("/api/analyze")
def analyze_json(req: AnalyzeRequest) -> dict:
    """JSON 入口：直接提交组成员表与各 rank 调用数组。"""
    if not req.groups:
        raise HTTPException(status_code=422, detail={"error": "通信组成员表为空"})
    groups = {gid: list(dict.fromkeys(members)) for gid, members in req.groups.items()}
    raw = {rank: [item.model_dump() for item in ops] for rank, ops in req.plans.items()}
    return _run_analysis(groups, raw, from_files=False)


@app.post("/api/schedule")
def schedule_json(req: ScheduleRequest) -> dict:
    """槽位感知的 WAIT 提前规划入口（JSON，计划格式与 /api/analyze 完全一致）。

    在至多 ``max_moved_waits`` 条候选 WAIT 可提前的约束下，穷举候选子集，
    返回移动 WAIT 最少、各 rank 全程不超槽位上限且能按原同步规则跑完的完整
    计划；不存在这样的方案时返回 ``status=no_solution`` 与诊断信息。
    输入本身不合法（未知组、1:1 配对破坏、候选非法等）返回 HTTP 422。
    """
    if not req.groups:
        raise HTTPException(status_code=422, detail={"error": "通信组成员表为空"})
    groups = {gid: list(dict.fromkeys(members)) for gid, members in req.groups.items()}
    raw = {rank: [item.model_dump() for item in ops] for rank, ops in req.plans.items()}

    try:
        plans = prepare_plans(groups, raw)

        all_ranks: List[str] = []
        for members in groups.values():
            for r in members:
                if r not in all_ranks:
                    all_ranks.append(r)
        for r in plans:
            if r not in all_ranks:
                all_ranks.append(r)

        # 槽位上限：每个相关 rank 都必须给出，且为正整数。
        for rank, limit in req.slot_limits.items():
            if limit < 1:
                raise EngineError(
                    f"rank {rank} 的槽位上限必须 >= 1，实际为 {limit}",
                    rank=rank, source="json",
                )
        missing = [r for r in all_ranks if r not in req.slot_limits]
        if missing:
            raise EngineError(
                f"以下 rank 缺少槽位上限: {', '.join(sorted(missing))}",
                source="json",
            )
        unknown = sorted(set(req.slot_limits) - set(all_ranks))
        if unknown:
            raise EngineError(
                f"槽位上限引用了不属于任何通信组、也没有计划的 rank: {', '.join(unknown)}",
                source="json",
            )
        slot_limits = {r: req.slot_limits[r] for r in all_ranks}

        if len(req.candidates) > MAX_MOVED_WAITS_LIMIT:
            raise EngineError(
                f"最多只允许 {MAX_MOVED_WAITS_LIMIT} 条提前候选，"
                f"实际收到 {len(req.candidates)} 条",
                source="json",
            )
        candidates = [
            MoveCandidate(
                index=i,
                rank=item.rank,
                wait_line=item.wait_line,
                target_line=item.target_ibarrier_line,
            )
            for i, item in enumerate(req.candidates)
        ]
        validate_candidates(candidates, plans)

        budget = req.max_moved_waits
        if budget is None:
            budget = len(candidates)
        if budget > len(candidates):
            budget = len(candidates)

        result = find_schedule(groups, plans, slot_limits, candidates)

        if result["status"] != "feasible":
            return result

        # 预算约束：枚举器按移动数升序返回全局最优；若最优仍超预算，
        # 说明所有不超预算的子集都已验证失败，按无解处理。
        if len(result["selected"]) > budget:
            return {
                "status": "no_solution",
                "reason": "max_moved_waits_exceeded",
                "message": (
                    f"满足槽位上限至少需要移动 {len(result['selected'])} 条 WAIT，"
                    f"超过 max_moved_waits={budget}"
                ),
                "slot_limits": slot_limits,
                "min_moves_required": len(result["selected"]),
                "subsets_checked": result["subsets_checked"],
                "moved_waits": [],
            }

        return build_feasible_response(groups, plans, slot_limits, result)
    except EngineError as exc:
        raise HTTPException(status_code=422, detail=exc.to_detail()) from exc


@app.post("/api/analyze/files")
async def analyze_files(
    groups_file: UploadFile = File(..., description="通信组成员表文本"),
    rank_files: List[UploadFile] = File(..., description="rank_<id>.txt 调用顺序文件"),
) -> dict:
    """multipart 入口：上传组成员表与若干 rank_<id>.txt。"""
    try:
        groups_text = (await groups_file.read()).decode("utf-8")
        groups = parse_groups_text(groups_text, source=groups_file.filename or "groups")
    except UnicodeDecodeError as exc:
        raise HTTPException(status_code=422,
                            detail={"error": f"成员表不是 UTF-8 文本: {exc}"})
    plans = {}
    for up in rank_files:
        name = up.filename or ""
        m = _RANK_FILE.match(name)
        if not m:
            raise HTTPException(
                status_code=422,
                detail={"error": f"调用文件名需为 rank_<id>.txt，实际为 {name!r}"},
            )
        try:
            text = (await up.read()).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=422,
                                detail={"error": f"{name} 不是 UTF-8 文本: {exc}"})
        plans[m.group("id")] = (text, name)
    if not plans:
        raise HTTPException(status_code=422, detail={"error": "未提供任何 rank 调用文件"})
    return _run_analysis(groups, plans, from_files=True)


@app.post("/api/analyze/dir")
def analyze_dir(path: str = Form(..., description="DATA_ROOT 下的子目录名")) -> dict:
    """数据目录入口：读取容器内 /data/<path>/ 下的 groups.txt 与 rank_*.txt。"""
    candidate = (DATA_ROOT / path).resolve()
    # 防路径穿越：解析后的真实路径必须仍在 DATA_ROOT 之内。
    if DATA_ROOT not in candidate.parents and candidate != DATA_ROOT:
        raise HTTPException(status_code=400, detail={"error": "路径越界，拒绝访问"})
    if not candidate.is_dir():
        raise HTTPException(status_code=404,
                            detail={"error": f"目录不存在: {candidate}"})
    groups_path = candidate / "groups.txt"
    if not groups_path.is_file():
        raise HTTPException(status_code=404,
                            detail={"error": f"缺少成员表文件: {groups_path}"})
    try:
        groups = parse_groups_text(groups_path.read_text(encoding="utf-8"),
                                   source=str(groups_path))
    except UnicodeDecodeError as exc:
        raise HTTPException(status_code=422,
                            detail={"error": f"成员表不是 UTF-8 文本: {exc}"})
    plans = {}
    for f in sorted(candidate.iterdir()):
        m = _RANK_FILE.match(f.name)
        if not m or not f.is_file():
            continue
        try:
            text = f.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=422,
                                detail={"error": f"{f.name} 不是 UTF-8 文本: {exc}"})
        plans[m.group("id")] = (text, str(f))
    if not plans:
        raise HTTPException(status_code=422,
                            detail={"error": f"目录 {candidate} 下没有 rank_*.txt"})
    return _run_analysis(groups, plans, from_files=True)


@app.exception_handler(EngineError)
def engine_error_handler(_request, exc: EngineError) -> JSONResponse:  # pragma: no cover
    return JSONResponse(status_code=422, content={"detail": exc.to_detail()})
