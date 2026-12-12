"""同轮核验与续办路由：把「任务进度回执 → 续办领取 → 行级合并 → 复查确认 →
轮次报告（每行可追执行回执）」串成一条可恢复的业务链。

所有端点同时挂在 /api/pipeline/... 与 /api/rounds/... 两套路径下，
请求参数既支持 JSON body，也支持 query / form，方便验收脚本与值班终端调用。
"""
from __future__ import annotations

import time
import uuid
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from app.schemas import ActionResult
from app.services import service_for
from app.services.progress import new_receipt_id, now_text, parse_int

router = APIRouter(tags=["同轮核验与续办"])

LIST_KEYS = ("samples", "sample_list", "采样", "采样编号", "采样清单", "数据集列表", "rows")
REF_KEYS = ("round_ref", "round", "轮次编号", "任务编号", "task_ref", "batch_ref", "批次编号")
NODE_KEYS = ("node", "worker", "执行节点", "操作人员", "值班员")


async def read_params(request: Request) -> dict[str, Any]:
    """合并 query（含重复键）、JSON body、form，返回普通 dict。"""
    data: dict[str, Any] = {}
    for key, value in request.query_params.multi_items():
        if key in data:
            if not isinstance(data[key], list):
                data[key] = [data[key]]
            data[key].append(value)
        else:
            data[key] = value
    content_type = request.headers.get("content-type", "")
    try:
        if "application/json" in content_type:
            body = await request.json()
            if isinstance(body, dict):
                data.update(body)
        elif "application/x-www-form-urlencoded" in content_type or "multipart/form-data" in content_type:
            form = await request.form()
            data.update({k: v for k, v in form.multi_items()})
    except Exception:
        pass
    return data


def first(params: dict[str, Any], keys: tuple[str, ...], default: Any = None) -> Any:
    for key in keys:
        if key in params and params[key] not in (None, "", []):
            return params[key]
    return default


def as_bool(value: Any, default: bool = False) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    return str(value).strip().lower() in ("1", "true", "yes", "y", "是", "true")


def as_sample_list(value: Any) -> list[Any]:
    if value is None:
        return []
    if isinstance(value, list):
        return value
    return [value]


def answer_line(info: dict[str, Any]) -> str:
    sample = info["sample"]
    if info["state"] == "confirmed":
        return f"{sample} 已正式确认，无需再办，原凭据 {info.get('credential_receipt') or info.get('original_receipt')}"
    if info["state"] == "submitted":
        return (
            f"{sample} 已提交但尚未正式确认，仍需办结：可凭原办件 {info.get('original_receipt') or info.get('latest_receipt')} "
            "续办确认，也可在确认前重新核验"
        )
    return f"{sample} 尚未核验，需要领取执行"


def claim_answer(view: dict[str, Any], *, claimed: str | None, mode: str, token: str | None,
                 lease_id: int | None, node: str) -> dict[str, Any]:
    samples = view["samples"]
    lines = {key: answer_line(info) for key, info in samples.items()}
    still_open = [key for key, info in samples.items() if info["needs_work"]]
    message_parts = []
    if claimed:
        if mode == "already_confirmed":
            message_parts.append(f"{claimed} 已确认，本次不重复领取")
        else:
            verb = "续办现有办件" if mode == "continue" else "领取未核验采样"
            message_parts.append(f"节点 {node} {verb}：{claimed}")
    else:
        message_parts.append("没有可领取的采样")
    if view.get("submitted"):
        message_parts.append("已提交待确认：" + "、".join(view["submitted"]))
    if view.get("unverified"):
        message_parts.append("未核验：" + "、".join(view["unverified"]))
    if view.get("confirmed"):
        message_parts.append("已确认：" + "、".join(view["confirmed"]))
    return {
        "round_ref": view["round_ref"],
        "node": node,
        "claimed_sample": claimed,
        "mode": mode,
        "claim_token": token,
        "lease_id": lease_id,
        "samples": samples,
        "conclusions": lines,
        "still_required": still_open,
        "message": "；".join(message_parts) + "。",
    }


# ---------------------------------------------------------------------------
# 轮次登记 / 查询
# ---------------------------------------------------------------------------
@router.post("/api/pipeline/rounds", response_model=ActionResult, summary="登记同轮核验轮次")
@router.post("/api/rounds", response_model=ActionResult, summary="登记同轮核验轮次（别名）")
async def open_round(request: Request) -> ActionResult:
    p = await read_params(request)
    progress_svc = service_for("progress")
    ref = first(p, REF_KEYS)
    if not ref:
        ref = f"ROUND-{int(time.time())}-{uuid.uuid4().hex[:6].upper()}"
    samples_raw = first(p, LIST_KEYS)
    result = progress_svc.open_round(
        str(ref),
        as_sample_list(samples_raw),
        node=str(first(p, NODE_KEYS, "duty")),
        ruleset_id=parse_int(first(p, ("ruleset_id", "规则集编号"), 0)) or None,
        note=str(first(p, ("note", "附注", "说明"), "") or ""),
    )
    if not result.get("ok"):
        return ActionResult(ok=False, message=result.get("message", "轮次登记失败"))
    return ActionResult(
        ok=True,
        message=result.get("message", "轮次已登记"),
        entry={"round": result["round"], "idempotent": result.get("idempotent", False),
               "progress": result["progress"]},
    )


@router.get("/api/pipeline/rounds", response_model=ActionResult, summary="列出核验轮次")
@router.get("/api/rounds", response_model=ActionResult, summary="列出核验轮次（别名）")
async def list_rounds() -> ActionResult:
    rounds = service_for("progress").list_rounds()
    return ActionResult(ok=True, message=f"共 {len(rounds)} 个核验轮次",
                        entry={"rounds": rounds, "total": len(rounds)})


@router.get("/api/pipeline/rounds/{round_ref}", response_model=ActionResult, summary="查询轮次进度回执与各行状态")
@router.get("/api/rounds/{round_ref}", response_model=ActionResult, summary="查询轮次状态（别名）")
async def round_status(round_ref: str) -> ActionResult:
    view = service_for("progress").get_round(round_ref)
    if view is None:
        return JSONResponse(
            status_code=404,
            content={"detail": f"核验轮次 {round_ref} 不存在，请先登记"},
        )
    return ActionResult(ok=True, message="轮次进度回执", entry=view)


@router.get("/api/pipeline/rounds/{round_ref}/receipts", response_model=ActionResult, summary="列出轮次全部执行回执")
@router.get("/api/rounds/{round_ref}/receipts", response_model=ActionResult, summary="列出轮次执行回执（别名）")
async def round_receipts(round_ref: str) -> ActionResult:
    view = service_for("progress").get_round(round_ref)
    if view is None:
        return JSONResponse(status_code=404, content={"detail": f"核验轮次 {round_ref} 不存在"})
    return ActionResult(ok=True, message=f"轮次 {round_ref} 共 {len(view['receipts'])} 条回执",
                        entry={"round_ref": round_ref, "receipts": view["receipts"]})


# ---------------------------------------------------------------------------
# 执行回执提交（任务进度回执的行级合并口）
# ---------------------------------------------------------------------------
def _receipt_kwargs(p: dict[str, Any], ref: str) -> dict[str, Any]:
    samples = first(p, LIST_KEYS)
    sample_single = first(p, ("sample", "采样", "采样编号", "行编号"))
    if samples in (None, "") and sample_single not in (None, ""):
        samples = sample_single
    status = str(first(p, ("status", "state", "确认状态", "行状态"), "submitted") or "submitted")
    return dict(
        task_ref=str(ref),
        node=str(first(p, NODE_KEYS, "unknown-node")),
        samples=as_sample_list(samples) if samples not in (None, "") else None,
        claimed_processed=parse_int(first(p, ("processed", "processed_rows", "已处理行", "行数", "申报行数"), None), None)
        if first(p, ("processed", "processed_rows", "已处理行", "行数", "申报行数")) not in (None, "")
        else None,
        stage=str(first(p, ("stage", "当前阶段", "阶段"), "") or "") or None,
        receipt_id=str(first(p, ("receipt_id", "回执编号", "receipt_no", "幂等键"), "") or "") or None,
        status=status,
        passed=as_bool(first(p, ("passed", "通过", "校验通过"), True), True),
        note=str(first(p, ("note", "附注", "说明", "message"), "") or ""),
        source=str(first(p, ("source", "来源"), "receipt") or "receipt"),
        reviewer=str(first(p, ("reviewer", "复查人员", "确认人"), "") or "") or None,
        claim_token=str(first(p, ("claim_token", "领取令牌", "token"), "") or "") or None,
    )


@router.post("/api/pipeline/rounds/{round_ref}/receipts", response_model=ActionResult,
             summary="提交一行/多行执行回执（迟到回执合并防回退）")
@router.post("/api/rounds/{round_ref}/receipts", response_model=ActionResult,
             summary="提交执行回执（别名）")
async def submit_round_receipt(round_ref: str, request: Request) -> ActionResult:
    p = await read_params(request)
    result = service_for("progress").register_receipt(**_receipt_kwargs(p, round_ref))
    return ActionResult(ok=result.get("ok", False), message=result.get("message", "回执已处理"), entry=result)


@router.post("/api/pipeline/progress-receipt", response_model=ActionResult,
             summary="任务进度回执登记（按任务/轮次编号合并）")
@router.post("/api/progress-receipt", response_model=ActionResult,
             summary="任务进度回执登记（别名）")
async def submit_progress_receipt(request: Request) -> ActionResult:
    p = await read_params(request)
    ref = first(p, REF_KEYS)
    if not ref:
        return ActionResult(ok=False, message="缺少任务/轮次编号（round_ref/task_ref/任务编号）")
    result = service_for("progress").register_receipt(**_receipt_kwargs(p, str(ref)))
    return ActionResult(ok=result.get("ok", False), message=result.get("message", "回执已处理"), entry=result)


# ---------------------------------------------------------------------------
# 续办领取（领取答复明确每笔采样是否还要办）
# ---------------------------------------------------------------------------
def _do_claim(ref: str, p: dict[str, Any]) -> ActionResult:
    progress_svc = service_for("progress")
    claim_svc = service_for("claim")
    view = progress_svc.get_round(ref)
    if view is None:
        return ActionResult(ok=False, message=f"核验轮次 {ref} 不存在，请先通过 /api/pipeline/rounds 登记")
    node = str(first(p, NODE_KEYS, "continuation-node"))
    sample = first(p, ("sample", "采样", "采样编号", "claim_sample"))
    sample = str(sample) if sample not in (None, "") else None
    include_submitted = as_bool(first(p, ("include_submitted", "含待确认", "允许续办待确认"), False))
    ttl = parse_int(first(p, ("ttl_seconds", "ttl", "租约秒数"), 300), 300)
    key, mode, _existing = progress_svc.select_claimable(
        view, sample=sample, include_submitted=include_submitted
    )
    token = None
    lease_id = None
    if key and mode in ("verify", "continue"):
        token = uuid.uuid4().hex
        applied = progress_svc.apply_claim(
            ref, key, node, token, mode=mode, ttl_seconds=ttl
        )
        if not applied.get("ok"):
            return ActionResult(ok=False, message=applied.get("message", "领取失败"))
        lease = claim_svc.acquire_lease(
            ref, node, ttl_seconds=ttl,
            extra={
                "采样编号": key,
                "领取令牌": token,
                "租约类型": "轮次采样续办",
                "领取模式": "续办现有办件" if mode == "continue" else "领取未核验采样",
            },
        )
        lease_id = (lease.get("lease") or {}).get("id")
    fresh = progress_svc.get_round(ref)
    answer = claim_answer(
        fresh, claimed=key, mode=mode if key else "none",
        token=token, lease_id=lease_id, node=node,
    )
    if mode == "unknown":
        return ActionResult(ok=False, message=f"采样 {sample} 不在轮次 {ref} 的清单中", entry=answer)
    return ActionResult(ok=True, message=answer["message"], entry=answer)


@router.post("/api/pipeline/rounds/{round_ref}/claim", response_model=ActionResult,
             summary="续办入口：领取未核验采样并获得各行办理状态答复")
@router.post("/api/rounds/{round_ref}/claim", response_model=ActionResult,
             summary="续办领取（别名）")
async def claim_round(round_ref: str, request: Request) -> ActionResult:
    p = await read_params(request)
    return _do_claim(round_ref, p)


@router.post("/api/pipeline/continue", response_model=ActionResult,
             summary="续办入口（按进度回执领取，等价于 rounds/{ref}/claim）")
@router.post("/api/continue", response_model=ActionResult, summary="续办入口（别名）")
async def continue_round(request: Request) -> ActionResult:
    p = await read_params(request)
    ref = first(p, REF_KEYS)
    if not ref:
        return ActionResult(ok=False, message="缺少任务/轮次编号（round_ref/task_ref/任务编号）")
    return _do_claim(str(ref), p)


# ---------------------------------------------------------------------------
# 复查确认（接受续办现有办件，也接受未正式确认前重验）
# ---------------------------------------------------------------------------
@router.post("/api/pipeline/rounds/{round_ref}/confirm", response_model=ActionResult,
             summary="复查确认采样行（continue 续办 / reverify 重验）")
@router.post("/api/rounds/{round_ref}/confirm", response_model=ActionResult, summary="复查确认（别名）")
async def confirm_round(round_ref: str, request: Request) -> ActionResult:
    p = await read_params(request)
    samples_raw = first(p, LIST_KEYS) or first(p, ("samples", "sample", "采样"))
    samples = [str(s) for s in as_sample_list(samples_raw)] if samples_raw not in (None, "") else None
    reviewer = str(first(p, ("reviewer", "复查人员", "确认人"), "复查人员"))
    decision = str(first(p, ("decision", "方式"), "continue")).strip().lower()
    if decision not in ("continue", "reverify"):
        decision = "continue"
    receipt_id = first(p, ("receipt_id", "回执编号", "采纳回执"))
    result = service_for("progress").confirm_rows(
        round_ref,
        samples=samples,
        reviewer=reviewer,
        decision=decision,
        receipt_id=str(receipt_id) if receipt_id else None,
    )
    if not result.get("ok"):
        return ActionResult(ok=False, message=result.get("message", "确认失败"))
    audit_entry = None
    try:
        audit_svc = service_for("audit")
        audit_entry, missing = audit_svc.create_entry({
            "操作时间": now_text(),
            "操作类型": "轮次核验复查确认",
            "操作人员": reviewer,
            "影响任务": round_ref,
            "登记编号": f"AUDIT-{round_ref}-{uuid.uuid4().hex[:6].upper()}",
            "附注": f"方式={decision}；确认行={','.join(result.get('confirmed', []))}",
        })
        if audit_entry is not None and not missing:
            audit_svc.run_action(audit_entry["id"], "确认审计")
    except Exception:
        audit_entry = None
    return ActionResult(
        ok=True,
        message=result.get("message", "复查确认完成"),
        entry={"confirmed": result["confirmed"], "notes": result.get("notes", []),
               "round": result["view"], "audit": audit_entry},
    )


# ---------------------------------------------------------------------------
# 轮次报告：三笔（或 N 笔）采样只计 N 行，每行追到执行回执
# ---------------------------------------------------------------------------
@router.post("/api/pipeline/rounds/{round_ref}/report", response_model=ActionResult,
             summary="按轮次台账生成采纳报告（行数=采样数，逐行附执行回执）")
@router.post("/api/rounds/{round_ref}/report", response_model=ActionResult, summary="生成轮次报告（别名）")
async def round_report(round_ref: str, request: Request) -> ActionResult:
    p = await read_params(request)
    progress_svc = service_for("progress")
    report_svc = service_for("report")
    view = progress_svc.get_round(round_ref)
    if view is None:
        return ActionResult(ok=False, message=f"核验轮次 {round_ref} 不存在")
    events_by_id = {e.get("回执编号"): e for e in view["receipts"]}
    adopted: list[dict[str, Any]] = []
    for key in [s["sample"] for s in view["samples"].values()]:
        info = view["samples"][key]
        if info["state"] == "unverified" or not info.get("receipts"):
            continue
        receipt_id = (
            info.get("credential_receipt")
            or info.get("latest_receipt")
            or info.get("original_receipt")
            or info["receipts"][-1]
        )
        event = events_by_id.get(receipt_id, {})
        adopted.append({
            "sample": key,
            "receipt_id": receipt_id,
            "node": event.get("节点") or info.get("node", ""),
            "passed": bool(event.get("通过", True)),
            "state": info["state"],
        })
    reviewer = str(first(p, ("reviewer", "复查人员", "负责人"), "round-review"))
    note = str(first(p, ("note", "附注"), "") or "")
    result = report_svc.generate_round_report(round_ref, adopted, reviewer=reviewer, note=note)
    progress_svc.update_pipeline_progress(
        round_ref, "completed", len(adopted), view["total_rows"] or len(adopted)
    )
    traceability = [
        {"sample": row["sample"], "receipt_id": row["receipt_id"], "node": row["node"]}
        for row in adopted
    ]
    return ActionResult(
        ok=True,
        message=f"本轮采纳 {len(adopted)} 行，各行执行回执已写入报告",
        entry={
            "report": result["report"],
            "traceability": traceability,
            "round": progress_svc.get_round(round_ref),
            "idempotent": result.get("idempotent", False),
        },
    )


# ---------------------------------------------------------------------------
# 交接：把原回执与未办结状态写入班次交接记录
# ---------------------------------------------------------------------------
@router.post("/api/pipeline/rounds/{round_ref}/handover", response_model=ActionResult,
             summary="凭进度回执办理班次交接（保留原回执凭据）")
@router.post("/api/rounds/{round_ref}/handover", response_model=ActionResult, summary="班次交接（别名）")
async def round_handover(round_ref: str, request: Request) -> ActionResult:
    p = await read_params(request)
    progress_svc = service_for("progress")
    handover_svc = service_for("handover")
    view = progress_svc.get_round(round_ref)
    if view is None:
        return ActionResult(ok=False, message=f"核验轮次 {round_ref} 不存在")
    from_node = str(first(p, ("from_node", "交出人员", "old_node"), "node-old"))
    to_node = str(first(p, ("to_node", "接班人员", "node"), "node-continuation"))
    pending_desc = []
    for key, info in view["samples"].items():
        if info["state"] != "confirmed":
            pending_desc.append(answer_line(info))
    original_credentials = {
        key: info.get("original_receipt") or info.get("credential_receipt")
        for key, info in view["samples"].items()
    }
    unfinished = "；".join(pending_desc) if pending_desc else f"轮次 {round_ref} 全部行已确认"
    entry, missing = handover_svc.create_entry({
        "交出人员": from_node,
        "接班人员": to_node,
        "未完成任务": f"轮次 {round_ref}：{unfinished}",
        "接班时刻": now_text(),
        "登记编号": f"HAND-{round_ref}",
        "负责人": to_node,
        "附注": f"原回执凭据 {original_credentials}；进度回执 {view['progress_no']}",
    })
    if missing or entry is None:
        return ActionResult(ok=False, message=f"交接登记缺少字段：{missing}")
    handover_svc.run_action(entry["id"], "完成交接")
    return ActionResult(
        ok=True,
        message=f"交接完成：{from_node} → {to_node}，原回执凭据保留",
        entry={"handover": handover_svc.get_entry(entry["id"]), "round": view,
               "original_credentials": original_credentials},
    )
