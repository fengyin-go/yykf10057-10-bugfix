"""执行进度领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：progress(执行进度) 实时反映任务状态。

行数口径（本次修复的核心）：
- 「已处理行」是**实际完成校验的数据行/采样数**，与管道阶段序号无关。
  旧实现把阶段编号 1..5 当作 processed 传入、把阶段总数 5 当作总行数，
  导致只校验 1 行的任务在 PROG-x 回执里显示「已处理行=5」，与报告的
  「校验行数=1」对不上。
- 每一行（采样）的核验都会留下一条不可变的**执行回执**（回执编号、节点、
  状态、时间）。进度回执按采样行身份合并：
  * 已正式确认的行被钉住，旧节点迟到的、申报行数更小的回执只能追加留痕，
    不能回退计数、不能替换该行原来的凭据；
  * 已提交未确认的行允许续办，也允许在正式确认前重新核验（产生新回执，
    旧回执保留可追）；
  * 计数类回执只参与高水位合并，最终「已处理行」以行台账去重结果为准。
"""
from __future__ import annotations

import re
import time
import uuid
from typing import Any

from app.services.base import BaseModuleService
from app.store import store

# 叙事中采样编号的常见形态（GL-2501 等），用于从自由文本附注里识别行身份。
_SAMPLE_TOKEN_RE = re.compile(r"\b([A-Za-z]{1,6}-\d{3,5})\b")
# 这些前缀属于平台既有单据编号，不能误判成采样行。
_DOC_PREFIXES = (
    "PROG", "RPT", "CLAIM", "DATA", "RULE", "TASK", "ANOM", "RETR",
    "QUAR", "REPL", "WIND", "BATC", "RETE", "QUAL", "AUDI", "NOTI",
    "HAND", "FIEL", "THRE", "CNF", "RCPT", "DS",
)


def now_text() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S")


def new_receipt_id(prefix: str = "RCPT") -> str:
    return f"{prefix}-{uuid.uuid4().hex[:12].upper()}"


def parse_int(value: Any, default: int = 0) -> int:
    try:
        if value is None or value == "":
            return default
        return int(str(value).strip())
    except (ValueError, TypeError):
        # 形如 "12 笔" 的文本，取第一段数字。
        match = re.search(r"-?\d+", str(value))
        return int(match.group(0)) if match else default


class ProgressService(BaseModuleService):
    MODULE = "progress"
    ENTITY = "执行进度"
    OPERATION_TERM = "登记进度"
    ACTION_HOLD = None
    LIST_FIELDS = ["任务编号", "已处理行", "当前阶段", "完成率", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["任务编号", "已处理行", "当前阶段"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"登记进度": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    STAGES = [
        "task_submitted", "claim_acquired", "rules_executing",
        "report_generating", "completed", "failed",
        "retrying", "quarantined", "handed_over",
    ]

    # ------------------------------------------------------------------
    # 通用登记入口：POST /api/progress 也作为「任务进度回执」的登记口，
    # 按任务编号收敛到同一条 canonical 进度回执并进行行级合并。
    # ------------------------------------------------------------------
    def create_entry(self, values: dict[str, Any]) -> tuple[dict[str, Any] | None, list[str]]:
        missing = [
            field for field in self.REQUIRED_FIELDS
            if not str(values.get(field) or "").strip()
        ]
        if missing:
            return None, missing
        task_ref = str(values["任务编号"]).strip()
        stage = str(values.get("当前阶段") or "rules_executing").strip()
        claimed = parse_int(values.get("已处理行"), 0)
        node = str(values.get("负责人") or values.get("执行节点") or "登记员").strip()
        note = str(values.get("附注") or "")
        samples = self.extract_samples(values)
        # 注意：进度记录自身的「登记编号」(PROG-任务号) 不是行执行回执编号，
        # 不能用作回执幂等键，否则同一任务的后续进度会被误判为重放。
        receipt_id = values.get("回执编号") or values.get("receipt_id") or values.get("幂等键")
        status = self._status_from_values(values)
        result = self.register_receipt(
            task_ref,
            node=node,
            samples=samples or None,
            claimed_processed=claimed,
            stage=stage,
            receipt_id=str(receipt_id) if receipt_id else None,
            status=status,
            note=note,
            source="resource",
        )
        return result["progress"], []

    @staticmethod
    def _status_from_values(values: dict[str, Any]) -> str:
        raw = str(values.get("行状态") or values.get("确认状态") or values.get("status") or "").strip()
        if raw in ("confirmed", "已确认", "正式确认", "confirmed_receipt"):
            return "confirmed"
        if raw in ("submitted", "待确认", "已提交", "submitted"):
            return "submitted"
        # 进度记录本身经「登记进度」动作即视为该回执已确认；
        # 但行级状态默认按已提交处理，交由确认环节钉住。
        return "submitted"

    # ------------------------------------------------------------------
    # 采样行识别与规范化
    # ------------------------------------------------------------------
    @staticmethod
    def normalize_samples(raw: Any) -> list[dict[str, Any]]:
        """把 list / 逗号分隔字符串 / 单值规范化为 [{sample, state, passed}]。"""
        if raw is None:
            return []
        if isinstance(raw, (str, int)):
            text = str(raw).strip()
            if not text:
                return []
            items = [part.strip() for part in re.split(r"[,，;；\s]+", text) if part.strip()]
        elif isinstance(raw, (list, tuple)):
            items = list(raw)
        elif isinstance(raw, dict):
            items = [raw]
        else:
            items = [raw]
        normalized: list[dict[str, Any]] = []
        seen: set[str] = set()
        for item in items:
            if isinstance(item, dict):
                key = (
                    item.get("sample") or item.get("采样") or item.get("采样编号")
                    or item.get("行编号") or item.get("row_ref") or item.get("id")
                )
                state = str(item.get("state") or item.get("状态") or "submitted").strip()
                passed = item.get("passed", item.get("通过", True))
            else:
                key = item
                state = "submitted"
                passed = True
            key = str(key).strip()
            if not key or key in seen:
                continue
            seen.add(key)
            if state in ("confirmed", "已确认", "正式确认"):
                norm_state = "confirmed"
            else:
                norm_state = "submitted"
            normalized.append({"sample": key, "state": norm_state, "passed": bool(passed)})
        return normalized

    @classmethod
    def extract_samples(cls, values: dict[str, Any]) -> list[dict[str, Any]]:
        """从结构化字段、JSON 附注或自由文本中识别本轮采样行。"""
        candidates: list[Any] = []
        for key in ("samples", "rows", "采样", "采样编号", "采样清单", "行清单", "核验行"):
            if key in values and values[key] not in (None, ""):
                candidates.append(values[key])
        note = str(values.get("附注") or "")
        # 附注可能是 JSON。
        stripped = note.strip()
        if stripped.startswith("{") or stripped.startswith("["):
            import json
            try:
                parsed = json.loads(stripped)
                if isinstance(parsed, dict):
                    for key in ("samples", "rows", "采样", "采样清单"):
                        if key in parsed:
                            candidates.append(parsed[key])
                    if "sample" in parsed:
                        candidates.append([parsed])
                elif isinstance(parsed, list):
                    candidates.append(parsed)
            except (ValueError, TypeError):
                pass
        found: list[dict[str, Any]] = cls.normalize_samples(candidates)
        known = {item["sample"] for item in found}
        # 自由文本兜底：提取 GL-2501 这类采样令牌，排除单据前缀。
        for token in _SAMPLE_TOKEN_RE.findall(note):
            prefix = token.split("-", 1)[0].upper()
            if prefix in _DOC_PREFIXES or token in known:
                continue
            found.append({"sample": token, "state": "submitted", "passed": True})
            known.add(token)
        return found

    # ------------------------------------------------------------------
    # canonical 进度回执行
    # ------------------------------------------------------------------
    @staticmethod
    def _find_canonical(rows: list[dict[str, Any]], task_ref: str) -> dict[str, Any] | None:
        return next(
            (p for p in rows if str(p.get("任务编号")) == str(task_ref)), None
        )

    @staticmethod
    def _new_canonical(rows: list[dict[str, Any]], task_ref: str, node: str = "pipeline") -> dict[str, Any]:
        entry = {
            "id": max((int(r.get("id", 0) or 0) for r in rows), default=0) + 1,
            "任务编号": str(task_ref),
            "已处理行": "0",
            "当前阶段": "task_submitted",
            "完成率": "0.0%",
            "登记编号": f"PROG-{task_ref}",
            "负责人": node or "pipeline",
            "生效版本": "1.0",
            "附注": "",
            "status": "已确认",
            "pending": False,
            "abnormal": False,
            # —— 行级回执台账（扩展字段，GET /api/progress 原样返回）——
            "总行数": "0",
            "已确认行": "0",
            "处理高水位": 0,
            "采样清单": [],
            "行状态": {},
            "回执记录": [],
            "阶段记录": [],
        }
        rows.append(entry)
        return entry

    @staticmethod
    def _recompute_counts(prog: dict[str, Any]) -> int:
        """以行台账去重结果为准重算「已处理行」，高水位只防止计数回退。"""
        states: dict[str, dict[str, Any]] = prog.setdefault("行状态", {})
        executed = {
            key for key, st in states.items()
            if st.get("state") in ("submitted", "confirmed")
        }
        confirmed = {key for key, st in states.items() if st.get("state") == "confirmed"}
        manifest = prog.setdefault("采样清单", [])
        # 清单本身不代表已处理；只统计有执行回执的行（台账去重）。
        ledger_count = len(executed)
        high_water = parse_int(prog.get("处理高水位", 0), 0)
        processed = max(ledger_count, high_water)
        total = len(manifest) or parse_int(prog.get("总行数", 0), 0)
        prog["已处理行"] = str(processed)
        prog["已确认行"] = str(len(confirmed))
        prog["总行数"] = str(total)
        denom = total if total > 0 else processed
        prog["完成率"] = f"{round(processed / denom * 100, 1)}%" if denom > 0 else "0.0%"
        return processed

    # ------------------------------------------------------------------
    # 轮次（同轮核验）登记
    # ------------------------------------------------------------------
    def open_round(
        self,
        round_ref: str,
        samples: list[Any],
        *,
        node: str = "duty",
        ruleset_id: int | None = None,
        note: str = "",
    ) -> dict[str, Any]:
        """登记一个同轮核验轮次及其采样清单（幂等：同编号重复打开返回原轮次）。"""
        norm = self.normalize_samples(samples)
        if not round_ref or not str(round_ref).strip():
            return {"ok": False, "message": "缺少轮次编号 round_ref"}
        if not norm:
            return {"ok": False, "message": "轮次至少包含一个采样行"}
        round_ref = str(round_ref).strip()
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            prog = self._find_canonical(rows, round_ref)
            if prog is not None:
                return {
                    "ok": True, "idempotent": True, "progress": prog,
                    "round": self.round_view(prog),
                    "message": f"轮次 {round_ref} 已存在，沿用原进度回执",
                }
            prog = self._new_canonical(rows, round_ref, node=node)
            prog["当前阶段"] = "claim_acquired"
            prog["采样清单"] = [item["sample"] for item in norm]
            prog["总行数"] = str(len(norm))
            prog["规则集编号"] = str(ruleset_id) if ruleset_id is not None else ""
            prog["附注"] = note or f"同轮核验 {len(norm)} 笔采样：{', '.join(prog['采样清单'])}"
            for item in norm:
                prog["行状态"][item["sample"]] = {
                    "state": "unverified", "receipts": [], "node": "",
                }
            prog["阶段记录"].append({
                "阶段": "round_opened", "已处理行": 0, "总行数": len(norm), "时间": now_text(),
            })
            self._recompute_counts(prog)
            return {
                "ok": True, "idempotent": False, "progress": prog,
                "round": self.round_view(prog),
                "message": f"核验轮次 {round_ref} 已登记，共 {len(norm)} 笔采样",
            }

    # ------------------------------------------------------------------
    # 执行回执合并（核心修复）
    # ------------------------------------------------------------------
    def register_receipt(
        self,
        task_ref: str,
        *,
        node: str,
        samples: list[Any] | None = None,
        claimed_processed: int | None = None,
        stage: str | None = None,
        receipt_id: str | None = None,
        status: str = "submitted",
        passed: bool = True,
        note: str = "",
        source: str = "receipt",
        reviewer: str | None = None,
        claim_token: str | None = None,
        ts: str | None = None,
    ) -> dict[str, Any]:
        """登记一条节点执行回执并按采样行身份合并进 canonical 进度回执。

        幂等：相同 receipt_id/幂等键重复提交返回原事件，不产生第二次效果。
        防回退：已确认行不被迟到/旧回执降级，原确认凭据保留。
        """
        ts = ts or now_text()
        node = node or "unknown-node"
        norm_samples = self.normalize_samples(samples) if samples is not None else []
        norm_status = "confirmed" if status in ("confirmed", "已确认", "正式确认") else "submitted"
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            prog = self._find_canonical(rows, str(task_ref))
            if prog is None:
                prog = self._new_canonical(rows, str(task_ref), node=node)
            events: list[dict[str, Any]] = prog.setdefault("回执记录", [])

            # 幂等重放。
            if receipt_id:
                dup = next(
                    (e for e in events if e.get("回执编号") == receipt_id or e.get("幂等键") == receipt_id),
                    None,
                )
                if dup is not None:
                    return {
                        "ok": True, "idempotent": True, "progress": prog,
                        "receipt": dup, "applied_samples": [], "protected_samples": [],
                        "message": f"回执 {receipt_id} 已登记，重复提交按原回执处理",
                    }

            rid = receipt_id or new_receipt_id()
            manifest: list[str] = prog.setdefault("采样清单", [])
            states: dict[str, dict[str, Any]] = prog.setdefault("行状态", {})

            applied: list[str] = []
            protected: list[str] = []
            for item in norm_samples:
                key = item["sample"]
                if key not in manifest:
                    manifest.append(key)
                st = states.setdefault(key, {"state": "unverified", "receipts": []})
                # 已正式确认的行：凭据钉住，任何迟到/重叠回执都不能改动状态与原凭据；
                # 但迟到回执编号仍挂到该行的回执链上，保证行→回执可完整追溯。
                if st.get("state") == "confirmed":
                    if rid not in st.setdefault("receipts", []):
                        st["receipts"].append(rid)
                    protected.append(key)
                    continue
                st.setdefault("receipts", []).append(rid)
                st.setdefault("first_receipt", rid)
                st["latest_receipt"] = rid
                st["node"] = node
                st["updated_at"] = ts
                if claim_token:
                    st["claim_token"] = claim_token
                if norm_status == "confirmed":
                    st["state"] = "confirmed"
                    st["confirmed_receipt"] = rid
                    st["confirmed_by"] = reviewer or node
                    st["confirmed_at"] = ts
                else:
                    st["state"] = "submitted"
                applied.append(key)

            if claimed_processed is None and norm_samples:
                claimed_processed = len(norm_samples)
            if claimed_processed is not None:
                prog["处理高水位"] = max(parse_int(prog.get("处理高水位", 0), 0), parse_int(claimed_processed, 0))
            if stage:
                prog["当前阶段"] = stage
            prog["负责人"] = node

            if protected and not applied:
                application = "late_protected"
                message = f"迟到回执未改动已确认行：{', '.join(protected)} 的原凭据保留"
            elif protected:
                application = "accepted_with_protected"
                message = f"回执已合并；新核验 {', '.join(applied)}；已确认行 {', '.join(protected)} 保持原凭据"
            else:
                application = "accepted"
                message = f"回执 {rid} 已合并，覆盖行：{', '.join(applied) if applied else '计数回执'}"

            event = {
                "回执编号": rid,
                "幂等键": receipt_id or rid,
                "轮次": str(task_ref),
                "节点": node,
                "时间": ts,
                "阶段": stage or prog.get("当前阶段"),
                "来源": source,
                "申报行数": parse_int(claimed_processed, 0) if claimed_processed is not None else None,
                "采样": [item["sample"] for item in norm_samples],
                "状态": norm_status,
                "通过": bool(passed),
                "说明": note,
                "应用": application,
                "新合并行": applied,
                "受保护行": protected,
            }
            events.append(event)
            processed = self._recompute_counts(prog)
            return {
                "ok": True,
                "idempotent": False,
                "progress": prog,
                "receipt": event,
                "applied_samples": applied,
                "protected_samples": protected,
                "processed_rows": processed,
                "message": message,
            }

    # ------------------------------------------------------------------
    # 管道逐行结果 → 行级执行回执（让标准管道也能逐行追溯）
    # ------------------------------------------------------------------
    def record_rule_results(self, task_ref: str, node: str, rule_results: list[dict[str, Any]]) -> dict[str, Any]:
        """管道逐行结果 → 每行一条独立执行回执，保证报告行可追到回执。"""
        row_index_by_sample: dict[str, int] = {}
        samples: list[dict[str, Any]] = []
        for result in rule_results:
            sample = str(result.get("row_ref") or f"row-{result.get('row_index', '')}")
            row_index_by_sample[sample] = result.get("row_index", "")
            samples.append({
                "sample": sample,
                "state": "confirmed",
                "passed": bool(result.get("passed", True)),
            })
        if not samples:
            return {"ok": True, "receipts": []}
        receipts = []
        for item in samples:
            rid = new_receipt_id("RCPT-PIPE")
            row_index = row_index_by_sample.get(item["sample"], "")
            self.register_receipt(
                task_ref,
                node=node,
                samples=[item],
                claimed_processed=1,
                stage="rules_executing",
                receipt_id=rid,
                status="confirmed",
                passed=item["passed"],
                source="pipeline",
                note=f"管道逐行校验 row_index={row_index}",
            )
            receipts.append({"sample": item["sample"], "receipt_id": rid, "passed": item["passed"]})
        return {"ok": True, "receipts": receipts}

    # ------------------------------------------------------------------
    # 阶段更新（只改阶段与真实行数；不再把阶段号写进行数）
    # ------------------------------------------------------------------
    def update_pipeline_progress(
        self, task_ref: str, stage: str, processed: int, total: int
    ) -> dict[str, Any]:
        """更新管道执行进度。processed/total 一律是**数据行**数量。"""
        processed_i = parse_int(processed, 0)
        total_i = parse_int(total, 0)
        percentage = round(processed_i / total_i * 100, 1) if total_i > 0 else 0
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            prog = self._find_canonical(rows, task_ref)
            if prog is None:
                prog = self._new_canonical(rows, task_ref)
            prog["当前阶段"] = stage
            if total_i > 0:
                prog["总行数"] = str(max(parse_int(prog.get("总行数", 0), 0), total_i))
            prog["处理高水位"] = max(parse_int(prog.get("处理高水位", 0), 0), processed_i)
            self._recompute_counts(prog)
            if total_i > 0:
                prog["完成率"] = f"{percentage}%"
            prog.setdefault("阶段记录", []).append({
                "阶段": stage, "已处理行": processed_i, "总行数": total_i, "时间": now_text(),
            })
            return {"ok": True, "progress": prog}

    def update_stage(self, task_ref: str, stage: str, note: str = "") -> dict[str, Any]:
        """只推进阶段，不触碰行口径计数（重试/隔离等非行数事件使用）。"""
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            prog = self._find_canonical(rows, task_ref)
            if prog is None:
                prog = self._new_canonical(rows, task_ref)
            prog["当前阶段"] = stage
            prog.setdefault("阶段记录", []).append({
                "阶段": stage, "已处理行": parse_int(prog.get("已处理行", 0)),
                "总行数": parse_int(prog.get("总行数", 0)), "时间": now_text(), "说明": note,
            })
            return {"ok": True, "progress": prog}

    def get_task_stage(self, task_ref: str) -> dict[str, Any]:
        entry = self._find_canonical(store.rows(self.MODULE), str(task_ref))
        if entry is None:
            return {"task_ref": task_ref, "stage": "unknown", "found": False}
        return {
            "task_ref": task_ref,
            "stage": entry.get("当前阶段"),
            "processed": entry.get("已处理行"),
            "confirmed": entry.get("已确认行"),
            "total": entry.get("总行数"),
            "rate": entry.get("完成率"),
            "receipt_count": len(entry.get("回执记录", [])),
            "found": True,
        }

    # ------------------------------------------------------------------
    # 轮次视图 / 续办领取
    # ------------------------------------------------------------------
    def round_view(self, prog: dict[str, Any]) -> dict[str, Any]:
        """把 canonical 进度回执整理成续办节点可直接使用的轮次状态。"""
        manifest: list[str] = prog.get("采样清单", []) or []
        states: dict[str, dict[str, Any]] = prog.get("行状态", {}) or {}
        samples: dict[str, Any] = {}
        for key in manifest:
            st = states.get(key, {"state": "unverified", "receipts": []})
            state = st.get("state", "unverified")
            credential = st.get("confirmed_receipt") or st.get("first_receipt") or (
                st.get("receipts", [])[-1] if st.get("receipts") else None
            )
            needs_work = state != "confirmed"
            samples[key] = {
                "sample": key,
                "state": state,  # unverified / submitted / confirmed
                "needs_work": needs_work,
                "still_required": needs_work,
                "can_continue": state == "submitted",
                "can_reverify": state == "submitted",
                "already_confirmed": state == "confirmed",
                "credential_receipt": st.get("confirmed_receipt"),
                "original_receipt": st.get("first_receipt"),
                "latest_receipt": st.get("latest_receipt") or (st.get("receipts") or [None])[-1],
                "receipts": list(st.get("receipts", [])),
                "node": st.get("node", ""),
                "claim": st.get("claim") or None,
                "updated_at": st.get("updated_at", ""),
            }
        return {
            "round_ref": prog.get("任务编号"),
            "progress_no": prog.get("登记编号"),
            "stage": prog.get("当前阶段"),
            "processed_rows": parse_int(prog.get("已处理行", 0)),
            "confirmed_rows": parse_int(prog.get("已确认行", 0)),
            "total_rows": parse_int(prog.get("总行数", len(manifest))),
            "rate": prog.get("完成率"),
            "samples": samples,
            "receipts": list(prog.get("回执记录", [])),
            "unverified": [k for k in manifest if samples[k]["state"] == "unverified"],
            "submitted": [k for k in manifest if samples[k]["state"] == "submitted"],
            "confirmed": [k for k in manifest if samples[k]["state"] == "confirmed"],
        }

    def get_round(self, round_ref: str) -> dict[str, Any] | None:
        prog = self._find_canonical(store.rows(self.MODULE), str(round_ref))
        return self.round_view(prog) if prog is not None else None

    def list_rounds(self) -> list[dict[str, Any]]:
        result = []
        for prog in store.rows(self.MODULE):
            if prog.get("采样清单"):
                result.append(self.round_view(prog))
        return result

    @staticmethod
    def _active_claim(st: dict[str, Any], now: float) -> dict[str, Any] | None:
        claim = st.get("claim")
        if not claim:
            return None
        expires = float(claim.get("expires_at", 0) or 0)
        if expires > now:
            return claim
        return None

    def select_claimable(
        self,
        view: dict[str, Any],
        *,
        sample: str | None = None,
        include_submitted: bool = False,
        now: float | None = None,
    ) -> tuple[str | None, str, dict[str, Any] | None]:
        """选择本次领取的采样行。

        返回 (sample_key, mode, existing_claim)。
        默认只领「未核验且无有效领取」的行；显式指定已提交行时返回
        continue（续办现有办件）；已确认行返回 (key, "already_confirmed", None)。
        """
        import time as _time
        now = now if now is not None else _time.time()
        samples = view["samples"]
        if sample:
            key = str(sample)
            if key not in samples:
                return None, "unknown", None
            info = samples[key]
            st = next(
                (s for s in store.rows(self.MODULE)
                 if str(s.get("任务编号")) == str(view["round_ref"])),
                None,
            )
            state_row = (st or {}).get("行状态", {}).get(key, {}) if st else {}
            claim = self._active_claim(state_row, now)
            if info["state"] == "confirmed":
                return key, "already_confirmed", claim
            if info["state"] == "submitted":
                return key, "continue", claim
            return key, "verify", claim
        # 自动领取：优先未核验、未被他人有效领取的行（按清单顺序）。
        for key in view.get("unverified", []):
            info = samples[key]
            # claim 信息已在 view 中带出。
            if self._active_claim({"claim": info.get("claim")}, now):
                continue
            return key, "verify", None
        if include_submitted:
            for key in view.get("submitted", []):
                if self._active_claim({"claim": samples[key].get("claim")}, now):
                    continue
                return key, "continue", None
        return None, "none", None

    def apply_claim(
        self,
        round_ref: str,
        sample_key: str,
        node: str,
        token: str,
        *,
        mode: str = "verify",
        ttl_seconds: int = 300,
    ) -> dict[str, Any]:
        """在进度台账上登记采样行领取令牌（与 claim 模块租约对应）。"""
        import time as _time
        now = _time.time()
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            prog = self._find_canonical(rows, str(round_ref))
            if prog is None:
                return {"ok": False, "message": f"轮次 {round_ref} 不存在"}
            st = prog.setdefault("行状态", {}).setdefault(sample_key, {
                "state": "unverified", "receipts": []})
            st["claim"] = {
                "token": token,
                "node": node,
                "claimed_at": now_text(),
                "claimed_ts": now,
                "expires_at": now + ttl_seconds,
                "ttl_seconds": ttl_seconds,
                "mode": mode,
            }
            st["claimed_by"] = node
            return {"ok": True, "progress": prog, "claim": st["claim"]}

    def confirm_rows(
        self,
        round_ref: str,
        *,
        samples: list[str] | None = None,
        reviewer: str = "复查人员",
        decision: str = "continue",
        receipt_id: str | None = None,
        ts: str | None = None,
    ) -> dict[str, Any]:
        """复查确认：把已提交（或已确认）的采样行正式钉为已确认。

        decision="continue" 沿用现有办件的原始执行回执作为凭据；
        decision="reverify" 采用该行最新一条重验回执作为凭据。
        """
        ts = ts or now_text()
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            prog = self._find_canonical(rows, str(round_ref))
            if prog is None:
                return {"ok": False, "message": f"轮次 {round_ref} 不存在"}
            manifest = prog.get("采样清单", [])
            targets = list(samples) if samples else [
                k for k, st in prog.get("行状态", {}).items()
                if st.get("state") == "submitted"
            ]
            confirmed: list[str] = []
            notes: list[str] = []
            for key in targets:
                if key not in manifest:
                    notes.append(f"{key} 不在轮次清单中，跳过")
                    continue
                st = prog.setdefault("行状态", {}).setdefault(key, {
                    "state": "unverified", "receipts": []})
                if st.get("state") == "confirmed":
                    confirmed.append(key)
                    continue
                receipts = st.get("receipts", [])
                if not receipts:
                    notes.append(f"{key} 尚无执行回执，不能确认")
                    continue
                if receipt_id and receipt_id in receipts:
                    adopted = receipt_id
                elif decision == "reverify":
                    adopted = st.get("latest_receipt") or receipts[-1]
                else:
                    adopted = st.get("first_receipt") or receipts[0]
                st["state"] = "confirmed"
                st["confirmed_receipt"] = adopted
                st["confirmed_by"] = reviewer
                st["confirmed_at"] = ts
                st["review_decision"] = decision
                cid = new_receipt_id("CNF")
                prog.setdefault("回执记录", []).append({
                    "回执编号": cid,
                    "幂等键": cid,
                    "轮次": str(round_ref),
                    "节点": reviewer,
                    "时间": ts,
                    "阶段": "confirmed",
                    "来源": "review",
                    "申报行数": 1,
                    "采样": [key],
                    "状态": "confirmed",
                    "通过": True,
                    "说明": f"复查{('重验后确认' if decision == 'reverify' else '续办现有办件后确认')}，采纳执行回执 {adopted}",
                    "应用": "review_confirmed",
                    "新合并行": [key],
                    "受保护行": [],
                    "采纳回执": adopted,
                })
                confirmed.append(key)
            prog["当前阶段"] = "report_generating"
            self._recompute_counts(prog)
            return {
                "ok": True,
                "progress": prog,
                "confirmed": confirmed,
                "notes": notes,
                "view": self.round_view(prog),
                "message": f"复查确认 {len(confirmed)} 行：{', '.join(confirmed)}",
            }
