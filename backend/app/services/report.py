"""校验报告领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：report(生成校验报告) → 汇总规则执行结果。"""
from __future__ import annotations

from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class ReportService(BaseModuleService):
    MODULE = "report"
    ENTITY = "校验报告"
    OPERATION_TERM = "签收报告"
    ACTION_HOLD = None
    LIST_FIELDS = ["任务编号", "校验行数", "通过行数", "异常行数", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["任务编号", "校验行数", "通过行数"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"签收报告": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def generate_pipeline_report(
        self,
        task_ref: str,
        rule_results: list[dict[str, Any]],
        row_receipts: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """根据管道规则执行结果生成校验报告。"""
        total = len(rule_results)
        passed = sum(1 for r in rule_results if r.get("passed"))
        failed = total - passed
        receipt_by_sample = {str(rc.get("sample")): rc.get("receipt_id") for rc in (row_receipts or [])}
        trace = []
        for r in rule_results:
            row_ref = str(r.get("row_ref") or f"row-{r.get('row_index', '')}")
            trace.append({
                "row_ref": row_ref,
                "row_id": r.get("row_id"),
                "receipt_id": receipt_by_sample.get(row_ref),
                "passed": bool(r.get("passed")),
            })
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            report = {
                "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                "任务编号": task_ref,
                "校验行数": str(total),
                "通过行数": str(passed),
                "异常行数": str(failed),
                "登记编号": f"RPT-{task_ref}",
                "负责人": "pipeline",
                "生效版本": "1.0",
                "附注": f"管道生成: 通过{passed}/{total}",
                "status": "已确认",
                "pending": False,
                "abnormal": failed > 0,
                "行回执": trace,
            }
            rows.append(report)
            return {"ok": True, "report": report, "passed": passed, "failed": failed}

    def generate_round_report(
        self,
        round_ref: str,
        adopted_rows: list[dict[str, Any]],
        *,
        reviewer: str = "",
        note: str = "",
    ) -> dict[str, Any]:
        """按核验轮次台账生成/更新本轮采纳报告。

        adopted_rows: [{sample, receipt_id, node, passed, state}]，
        报告校验行数严格等于采纳的采样行数，且每行带执行回执编号。
        同一轮次的报告按登记编号 RPT-{round_ref} 幂等收敛，避免多份口径冲突。
        """
        total = len(adopted_rows)
        passed = sum(1 for r in adopted_rows if r.get("passed", True))
        failed = total - passed
        trace = [
            {
                "sample": row.get("sample"),
                "row_ref": row.get("sample"),
                "receipt_id": row.get("receipt_id"),
                "node": row.get("node", ""),
                "state": row.get("state", "confirmed"),
                "passed": bool(row.get("passed", True)),
            }
            for row in adopted_rows
        ]
        trace_text = "; ".join(
            f"{item['sample']}→{item['receipt_id'] or '无回执'}" for item in trace
        )
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            existing = next(
                (r for r in rows
                 if r.get("登记编号") == f"RPT-{round_ref}" or r.get("轮次编号") == str(round_ref)),
                None,
            )
            if existing is not None:
                existing.update({
                    "校验行数": str(total),
                    "通过行数": str(passed),
                    "异常行数": str(failed),
                    "负责人": reviewer or existing.get("负责人", "pipeline"),
                    "附注": note or f"轮次采纳{total}行: {trace_text}",
                    "status": "已确认",
                    "pending": False,
                    "abnormal": failed > 0,
                    "行回执": trace,
                    "轮次编号": round_ref,
                })
                return {"ok": True, "report": existing, "passed": passed, "failed": failed, "idempotent": True}
            report = {
                "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                "任务编号": round_ref,
                "校验行数": str(total),
                "通过行数": str(passed),
                "异常行数": str(failed),
                "登记编号": f"RPT-{round_ref}",
                "负责人": reviewer or "round-review",
                "生效版本": "1.0",
                "附注": note or f"轮次采纳{total}行: {trace_text}",
                "status": "已确认",
                "pending": False,
                "abnormal": failed > 0,
                "轮次编号": round_ref,
                "行回执": trace,
            }
            rows.append(report)
            return {"ok": True, "report": report, "passed": passed, "failed": failed, "idempotent": False}
