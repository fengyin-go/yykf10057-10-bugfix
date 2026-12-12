"""S11 验收场景的仓内回归：

1. PROG-5 口径：只校验 1 行的管道任务，进度回执「已处理行」必须是 1，
   与报告「校验行数=1」一致（旧实现把阶段号 5 写进行数）。
2. GL-2501/2502/2503 同轮核验：行级回执合并、迟到进度防回退、
   续办领取对 GL-2502 的准确答复、未确认可续办/可重验、
   GL-2501 原凭据保留、最终报告严格 3 行且逐行可追回执。

测试不依赖 HTTP/httpx：直接驱动领域服务与管道函数，
并把全局 store 单例重定向到临时 SQLite。
"""

from __future__ import annotations

import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from app.seed import SEED_ROWS
from app.store import store
from app.services import service_for
from app.routers.pipeline import run_task


class TempStoreMixin:
    def setUp(self) -> None:  # noqa: N802
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp_dir = Path(self._tmp.name)
        self._orig_store_path = store.path
        store.path = self.tmp_dir / "workbench.sqlite3"
        with closing(store.connect()) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS modules "
                "(name TEXT PRIMARY KEY, records TEXT NOT NULL)"
            )
            db.executemany(
                "INSERT OR IGNORE INTO modules VALUES (?,?)",
                [
                    (name, json.dumps(rows, ensure_ascii=False))
                    for name, rows in SEED_ROWS.items()
                ],
            )

    def tearDown(self) -> None:  # noqa: N802
        store.path = self._orig_store_path
        self._tmp.cleanup()


class ProG5RowCountTests(TempStoreMixin, unittest.TestCase):
    def test_progress_row_count_matches_report_for_one_row_task(self):
        dataset_svc = service_for("dataset")
        rule_svc = service_for("rule")
        ruleset_svc = service_for("ruleset")
        progress_svc = service_for("progress")
        report_svc = service_for("report")

        ds, missing = dataset_svc.create_entry({
            "数据集名称": "GL-2501 采样",
            "来源系统": "LIMS",
            "行数估计": "1",
            "登记编号": "DS-GL-2501",
        })
        self.assertFalse(missing)
        rule, missing = rule_svc.create_entry({
            "规则名称": "GL非空校验",
            "校验类型": "非空",
            "阈值参数": "1",
            "适用字段": "数据集名称",
        })
        self.assertFalse(missing)
        ruleset, missing = ruleset_svc.create_entry({
            "规则集名称": "GL轮次规则集",
            "包含规则": rule["规则名称"],
            "执行顺序": "sequential",
        })
        self.assertFalse(missing)

        # 第一次管道运行产生任务 4；第二次产生任务 5 → 进度登记编号 PROG-5。
        for _ in range(2):
            result = run_task(
                dataset_ref=str(ds["id"]),
                ruleset_id=int(ruleset["id"]),
                node="node-old",
            )
            self.assertTrue(result.ok, result.message)

        stage = progress_svc.get_task_stage("5")
        self.assertTrue(stage["found"])
        self.assertEqual(stage["processed"], "1", "PROG-5 已处理行必须是真实行数 1")
        self.assertEqual(stage["total"], "1")

        reports, _ = report_svc.list_entries(size=200)
        task5_reports = [r for r in reports if str(r.get("任务编号")) == "5"]
        self.assertEqual(len(task5_reports), 1)
        self.assertEqual(task5_reports[0]["校验行数"], "1")
        self.assertEqual(task5_reports[0]["登记编号"], "RPT-5")

        prog = progress_svc._find_canonical(store.rows("progress"), "5")
        self.assertEqual(prog["登记编号"], "PROG-5")
        self.assertEqual(prog["已处理行"], "1")
        # 报告行 → 执行回执可追溯，且与进度台账中的回执一致。
        trace = task5_reports[0].get("行回执") or []
        self.assertEqual(len(trace), 1)
        receipt_id = trace[0]["receipt_id"]
        self.assertTrue(receipt_id.startswith("RCPT-PIPE-"))
        self.assertIn(receipt_id, prog["行状态"][trace[0]["row_ref"]]["receipts"])


class GLRoundHandoverTests(TempStoreMixin, unittest.TestCase):
    ROUND = "GL-ROUND-2501"

    def setUp(self):
        super().setUp()
        self.progress = service_for("progress")
        self.report = service_for("report")
        self.claim = service_for("claim")
        self.handover = service_for("handover")

    def _claim(self, node, sample=None, include_submitted=False):
        view = self.progress.get_round(self.ROUND)
        key, mode, _ = self.progress.select_claimable(
            view, sample=sample, include_submitted=include_submitted
        )
        token = None
        lease_id = None
        if key and mode in ("verify", "continue"):
            import uuid
            token = uuid.uuid4().hex
            self.assertTrue(self.progress.apply_claim(
                self.ROUND, key, node, token, mode=mode
            )["ok"])
            lease = self.claim.acquire_lease(
                self.ROUND, node, extra={"采样编号": key, "领取令牌": token}
            )
            lease_id = lease["lease"]["id"]
        return self.progress.get_round(self.ROUND), key, mode, token, lease_id

    def test_full_narrative(self):
        p = self.progress

        # 1. 三笔采样归入同轮核验。
        opened = p.open_round(
            self.ROUND, ["GL-2501", "GL-2502", "GL-2503"], node="duty"
        )
        self.assertTrue(opened["ok"])
        view = opened["round"]
        self.assertEqual(view["total_rows"], 3)
        self.assertEqual(view["processed_rows"], 0)
        # 重复登记幂等。
        again = p.open_round(self.ROUND, ["GL-2501", "GL-2502", "GL-2503"])
        self.assertTrue(again["idempotent"])

        # 2. 旧节点核验 GL-2501 并留下原回执，GL-2501 正式确认。
        r1 = p.register_receipt(
            self.ROUND, node="node-old", samples=["GL-2501"],
            status="confirmed", receipt_id="RCPT-GL-2501-ORIG",
            note="GL-2501 确认后的原回执",
        )
        self.assertTrue(r1["ok"])
        self.assertEqual(r1["processed_rows"], 1)

        # 3. 新节点提交 GL-2502 报告但未确认。
        p.register_receipt(
            self.ROUND, node="node-new", samples=["GL-2502"],
            status="submitted", receipt_id="RCPT-GL-2502-SUBMIT",
            note="GL-2502 报告已提交，等待确认",
        )
        view = p.get_round(self.ROUND)
        self.assertEqual(view["processed_rows"], 2)
        self.assertEqual(view["samples"]["GL-2502"]["state"], "submitted")

        # 4. 旧节点迟到的计数回执（自称 1 笔）不得冲掉 2 行口径。
        late_count = p.register_receipt(
            self.ROUND, node="node-old", claimed_processed=1,
            stage="rules_executing", note="迟到进度：曾经核过 1 笔",
        )
        self.assertTrue(late_count["ok"])
        view = p.get_round(self.ROUND)
        self.assertEqual(view["processed_rows"], 2)

        # 5. 旧节点迟到的 GL-2501 低状态回执被保护，原凭据不变。
        late_row = p.register_receipt(
            self.ROUND, node="node-old", samples=["GL-2501"],
            status="submitted", receipt_id="RCPT-GL-2501-LATE",
        )
        self.assertEqual(late_row["protected_samples"], ["GL-2501"])
        view = p.get_round(self.ROUND)
        s1 = view["samples"]["GL-2501"]
        self.assertEqual(s1["state"], "confirmed")
        self.assertEqual(s1["credential_receipt"], "RCPT-GL-2501-ORIG")
        self.assertIn("RCPT-GL-2501-LATE", s1["receipts"])
        self.assertTrue(any(e["回执编号"] == "RCPT-GL-2501-LATE" for e in view["receipts"]))

        # 6. 恢复后第三个节点续办领取：只领未核验的 GL-2503。
        view, key, mode, token, lease_id = self._claim("node-third")
        self.assertEqual(key, "GL-2503")
        self.assertEqual(mode, "verify")
        self.assertTrue(token)
        self.assertIsNotNone(lease_id)
        self.assertEqual(view["unverified"], ["GL-2503"])
        self.assertEqual(view["submitted"], ["GL-2502"])
        self.assertEqual(view["confirmed"], ["GL-2501"])
        # 领取答复准确说明 GL-2502 仍要办、GL-2501 不用办且凭据在。
        self.assertTrue(view["samples"]["GL-2502"]["needs_work"])
        self.assertFalse(view["samples"]["GL-2501"]["needs_work"])
        self.assertEqual(
            view["samples"]["GL-2501"]["credential_receipt"], "RCPT-GL-2501-ORIG"
        )

        # 7. 第三节点完成 GL-2503。
        r3 = p.register_receipt(
            self.ROUND, node="node-third", samples=["GL-2503"],
            status="confirmed", receipt_id="RCPT-GL-2503-NODE3", claim_token=token,
        )
        self.assertEqual(r3["processed_rows"], 3)

        # 8. 复查人员接受继续现有 GL-2502 办件：确认并采纳原提交回执。
        conf = p.confirm_rows(
            self.ROUND, samples=["GL-2502"], reviewer="reviewer-zhou",
            decision="continue",
        )
        self.assertEqual(conf["confirmed"], ["GL-2502"])
        view = p.get_round(self.ROUND)
        self.assertEqual(view["samples"]["GL-2502"]["credential_receipt"],
                         "RCPT-GL-2502-SUBMIT")

        # 9. 未正式确认时也允许重验：新回执被采纳，旧回执保留。
        p.open_round("GL-ROUND-REVERIFY", ["GL-2502-RE"], node="node-a")
        p.register_receipt("GL-ROUND-REVERIFY", node="node-new",
                            samples=["GL-2502-RE"], status="submitted",
                            receipt_id="RCPT-RE-OLD")
        rv = p.get_round("GL-ROUND-REVERIFY")
        k, m, _ = p.select_claimable(rv, sample="GL-2502-RE")
        self.assertEqual((k, m), ("GL-2502-RE", "continue"))
        p.register_receipt("GL-ROUND-REVERIFY", node="node-review",
                           samples=["GL-2502-RE"], status="submitted",
                           receipt_id="RCPT-RE-NEW")
        p.confirm_rows("GL-ROUND-REVERIFY", samples=["GL-2502-RE"],
                       reviewer="reviewer-li", decision="reverify")
        rs = p.get_round("GL-ROUND-REVERIFY")["samples"]["GL-2502-RE"]
        self.assertEqual(rs["credential_receipt"], "RCPT-RE-NEW")
        self.assertIn("RCPT-RE-OLD", rs["receipts"])

        # 10. 交接记录落 handover 模块，原凭据随交接保留。
        h, missing = self.handover.create_entry({
            "交出人员": "node-old",
            "接班人员": "node-third+reviewer",
            "未完成任务": f"轮次 {self.ROUND}：全部确认",
            "登记编号": f"HAND-{self.ROUND}",
        })
        self.assertFalse(missing)
        self.handover.run_action(h["id"], "完成交接")
        self.assertEqual(self.handover.get_entry(h["id"])["status"], "已确认")

        # 11. 按报告核对本轮采纳依据：严格 3 行，逐行追到执行回执。
        view = p.get_round(self.ROUND)
        events = {e["回执编号"]: e for e in view["receipts"]}
        adopted = []
        for info in view["samples"].values():
            rid = info["credential_receipt"] or info["latest_receipt"]
            adopted.append({
                "sample": info["sample"], "receipt_id": rid,
                "node": events.get(rid, {}).get("节点", info["node"]),
                "passed": True, "state": info["state"],
            })
        rr = self.report.generate_round_report(self.ROUND, adopted, reviewer="reviewer-zhou")
        report = rr["report"]
        self.assertEqual(report["校验行数"], "3")
        self.assertEqual(report["通过行数"], "3")
        trace = {t["sample"]: t["receipt_id"] for t in report["行回执"]}
        self.assertEqual(trace, {
            "GL-2501": "RCPT-GL-2501-ORIG",
            "GL-2502": "RCPT-GL-2502-SUBMIT",
            "GL-2503": "RCPT-GL-2503-NODE3",
        })
        # 重复生成收敛到同一份报告。
        rr2 = self.report.generate_round_report(self.ROUND, adopted)
        self.assertTrue(rr2["idempotent"])
        self.assertEqual(rr2["report"]["id"], report["id"])

        # 进度回执最终口径与报告一致。
        prog = p._find_canonical(store.rows("progress"), self.ROUND)
        self.assertEqual(prog["已处理行"], "3")
        self.assertEqual(prog["已确认行"], "3")

    def test_generic_progress_endpoint_merges_into_canonical_receipt(self):
        # POST /api/progress 等价入口：同任务编号收敛为一条 canonical 回执，
        # 不会每次追加重复进度行。
        entry, missing = self.progress.create_entry({
            "任务编号": "T-GENERIC", "已处理行": "1", "当前阶段": "completed",
            "负责人": "node-x",
        })
        self.assertFalse(missing)
        self.assertEqual(entry["登记编号"], "PROG-T-GENERIC")
        self.progress.create_entry({
            "任务编号": "T-GENERIC", "已处理行": "1", "当前阶段": "completed",
            "负责人": "node-x",
        })
        rows = [r for r in store.rows("progress") if str(r.get("任务编号")) == "T-GENERIC"]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["已处理行"], "1")
        self.assertEqual(len(rows[0]["回执记录"]), 2)


if __name__ == "__main__":
    unittest.main()
