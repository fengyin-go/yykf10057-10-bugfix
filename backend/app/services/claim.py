"""执行租约领域服务：字段、状态和动作来自业务配置，数据处理骨架由基类复用；
管道路由：claim(分配执行租约) → 领取任务 → 到期释放。"""
from __future__ import annotations

import time
from typing import Any

from app.services.base import BaseModuleService
from app.store import store


class ClaimService(BaseModuleService):
    MODULE = "claim"
    ENTITY = "执行租约"
    OPERATION_TERM = "确认租约"
    ACTION_HOLD = None
    LIST_FIELDS = ["任务编号", "执行节点", "领取时刻", "到期时刻", "登记编号", "负责人", "生效版本", "附注"]
    REQUIRED_FIELDS = ["任务编号", "执行节点", "领取时刻"]
    STATUS_ORDER = ["草稿", "待确认", "已确认", "已撤回"]
    ACTION_RULES = {"确认租约": "已确认", "提交确认": "待确认", "撤回记录": "已撤回"}
    NEGATIVE_ACTIONS = ["撤回记录"]

    def acquire_lease(
        self,
        task_ref: str,
        node: str,
        ttl_seconds: int = 300,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """为任务分配执行租约。extra 可携带轮次/采样/领取令牌等扩展凭据。"""
        now = time.time()
        with store.edit(self.MODULE):
            rows = store.rows(self.MODULE)
            entry = {
                "id": max((int(r.get("id", 0)) for r in rows), default=0) + 1,
                "任务编号": task_ref,
                "执行节点": node,
                "领取时刻": str(int(now)),
                "到期时刻": str(int(now + ttl_seconds)),
                "登记编号": f"CLAIM-{task_ref}",
                "负责人": node,
                "生效版本": "1.0",
                "附注": "管道自动分配",
                "status": "已确认",
                "pending": False,
                "abnormal": False,
            }
            if extra:
                for key, value in extra.items():
                    if value is not None:
                        entry[key] = value
            rows.append(entry)
            return {"ok": True, "lease": entry}

    def release_lease(self, claim_id: int) -> dict[str, Any]:
        """释放执行租约。"""
        with store.edit(self.MODULE):
            entry = store.find(self.MODULE, claim_id)
            if entry is None:
                return {"ok": False, "message": f"租约 {claim_id} 不存在"}
            entry["status"] = "已撤回"
            entry["pending"] = False
            return {"ok": True, "message": "租约已释放"}
