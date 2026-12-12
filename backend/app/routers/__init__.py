"""业务路由汇总：所有模块共用一套资源路由，由领域服务完成分派。

注册顺序很重要：具体的管道/轮次路由必须排在通用资源路由之前，
否则 GET /api/pipeline/task-status 这类两段路径会被
GET /api/{module}/{entry_id}（entry_id 为 int）抢先匹配成 422。
"""
from __future__ import annotations

from app.routers import pipeline, rounds, resource

ROUTERS = [rounds, pipeline, resource]
