# 数据校验规则引擎

接收各数据源提交的校验任务，按规则集分配可过期的校验租约，核对校验报告与异常记录。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 进度回执的行数口径

`GET /api/progress` 中每条任务进度回执（如 `PROG-5`）的「已处理行」是**实际完成校验的数据行/采样数**，与管道阶段序号无关；它必须与报告的「校验行数」一致（只校验 1 行的任务显示 `1`，而不是阶段编号 `5`）。管道在逐行执行后为每一行登记独立执行回执（`RCPT-PIPE-...`），报告的 `行回执` 字段给出 `行 → 回执编号` 映射。

进度回执按采样行身份合并，保证交接与多代节点重叠时的正确性：

- 已正式确认的行被钉住：旧节点迟到的、申报行数更小的回执只追加留痕（`回执记录` 中标记 `late_protected`），不能回退计数，也不能替换该行原来的确认凭据；
- 已提交未确认的行允许凭原办件续办确认，也允许在正式确认前重新核验（新回执被采纳，旧回执保留可追）；
- 计数类回执只参与高水位合并，「已处理行」最终以行台账去重结果为准，单调不减。

## 同轮核验与续办入口

三笔采样归入同一轮核验时，使用 `/api/pipeline/rounds` 系列端点（同时挂 `/api/rounds` 别名；参数 JSON body 或 query 均可）：

```sh
# 1. 登记轮次与采样清单（幂等）
curl -X POST http://127.0.0.1:8000/api/pipeline/rounds -H 'Content-Type: application/json' \
  -d '{"round_ref":"GL-ROUND-2501","samples":["GL-2501","GL-2502","GL-2503"],"node":"duty"}'

# 2. 节点逐行提交执行回执（status=confirmed/submitted；receipt_id 可幂等重放）
curl -X POST http://127.0.0.1:8000/api/pipeline/rounds/GL-ROUND-2501/receipts \
  -H 'Content-Type: application/json' \
  -d '{"node":"node-old","sample":"GL-2501","status":"confirmed","receipt_id":"RCPT-GL-2501-ORIG"}'

# 3. 续办入口领取：默认只领未核验行；答复逐行说明是否还要办、原凭据是什么
curl -X POST http://127.0.0.1:8000/api/pipeline/rounds/GL-ROUND-2501/claim \
  -H 'Content-Type: application/json' -d '{"node":"node-third"}'
# 显式领取已提交未确认的 GL-2502 即 mode=continue（也可带 sample 指定）

# 4. 复查确认：decision=continue 沿用原办件回执；decision=reverify 采纳最新重验回执
curl -X POST http://127.0.0.1:8000/api/pipeline/rounds/GL-ROUND-2501/confirm \
  -H 'Content-Type: application/json' \
  -d '{"samples":["GL-2502"],"reviewer":"reviewer","decision":"continue"}'

# 5. 交接落 handover 模块（保留各行原回执凭据）
curl -X POST http://127.0.0.1:8000/api/pipeline/rounds/GL-ROUND-2501/handover \
  -H 'Content-Type: application/json' -d '{"from_node":"node-old","to_node":"node-third"}'

# 6. 按台账生成本轮采纳报告：三笔采样严格计 3 行，每行带执行回执
curl -X POST http://127.0.0.1:8000/api/pipeline/rounds/GL-ROUND-2501/report \
  -H 'Content-Type: application/json' -d '{"reviewer":"reviewer"}'
curl http://127.0.0.1:8000/api/pipeline/rounds/GL-ROUND-2501
```

场景回归见 `backend/tests/test_round_ledger.py`（`make test` 一并运行），覆盖 PROG-5 行数口径与 GL-2501/2502/2503 的迟到合并、续办领取、重验和报告追溯。
