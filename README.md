# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"source_domain":"A域","reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl 'http://127.0.0.1:8000/api/dispatch/jobs?source_domain=A域'
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同来源域、编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 来源域撤销凭证

投递按 `(来源域, 业务编号)` 归属隔离：相同业务编号在不同来源域下是各自独立的投递，互不干扰。原发送方可在投递尚未被有效领取（或租约已失效、且未完成）时撤回自己的投递。

```sh
# 来源域撤销自己的投递，成功返回 201 与唯一撤销凭证；重复撤回返回 200 与同一凭证
curl -X POST http://127.0.0.1:8000/api/dispatch/revocations -H 'Content-Type: application/json' \
  -d '{"source_domain":"A域","reference":"RADIO-017","reason":"排期变更"}'
# 凭证反查原投递未走的去向（凭证 + 归属来源域）
curl 'http://127.0.0.1:8000/api/dispatch/revocations/{凭证}?source_domain=A域'
# 或按来源域与业务编号反查
curl 'http://127.0.0.1:8000/api/dispatch/revocations?source_domain=A域&reference=RADIO-017'
```

- **资格互斥**：撤销与节点领取在同一个写事务中串行裁决。撤销先生效则领取收到 409，答复指明由来源域凭凭证继续办理；节点先取得有效租约则撤销收到 409，答复指明由该节点提交完成回执，或待租约失效后重新申请。
- **唯一凭证**：同一投递并发或重复撤回只保留一份撤销凭证（`delivery_id` 唯一约束 + 幂等返回）。
- **跨域隔离**：其他来源域即使使用相同业务编号，也查不到、改不了这笔撤销，所有越权访问一律按 404 处理，不泄露存在性。
- **派发拦截**：成功撤销后该投递不再被领取或受理回执；凭证视图的 `disposition` 记录原投递最终状态与是否曾派发给消费节点。

