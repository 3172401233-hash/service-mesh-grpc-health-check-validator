# service-mesh-grpc-health-check-validator

验证 gRPC health check、抖动和路由状态。

## 背景

gRPC Health Checking Protocol 的 `Watch` 流在不同版本间状态不一致时，代理会把
`SERVING` 缓存为永久健康：服务进入 `NOT_SERVING` 或连接断裂后，请求仍被路由到
已不健康的后端。本仓库用纯 Python 3.8.2 实现了一个健康状态机，重放事件日志并
计算每次请求真正可用的后端，输出错误路由、过期状态和恢复顺序。

**本项目不建立真实 gRPC 连接。** 所有输入都是离散事件字典（Watch 响应、流断开、
重连、代理重启、路由请求），状态机离线重放，便于复现和验证线上事故场景。

## 状态机规则

- 每个后端的健康状态由当前 Watch 流（`stream_id` 代际）上的响应驱动。
- 响应携带单调递增的 `seq`；`seq <= last_seq` 的乱序/重复响应被丢弃并记录为
  `out_of_order`。
- 重连后旧流的响应被丢弃并记录为 `stale_stream`；已断开流上的响应记录为
  `dead_stream`。
- 连接断裂（`stream_disconnect`）会使权威状态回退为 `UNKNOWN`（不可路由），但
  代理缓存不会失效——这正是被建模的缺陷，用于检测错误路由。
- 代理重启（`proxy_restart`）清空缓存。
- 只有 `SERVING` 状态可路由。

## 事件格式

```python
{"type": "stream_reconnect",  "stream_id": 1, "service": "svc", "backend": "b1"}
{"type": "watch_response",    "stream_id": 1, "service": "svc", "backend": "b1",
 "status": "SERVING", "seq": 1}
{"type": "stream_disconnect", "stream_id": 1}
{"type": "proxy_restart"}
{"type": "route_request", "request_id": "r1", "service": "svc"}
```

## 输出

`HealthStateMachine.report`（`RoutingReport`）包含：

- `outcomes`：每次 `route_request` 的可用后端、代理实际选择、错误路由明细。
- `misrouted_requests`：代理把请求发给不可路由后端的记录（缓存状态 vs 实际状态）。
- `stale_events`：被丢弃的乱序/旧流/断流响应及原因。
- `stale_cache_entries`：代理缓存与权威状态不一致的条目。
- `recovery_order`：各后端恢复为 `SERVING` 的先后顺序。

## 运行测试

```bash
python -m unittest
```

测试覆盖 `SERVING`/`NOT_SERVING` 转换、乱序与重复序列号、旧 Watch 流、连接断裂
导致的缓存错误路由、流重连恢复顺序，以及代理重启后的缓存清空与恢复。

## 文件

- `health_state_machine.py` — 状态机、代理缓存模型与报告结构。
- `test_health_state_machine.py` — `unittest` 测试套件。
