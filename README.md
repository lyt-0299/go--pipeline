# go-pipeline

`go-pipeline` 是 Go 运维开发课程的第二个递进项目。Vblog 负责管理端和通用 Web 工程化，本项目负责流水线编排、执行节点、异步任务、Kubernetes 执行、可观测性和 Agent 通信。

## stage20 能做什么

- 使用 Gin 提供健康检查和 RBAC API；
- 使用 GORM + SQLite 保存角色、权限和数据范围；
- 区分动作权限与环境范围；
- 登记流水线执行节点，并按环境范围过滤资产列表；
- 接收 Agent 心跳，区分期望状态与观测状态；
- 为节点创建、范围变更及其失败结果写入不可变审计事件；
- 按 request_id、actor、action 和 result 查询审计证据；
- 把 `node.snapshot` 请求持久化为 queued Job，由后台 Worker 认领执行；
- 查询 queued/running/succeeded/failed 状态和安全结果，不让 HTTP 长连接等待；
- 使用 client-go v0.36.2 通过 kubeconfig 或 Pod ServiceAccount 访问 Kubernetes API；
- 列出指定 Namespace 的 Deployment 摘要，并用 fake clientset 测正常、非法参数和 API 故障；
- 创建带有 1～20 个有序步骤的流水线定义，并校验步骤节点与流水线环境一致；
- 启动流水线 Run，在事务中复制定义版本与步骤快照，避免后续修改污染历史；
- 由后台 Worker 严格按 position 串行执行步骤，并区分 Run 状态和 RunStep 状态；
- 使用独立 Prometheus Registry 暴露 `/metrics`，同一进程的多个测试 App 不会重复注册 panic；
- 记录 HTTP 请求总数、状态类别、耗时分布和 in-flight Gauge，只使用 Gin 路由模板作为标签；
- 记录流水线终态计数和步骤耗时 Histogram，不把 run_id、request_id 等无界值放入标签；
- 用统一 Makefile 入口执行 vet、race、benchmark 和有时间预算的 fuzz 测试；
- 用 fuzz 不变式检查 Scope 规范化始终有序、去重、小写，且 `*` 必须单独出现；
- 用 benchmark + `-benchmem` 建立授权决策基线，而不凭感觉声称“性能很好”；
- 把 pprof 放在默认关闭的独立管理服务器，不使用全局 DefaultServeMux，不在业务端口偷偷暴露；
- 用 `schema_migrations` 记录版本化迁移，每组 schema 变化与已应用记录在同一事务中提交；
- 区分 `/healthz` 进程存活、`/readyz` 数据库就绪和 `/version` 构建身份；
- 提供 `pipeline-doctor` JSON 诊断工具，检查配置、数据目录、SQLite 只读连接和 Kubernetes 配置边界；
- 用多阶段 Dockerfile 生成非 root 运行镜像，Compose 持久化 SQLite 并使用 readiness 健康检查；
- 用 Protobuf 定义稳定 `AgentExecutor/Snapshot` 合同，并提交 Buf 配置与生成的 Go/gRPC 代码；
- 提供独立 `pipeline-agent` 进程，暴露标准 gRPC health 和受 Bearer Token 保护的节点快照 RPC；
- 增加 `agent.snapshot` 流水线步骤，按 CMDB Node.Address 调用远程 Agent，并使用 3 秒 Context 预算；
- 用 bufconn 内存连接测试正确 Token、错误 Token 和 Pipeline Executor 的完整 RPC 路径；
- 可选使用 Redis `SET NX + TTL` 为多 Server 的 Pipeline Worker 加全局租约，释放和续期均校验随机 owner token；
- 在 Pipeline Run 进入终态的同一数据库事务中写入 `pipeline.run.finished.v1` Outbox 事件；
- 配置 Kafka 后启动 Dispatcher，使用发布租约、失败退避和 `RequireAll` 发送，成功后再标记 published；
- 用 miniredis 证明旧租约不能误删新 owner，用 fake producer 证明 Kafka 成功/失败时 Outbox 状态正确；
- 使用 `X-User-ID` 模拟已经完成的认证结果；
- 用 Service 单元测试和完整 HTTP 测试证明 `test` 观察员看不到 `prod` 节点。

> `X-User-ID` 只用于课程开发环境。生产系统必须使用可信的 Token、会话或网关身份，绝不能相信客户端随意提交的用户编号。

## 运行

需要 Go 1.26 或兼容版本：

```bash
go mod tidy
go test ./...
go run ./cmd/server
```

默认监听 `:8090`，数据库写入 `data/pipeline.db`。第一次启动会生成两类课堂账号：

| 用户编号 | 角色 | 动作权限 | 环境范围 |
|---|---|---|---|
| `1` | admin | 全部 stage10 权限 | `*` |
| `2` | viewer | `pipeline:read` | `test` |

验证 viewer 的授权决策：

```bash
curl -sS -H 'X-User-ID: 2' \
  'http://localhost:8090/api/v1/me/decision?permission=pipeline:read&resource=environment'
```

管理员替换 viewer 角色的环境范围：

```bash
curl -sS -X PUT -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"resource":"environment","values":["test","staging"]}' \
  http://localhost:8090/api/v1/roles/2/scopes
```

管理员登记两个环境的节点：

```bash
curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"name":"test-node-01","address":"10.0.0.11:9000","environment":"test","capacity":2}' \
  http://localhost:8090/api/v1/nodes

curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"name":"prod-node-01","address":"10.0.0.21:9000","environment":"prod","capacity":4}' \
  http://localhost:8090/api/v1/nodes
```

用户 `2` 只有 `environment=test` 范围，因此列表不会返回生产节点：

```bash
curl -sS -H 'X-User-ID: 2' http://localhost:8090/api/v1/nodes
```

管理员模拟节点心跳：

```bash
curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"agent_version":"0.1.0","capacity":2}' \
  http://localhost:8090/api/v1/nodes/1/heartbeat
```

`observed_status` 不直接存进数据库：从未心跳是 `never_seen`，两分钟内有心跳是 `online`，超过两分钟自动计算为 `offline`。`desired_state` 则保存管理员希望节点处于 `active`、`draining` 或 `disabled` 的长期意图。

管理员查询节点创建审计：

```bash
curl -sS -H 'X-User-ID: 1' \
  'http://localhost:8090/api/v1/audit/events?action=node.create&result=success'
```

审计事件只保存动作元数据，不保存请求体、响应体、Token 或流水线变量。业务响应完成后若审计写入失败，服务保留原业务结果并输出带 request_id 的错误日志；生产环境还需要为该日志配置告警和补偿链路。

viewer 可以给自己范围内的 test 节点提交异步快照任务：

```bash
curl -sS -X POST -H 'X-User-ID: 2' -H 'Content-Type: application/json' \
  -d '{"kind":"node.snapshot","node_id":1}' \
  http://localhost:8090/api/v1/jobs

curl -sS -H 'X-User-ID: 2' http://localhost:8090/api/v1/jobs/1
curl -sS -H 'X-User-ID: 2' 'http://localhost:8090/api/v1/jobs?status=succeeded'
```

提交接口返回 `202 Accepted`，只承诺任务已经持久化，并不代表执行成功。当前单进程 Worker 采用数据库状态条件认领；生产多实例还需要数据库行锁或租约、陈旧 running 回收、重试预算、幂等执行和任务日志分片。

Kubernetes 集成默认关闭，未配置时接口明确返回 503，普通本地开发不要求连接集群。使用本机 kubeconfig：

```bash
PIPELINE_KUBE_MODE=kubeconfig \
PIPELINE_KUBECONFIG="$HOME/.kube/config" \
go run ./cmd/server

curl -sS -H 'X-User-ID: 1' \
  'http://localhost:8090/api/v1/kube/namespaces/default/deployments?label_selector=app%3Dapi'
```

部署到 Pod 内时设置 `PIPELINE_KUBE_MODE=incluster`，client-go 会读取 ServiceAccount Token 和集群 CA。平台自己的 `kube:read` 只决定用户能否调用接口；ServiceAccount 的 Kubernetes RBAC 决定该进程能否向 apiserver 列出 Deployment，这两层授权不能互相替代。

创建一条两步的测试环境流水线：

```bash
curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"name":"test-node-snapshot","environment":"test","steps":[
    {"name":"before","kind":"node.snapshot","node_id":1},
    {"name":"after","kind":"node.snapshot","node_id":1}
  ]}' \
  http://localhost:8090/api/v1/pipelines

curl -sS -X POST -H 'X-User-ID: 1' \
  http://localhost:8090/api/v1/pipelines/1/runs

curl -sS -H 'X-User-ID: 1' \
  http://localhost:8090/api/v1/pipeline-runs/1
```

Run 接口返回 `202 Accepted`，后台 Worker 将步骤从 `queued -> running -> succeeded/failed`
依次推进。当前为了讲清快照和状态机，只支持安全的 `node.snapshot`，不接受任意 shell。
生产多 Worker 还需要步骤租约、超时回收、重试预算、取消传播和幂等键。

抓取 Prometheus 指标：

```bash
curl -sS http://localhost:8090/metrics | grep '^go_pipeline_'
```

重点观察 `go_pipeline_http_requests_total`、`go_pipeline_http_request_duration_seconds`、
`go_pipeline_pipeline_runs_finished_total` 和 `go_pipeline_pipeline_step_duration_seconds`。指标标签只使用方法、
Gin 路由模板、状态类别、稳定步骤类型和结果，不使用真实 URL、用户 ID、Run ID 或 request_id。
`/metrics` 为 Prometheus 抓取不要求课堂 `X-User-ID`，生产应用独立管理端口或网络策略限制它。

执行第 17 阶段质量门禁：

```bash
make check       # go vet + 全包 race 测试
make bench       # 授权决策 benchmark 和每次分配
make fuzz        # 对 Scope 规范化执行 5 秒 fuzz
```

pprof 默认不启动。只在本机或受控内网临时开启独立端口：

```bash
PIPELINE_PPROF_ADDR=127.0.0.1:8091 go run ./cmd/server
go tool pprof 'http://127.0.0.1:8091/debug/pprof/profile?seconds=30'
go tool pprof 'http://127.0.0.1:8091/debug/pprof/heap'
```

不要在公网业务端口暴露 pprof。CPU profile 会对进程产生额外开销，应设定较短采样窗口并保留同期负载信息；
剖析数据中也可能包含运行时结构和敏感业务线索，需按诊断资料管理。

交付检查与构建：

```bash
make build
make doctor
./bin/pipeline-server

curl -sS http://localhost:8090/healthz
curl -sS http://localhost:8090/readyz
curl -sS http://localhost:8090/version
```

Doctor 对 SQLite 使用只读连接，并且在数据库不存在时明确失败，不通过“诊断”命令偷偷创建空库。
首次安装应先启动服务应用版本化迁移，再运行 Doctor 验证交付环境。

```bash
docker compose up --build
docker compose ps
```

### 运行 gRPC Agent 流水线

stage19 的共享 Token 只是课堂身份边界，开发模式仍使用明文 HTTP/2，因此 Agent 默认只监听 `127.0.0.1`。
生产不能将该模式直接暴露到不可信网络，应使用 TLS/mTLS、每 Agent 唯一身份和证书轮换。

```bash
export PIPELINE_AGENT_SHARED_TOKEN='replace-with-a-long-random-secret'
make build

# 终端 1
PIPELINE_AGENT_ADDR=127.0.0.1:9091 \
PIPELINE_AGENT_ID=agent-local-01 \
./bin/pipeline-agent

# 终端 2：server 必须使用相同 Token
./bin/pipeline-server
```

将 Agent 登记成节点，再创建远程快照流水线：

```bash
curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"name":"agent-local-01","address":"127.0.0.1:9091","environment":"test","capacity":2}' \
  http://localhost:8090/api/v1/nodes

curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"name":"remote-agent-snapshot","environment":"test","steps":[
    {"name":"read-agent-runtime","kind":"agent.snapshot","node_id":1}
  ]}' \
  http://localhost:8090/api/v1/pipelines

curl -sS -X POST -H 'X-User-ID: 1' \
  http://localhost:8090/api/v1/pipelines/1/runs
curl -sS -H 'X-User-ID: 1' http://localhost:8090/api/v1/pipeline-runs/1
```

使用 Compose 时 Agent 的容器网络地址是 `agent:9091`：

```bash
export PIPELINE_AGENT_SHARED_TOKEN='replace-with-a-long-random-secret'
docker compose up --build
```

### Redis 协调与 Kafka Outbox

Redis 和 Kafka 默认都不是本地启动的必需依赖。Redis 为空时 Pipeline Worker 仍使用数据库 CAS；
Kafka 为空时 Run 终态仍会与 Outbox 事件一起持久化，但不启动发布 Worker。

```bash
PIPELINE_REDIS_ADDR=127.0.0.1:6379 \
PIPELINE_REDIS_PASSWORD='' \
PIPELINE_KAFKA_BROKERS=127.0.0.1:9092 \
PIPELINE_KAFKA_TOPIC=pipeline.events \
./bin/pipeline-server
```

Redis 配置后伜为跨实例协调依赖，启动时 Ping 失败会快速终止，不会悄悄降级为每个实例都执行。
当前租约 TTL 为 10 秒，只适合当前最长 3 秒的 Agent Snapshot；真实长任务必须续租并在外部副作用中使用 fencing token。

Outbox 是 at-least-once 发布：Kafka 已接收但数据库标记 published 前进程崩溃，事件会再发一次。
消费者必须使用 Outbox `event_id` 去重，或将自身处理设计为幂等；不能因为 Producer 使用 `RequireAll` 就宣称实现了端到端 exactly-once。

未启动 Kafka 时可用 SQLite 查看待发事件：

```bash
sqlite3 data/pipeline.db \
  'select id,event_type,aggregate_id,status,attempts,last_error from outboxes order by created_at;'
```

## 分支路线

后续分支会在上一阶段可运行结果上继续演进：

```text
stage10 RBAC 与数据范围
  -> stage11 执行节点与资产
  -> stage12 审计事件
  -> stage13 异步任务
  -> stage14 Kubernetes 执行器
  -> stage15 流水线与发布状态机
  -> stage16 指标与告警
  -> stage17 测试、竞态与性能
  -> stage18 Doctor 与交付
  -> stage19 gRPC Agent
  -> stage20 Redis 协调与 Kafka 事件
```

## 架构参考与教学改造原则

本项目不是某个开源仓库的精简复制版，而是参考成熟项目的职责划分后重新实现：

- [Woodpecker CI](https://github.com/woodpecker-ci/woodpecker)：参考 server、agent、workflow、step 和执行后端的边界；
- [Task](https://github.com/go-task/task)：参考本地命令执行、任务依赖、并发控制、取消和退出码语义；
- [Tekton Pipelines](https://github.com/tektoncd/pipeline)：参考 Task 与 Pipeline 解耦、以容器为执行单元的思想；
- [Argo Workflows](https://github.com/argoproj/argo-workflows)：参考 DAG、重试、超时、退出钩子和 Kubernetes 工作流状态。

课堂实现遵守三个限制：每个阶段只引入当前需要的新抽象；每个分支都能独立运行和测试；先用较小实现讲透机制，再逐步替换为数据库、消息队列、Kubernetes 和远程 Agent。参考项目各自拥有独立许可证，本仓库没有复制其源代码。
