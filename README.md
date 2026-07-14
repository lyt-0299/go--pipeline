# go-pipeline

`go-pipeline` 是 Go 运维开发课程的第二个递进项目。Vblog 负责管理端和通用 Web 工程化，本项目负责流水线编排、执行节点、异步任务、Kubernetes 执行、可观测性和 Agent 通信。

## stage17 增量

- `FuzzNormalizeValuesKeepsAuthorizationInvariants` 用独立参考模型验证 Scope 规范化、输入所有权与幂等；
- `BenchmarkDecisionWithEnvironmentScope` 测量真实 RBAC Service 决策路径和分配；
- 可选 pprof 使用独立 `http.Server`、私有 `ServeMux` 与 Bearer Token，不进入业务 Router；
- public/diagnostics 任一 Server 失败都会触发两个 Server 的统一并发 Shutdown；
- `Makefile` 提供 fmt、test、race、vet、Fuzz 与 Benchmark 入口。

stage17 完整保留下列 stage16 执行能力，不新增旁路 Kubernetes Service 或另一套 Worker。

## 继承的 stage16 能力

- 使用 Gin 提供健康检查和 RBAC API；
- 使用 GORM + SQLite 保存角色、权限和数据范围；
- 区分动作权限与环境范围；
- 登记流水线执行节点，通过 `cmdb_asset_id` 关联 Vblog 的 CMDB Host，并按环境范围过滤节点列表；
- 接收 Agent 心跳，区分期望状态与观测状态；
- 在同一数据库事务中创建执行节点并写入 `pipeline.node.created` Outbox；
- 只产生执行控制面领域事件，中心审计查询由 Vblog 负责；
- 把 `node.snapshot` 请求持久化为 queued Job，由后台 Worker 认领执行；
- 查询 queued/running/succeeded/failed 状态和安全结果，不让 HTTP 长连接等待；
- 两端 Job 提交体限制为 16 KiB；执行失败只公开稳定 `error_code` 与安全文案，完整 cause 留在 Worker 日志；
- 通过 kubeconfig 或 Pod ServiceAccount 构造可复用的 client-go Clientset；
- 用窄 Adapter 隔离 client-go，以 Runner 实现 Deployment 分页查询和单容器镜像更新；
- 镜像更新保留 `resourceVersion`，遇到 409 时重新 Get 并重算，避免覆盖并发修改；
- 创建带有 1～20 个有序步骤的流水线定义，并校验步骤节点与流水线环境一致；
- 启动流水线 Run，在事务中复制定义版本与步骤快照，避免后续修改污染历史；
- 由后台 Worker 严格按 position 串行执行步骤，并区分 Run 状态和 RunStep 状态；
- 使用独立 Prometheus Registry 暴露 `/metrics`，同一进程的多个测试 App 不会重复注册 panic；
- 记录 HTTP 请求总数、状态类别、耗时分布和 in-flight Gauge，只使用 Gin 路由模板作为标签；
- 记录流水线终态计数和步骤耗时 Histogram，不把 run_id、request_id 等无界值放入标签；
- 通过 `POST /api/v1/release-runs` 以唯一 `external_key` 幂等创建发布 Run；
- 执行 `kube.deployment.image` 步骤，并等待目标 generation 的 rollout 完成；
- 使用 `X-User-ID` 模拟已经完成的认证结果；
- 用 Service 单元测试和完整 HTTP 测试证明 `test` 观察员看不到 `prod` 节点。

> `X-User-ID` 只用于课程开发环境。生产系统必须使用可信的 Token、会话或网关身份，绝不能相信客户端随意提交的用户编号。

## 运行

需要 Go 1.26 或兼容版本：

```bash
go mod tidy
go test ./...
go test -race ./...
go vet ./...
make fuzz
make bench
go run ./cmd/server
```

默认监听 `:8090`，数据库写入 `data/pipeline.db`。第一次启动会生成两类课堂账号：

pprof 默认关闭。临时启用时只监听管理网或 loopback，并成对设置：

```bash
export PIPELINE_PPROF_ADDR='127.0.0.1:8091'
export PIPELINE_PPROF_TOKEN='replace-with-a-random-secret'
```

只设置一项、Token 少于 16 字节、地址格式错误或与 `PIPELINE_ADDR` 重叠都会在打开数据库前失败。

| 用户编号 | 角色 | 动作权限 | 环境范围 |
|---|---|---|---|
| `1` | admin | 当前阶段全部权限 | `*` |
| `2` | viewer | `pipeline:read`、`node:read`、`job:read`、`job:submit`、`k8s:deployment:list` | `test` |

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
  -d '{"cmdb_asset_id":101,"name":"test-node-01","address":"10.0.0.11:9000","environment":"test","capacity":2}' \
  http://localhost:8090/api/v1/nodes

curl -sS -X POST -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"cmdb_asset_id":202,"name":"prod-node-01","address":"10.0.0.21:9000","environment":"prod","capacity":4}' \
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

每次节点创建都会在同一事务中向 `event_outbox` 写入一条 `pipeline.node.created`。任意一步失败时两张表一起回滚，避免“节点已创建但事件丢失”。本阶段不发布 Kafka，也不提供第二套审计查询；stage20 再由 Producer 发布未处理 Outbox，并由独立 Consumer 实现 Inbox、Retry 和 DLQ。

`cmdb_asset_id` 是跨仓库的逻辑引用：go-pipeline 只保存 Vblog CMDB Host 的稳定 ID，不导入 Vblog 包，也不共享它的 GORM Model。当前阶段校验它必须为正整数；真实存在性和环境一致性应由后续类型化 Vblog 客户端确认，不能建立跨数据库外键。

viewer 可以给自己范围内的 test 节点提交异步快照任务：

```bash
curl -sS -X POST -H 'X-User-ID: 2' -H 'X-Request-ID: demo-job-1' \
  -H 'Content-Type: application/json' \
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
PIPELINE_KUBE_ENVIRONMENT=test \
go run ./cmd/server

curl -sS -H 'X-User-ID: 1' \
  'http://localhost:8090/api/v1/kube/namespaces/default/deployments?label_selector=app%3Dapi&limit=100'

curl -sS -X PATCH -H 'X-User-ID: 1' -H 'Content-Type: application/json' \
  -d '{"container":"api","image":"example/api:v2"}' \
  http://localhost:8090/api/v1/kube/namespaces/default/deployments/api/image
```

部署到 Pod 内时设置 `PIPELINE_KUBE_MODE=incluster`，client-go 会读取 ServiceAccount Token 和集群 CA。平台的 `k8s:deployment:list` / `k8s:deployment:patch` 与 `environment` Scope 决定用户能否调用；Runner 实际使用 typed client 的 List、Get、Update，因此 ServiceAccount 需要 Deployment 的 `list`、`get`、`update` verb。这两层授权不能互相替代。

列表响应返回不透明 `continue` 令牌和列表 `resource_version`。客户端加载下一页时必须原样回传令牌，不能把它解释成页码。镜像更新成功只代表 API Server 接受新 Spec，不代表 rollout 已完成；stage15 再持久化 RunStep 并观察工作负载状态。

课堂 SQLite 只预置用户 `1`、`2`。Vblog 的真实用户若没有对应编号，会被本服务拒绝；这是 stage13 的双策略源教学限制，不是用户同步方案。生产应由 Vblog 签发带 audience、expiry、permission、environment scope 与 request_id 的短时执行声明，pipeline 验证服务签名，不能信任裸 `X-User-ID` 或复制两套角色表。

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
依次推进。通用 Definition 入口只接受安全的 `node.snapshot`，Vblog 发布中心使用专门的
`release-runs` 合同创建 `kube.deployment.image` 步骤；两条入口都不接受任意 shell。
发布 Run 的 `external_key` 已提供业务幂等，生产多 Worker 仍需要步骤租约、超时回收、
重试预算、用户取消传播和 fencing token。

抓取 Prometheus 指标：

```bash
curl -sS http://localhost:8090/metrics | grep '^go_pipeline_'
```

重点观察 `go_pipeline_http_requests_total`、`go_pipeline_http_request_duration_seconds`、
`go_pipeline_pipeline_runs_finished_total` 和 `go_pipeline_pipeline_step_duration_seconds`。指标标签只使用方法、
Gin 路由模板、状态类别、稳定步骤类型和结果，不使用真实 URL、用户 ID、Run ID 或 request_id。
`/metrics` 为 Prometheus 抓取不要求课堂 `X-User-ID`，生产应用独立管理端口或网络策略限制它。

## 分支路线

后续分支会在上一阶段可运行结果上继续演进：

```text
stage10 RBAC 与数据范围
  -> stage11 执行节点与资产
  -> stage12 领域事件与事务 Outbox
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
