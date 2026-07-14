# go-pipeline stage20：Redis Lease 与 Kafka Outbox Producer

go-pipeline 是课程项目的执行控制面：保存执行节点与心跳、Job、Pipeline Definition/Run/RunStep，使用 client-go 操作 Deployment，并向 Vblog 提供发布执行 API 和 Prometheus 指标。

stage20 完整继承 stage19 的 Kubernetes Runner、发布状态机和独立 gRPC Agent Client；本阶段增加可选 Redis Lease、既有 `event_outbox` 的发布状态机和 Kafka Producer。Kafka Consumer 位于独立 `go-pipeline-event-consumer` 仓库，两边只共享 JSON Envelope，不共享 GORM Model。

## 前置条件与配置

- Go 1.26；
- SQLite（由 Go 驱动访问，构建需要 CGO/C 编译器）；
- 可选 Kubernetes kubeconfig；
- 可选 Docker/Compose。

环境变量：

| 变量 | 默认值 | 说明 |
| --- | --- | --- |
| `PIPELINE_ADDR` | `:8090` | 业务监听地址 |
| `PIPELINE_DB_DSN` | `data/pipeline.db` | 交付模式使用文件数据库 |
| `PIPELINE_LOG_LEVEL` | `info` | `debug/info/warn/error` |
| `PIPELINE_KUBE_MODE` | `disabled` | `disabled/kubeconfig/incluster` |
| `PIPELINE_KUBECONFIG` | 空 | kubeconfig 模式必填 |
| `PIPELINE_KUBE_ENVIRONMENT` | `test` | Kubernetes 环境 Scope |
| `PIPELINE_PPROF_ADDR` | 空 | 独立 diagnostics 地址 |
| `PIPELINE_PPROF_TOKEN` | 空 | 与地址成对，至少 16 字节 |
| `PIPELINE_AGENT_SHARED_TOKEN` | 空 | 配置后启用 `agent.snapshot`；至少 16 字节且无空白 |
| `PIPELINE_REDIS_ADDR` | 空 | 配置后启用跨实例 Pipeline Gate |
| `PIPELINE_REDIS_USERNAME/PASSWORD/DB` | 空/空/0 | Redis ACL 与逻辑库；Password 保留原字节 |
| `PIPELINE_REDIS_LEASE_TTL` | `30s` | Lease TTL；按约三分之一周期续租 |
| `PIPELINE_KAFKA_BROKERS` | 空 | 逗号分隔 Broker；为空时 Outbox 只持久化 |
| `PIPELINE_KAFKA_TOPIC` | `pipeline.events` | Producer 固定 Topic |

配置集中由 `internal/config` 加载和校验。Secret 不写入文件或日志；只设置 pprof 地址/Token 其中一项、端口重叠、非法环境名或非法 Agent Token 都会在打开数据库前失败。Agent Token 为空时，本地与 Kubernetes 执行能力仍可用，但 `agent.snapshot` 明确失败，不会退化成本地执行。

## 启动顺序

服务启动不会创建数据库，也不会修改 schema。第一次运行或升级时先执行：

```bash
go run ./cmd/migrate
```

迁移器按固定顺序写入 `schema_migrations`：

1. `001_rbac`：RBAC 表和幂等种子；
2. `002_nodes_outbox_jobs`：执行节点、`event_outbox` 和 Job；
3. `003_pipelines`：Definition、Step、Run 与 RunStep。
4. `004_event_delivery`：兼容扩展既有 Outbox 并回填发布状态。

重复执行会跳过已有版本。发布后的版本名和顺序不可改写；新结构应追加新版本。

启动前运行只读 Doctor：

```bash
go run ./cmd/doctor | jq .
```

再启动服务：

```bash
go run ./cmd/server
```

成功特征：

```bash
curl -fsS http://127.0.0.1:8090/healthz
curl -fsS http://127.0.0.1:8090/readyz
curl -fsS http://127.0.0.1:8090/version | jq .
curl -fsS http://127.0.0.1:8090/metrics | grep '^go_pipeline_'
```

`healthz` 不访问依赖；`readyz` 在短预算内 Ping SQLite 并核对所有迁移版本。失败响应不公开 SQL、路径或底层错误。

## Doctor 合同

Doctor 依次检查：配置、数据库父目录、SQLite 只读查询、迁移版本和 Kubernetes 本地配置。stdout 是一个带 `schema_version=v1` 的 JSON 文档；required 检查全部通过时退出 0，否则退出 1。

关键边界：

- Doctor 不创建目录、不创建 SQLite 文件、不执行迁移；
- `:memory:`/`mode=memory` 无法由独立进程检查，因此明确失败；
- SQLite 强制用 `mode=ro` 和 query-only 打开；
- kubeconfig 使用 client-go 在本地解析，但不连接 API Server；
- `KUBE_MODE=disabled` 对应非必需 `skipped`，不会假装已检查集群；
- 报告只返回稳定错误码和安全文案，不回显主机路径或凭据。

## Docker Compose

构建参数建议来自确定的发布提交：

```bash
export VERSION=v0.20.0
export COMMIT=$(git rev-parse HEAD)
export BUILD_TIME=$(date -u +%Y-%m-%dT%H:%M:%SZ)
docker compose build
docker compose up
```

同一镜像包含三个二进制：

- `/usr/local/bin/go-pipeline`：服务；
- `/usr/local/bin/go-pipeline-migrate`：one-shot 写路径；
- `/usr/local/bin/go-pipeline-doctor`：只读诊断。

Compose 先让 migrate 使用共享 volume 完成，退出 0 后才启动服务。运行镜像使用非 root 用户；SQLite 驱动依赖 CGO，因此 builder 安装 C 工具链，runtime 保留 Alpine musl、CA 和时区数据。

Agent 使用独立仓库和镜像，不复制进控制面镜像。要在 Compose 网络中联调，应分别构建两个仓库，并将节点 Address 配置为 Agent 容器的 `host:port`。

## 构建与验证

```bash
make build VERSION=v0.20.0
./bin/go-pipeline-migrate
./bin/go-pipeline-doctor | jq .
./bin/go-pipeline &
curl -fsS http://127.0.0.1:8090/version | jq .
```

完整质量门禁：

```bash
go test ./...
go test -race ./...
go vet ./...
make fuzz
make bench
make delivery VERSION=v0.20.0
```

`make fuzz` 使用独立参考模型验证 RBAC Scope 规范化；`make bench` 测真实授权决策路径。微基准不能冒充 HTTP 或发布端到端延迟。

## 执行面合同

课堂开发身份仍用 `X-User-ID` 模拟可信上游认证结果；生产不能信任客户端自报身份。

| 方法 | 路径 | 权限/用途 |
| --- | --- | --- |
| `GET` | `/api/v1/nodes` | `node:read` + environment Scope |
| `POST` | `/api/v1/jobs` | `job:submit`，持久化 queued Job |
| `GET` | `/api/v1/kube/.../deployments` | `k8s:deployment:list` |
| `PATCH` | `/api/v1/kube/.../deployments/:name/image` | `k8s:deployment:patch` |
| `POST` | `/api/v1/pipelines/:id/runs` | `pipeline:run` |
| `POST` | `/api/v1/release-runs` | Vblog 使用稳定 external key 幂等创建发布 Run |
| `GET` | `/api/v1/pipeline-runs/:id` | 查询 Run 与 RunStep 状态 |

节点创建和 `pipeline.node.created` Outbox 仍在同一事务提交；Run 进入终态时还会产生 `pipeline.run.finished.v1`。Publisher 将两类事件包装为含 `event_id/event_type/schema_version/aggregate/occurred_at/payload` 的 Envelope，因此历史 NodeCreated backlog 也能被独立 Consumer 正确处理。

## Redis Gate 与 Kafka Outbox

Redis 配置后，Pipeline Worker 的 `Claim -> Execute -> Finish` 被同一个 Lease Gate 包住。Acquire 使用单条 `SET NX TTL`，Renew/Release 使用比较 owner 的 Lua；续租失败会取消执行 Context，旧 owner 不能删除新 owner。该实现仍不是 fencing，严格外部副作用需让 Agent/数据库真实拒绝旧代次。

```bash
export PIPELINE_REDIS_ADDR=127.0.0.1:6379
export PIPELINE_REDIS_LEASE_TTL=30s
export PIPELINE_KAFKA_BROKERS=127.0.0.1:9092
export PIPELINE_KAFKA_TOPIC=pipeline.events
go run ./cmd/server
```

Kafka Producer 使用同步 `RequireAll`、显式 Hash Balancer 和固定 Topic。Broker timeout 不能证明消息未写入；Outbox 保持同一 event ID 重试，独立 Consumer 用 Inbox 去重。Kafka 未配置或临时不可用不改变已经提交的 Run，只让 pending 数、attempts、next_attempt_at 和 last_error 累积。

Kubernetes 默认关闭。启用本机 kubeconfig：

```bash
export PIPELINE_KUBE_MODE=kubeconfig
export PIPELINE_KUBECONFIG="$HOME/.kube/config"
export PIPELINE_KUBE_ENVIRONMENT=test
go run ./cmd/doctor
go run ./cmd/server
```

Doctor 通过只证明本地配置可解析。真正的 API 网络、证书、ServiceAccount RBAC、resourceVersion 冲突和 rollout 结果由已有 Runner 在请求/执行 Context 中处理。

## 独立 gRPC Agent

协议由 `go-pipeline-agent` 仓库的 `api/pipeline/agent/v1/agent.proto` 拥有，本仓库只固定依赖其公开生成包并保留手写 Client。两个仓库不共享 GORM Model、数据库或 `internal` 包。

```bash
# 先在独立 Agent 仓启动进程
export PIPELINE_AGENT_SHARED_TOKEN='replace-with-a-long-random-secret'
PIPELINE_AGENT_ADDR=127.0.0.1:19091 \
PIPELINE_AGENT_ID=agent-local-01 \
./bin/go-pipeline-agent

# 控制面使用相同 Token
export PIPELINE_AGENT_SHARED_TOKEN='replace-with-a-long-random-secret'
./bin/go-pipeline
```

登记 Address 为 `127.0.0.1:19091` 的节点，然后创建 `kind=agent.snapshot` 的 Definition。控制面按地址复用并发安全的 `grpc.ClientConn`，单次调用受 Worker Context 与三秒本地上限共同约束。

共享 Token 与 `insecure.NewCredentials` 只适用于回环或明确隔离的课堂网络。生产必须使用 TLS/mTLS、每 Agent 独立身份、证书轮换和节点级授权。

## 生命周期与故障定位

public 与 diagnostics Server 任一异常退出都会触发统一关闭；两者在同一个总预算内并发 Shutdown。HTTP 停止后，App 依次停止 Pipeline/Job Worker、停止 Outbox Publisher 并关闭 Kafka Writer、关闭 Agent ClientConn、Redis Client，最后关闭 `database/sql` 连接池。未发布 Outbox 保留到下次启动，不为“清空”无限阻塞退出。

| 现象 | 先检查 | 处理边界 |
| --- | --- | --- |
| server 提示 migration missing | `go run ./cmd/migrate`、`schema_migrations` | 不手工插入版本记录 |
| Doctor 数据库失败 | 文件挂载、用户权限、DSN | Doctor 不应创建空库 |
| healthz=200、readyz=503 | SQLite 与迁移日志 | 不靠重启掩盖 schema 不匹配 |
| Kubernetes Doctor 通过但请求失败 | API 网络、证书、RBAC、Scope | 本地解析不等于集群可用 |
| 发布 Run 超时 | request ID、external key、Run 查询 | 用同一键重试，不制造第二个 Run |
| Agent RPC 超时 | target、task_id、gRPC code、父 Context | 超时不证明 Agent 未执行 |
| Agent 认证失败 | 两端 Token 来源与 metadata 数量 | 不记录 Token，不无限重试 |
| Pipeline 全部不执行 | Lease busy 与 Redis error、续租日志 | 不把依赖故障当正常竞争 |
| Outbox 长期 pending | attempts、next_attempt_at、last_error、Kafka ACL/ISR | 不手工改成 published |
| pprof 401 | Bearer Token 和管理地址 | 不移到业务 Router 绕过鉴权 |

最终交付记录应保存完整 Git commit、版本、UTC 构建时间和镜像 digest，并在干净 volume 上演练 `migrate -> doctor -> server -> SIGTERM`。
