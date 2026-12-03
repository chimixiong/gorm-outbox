# 贡献指南

[English](CONTRIBUTING.md) | 简体中文

感谢你有兴趣参与。本文件只覆盖那些放进 README 会显得嘈杂的内容：本地环境、基准测试、工程结构、包依赖图与约定。

## 本地环境

```bash
# 1. 启动 MySQL
cp deploy/.env.example deploy/.env
docker compose -f deploy/docker-compose.yml up -d

# 2. 构建、gofmt、golangci-lint（含 govet）、govulncheck 与单元测试
make check

# 3. 带 race detector 的集成测试
export OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local'
make test-integration

# 4. 基准测试（需要 OUTBOX_TEST_DSN；两个基准测试位于不同包）
make bench
```

`Makefile` 从 `PATH` 查找 `golangci-lint` 与 `govulncheck`，也可以用
`GOLANGCI_LINT=/path/to/golangci-lint` 或 `GOVULNCHECK=/path/to/govulncheck` 覆盖。`make test`
只跑单元测试，`make lint` / `make vuln` 分别运行两项静态检查。`govulncheck` 会同时扫描当前 Go
工具链及其标准库，请使用最新 patch 版本。未设置 `OUTBOX_TEST_DSN` 时，集成测试会自动跳过。
`outbox/contrib/otelprop` 另有一个 fuzz 目标：
`go test -fuzz FuzzParseTraceparent -fuzztime 10s ./outbox/contrib/otelprop`。
Compose 栈、端口与 DSN 时区要求见 [`deploy/README.md`](deploy/README.md)。

下面的参考数字只用于建立量级感，不是 SLA；测量环境是本机 MySQL 8.4，迭代 200 次：

| 基准测试 | 结果 |
| --- | --- |
| `BenchmarkWriterInsert`（单行插入，事务已打开） | 约 0.33 ms/op |
| `BenchmarkStoreClaim`（每轮 200 行，SKIP LOCKED 加租约） | 约 5.1 ms/op |

## 工程结构

```
outbox/                 核心包（只依赖 GORM 与标准库）
  message/              Message / Header / 函数选项
  drain/                Config / Drainer / dispatch
  write/                Config / Writer（事务内写入）
  publish/              Publisher / Permanent
  log/                  Logger / SetLogger
  contrib/otelprop/     traceparent 与 tracestate 传播（otel）
  skills/               给 AI 编程助手的 skill（公开 API 变化时同步）
config/                 Writer / Drainer 默认值的参考 YAML（库不读取）
examples/               Kafka / HTTP / handler / 生命周期
internal/store/         Model / Migrate / Store（唯一 SQL 层，不对外）
internal/testdb/        集成测试 DSN
deploy/                 MySQL 的 docker-compose 与配置
.github/workflows/      CI
.golangci.yml           golangci-lint 配置（make lint 使用）
Makefile                本地 build / fmt / vet / lint / vuln / test 目标
```

## 包依赖图

下图是编译期依赖，不含测试。`A --> B` 表示 A 依赖 B。依赖图无环，`outbox` 根包只放文档。

```mermaid
flowchart TD
  subgraph LEAF["叶子包（无内部依赖）"]
    message["outbox/message<br/>Message / Header"]
    log["outbox/log<br/>Logger / Limiter"]
  end

  publish["outbox/publish<br/>Publisher / Permanent"]
  store["internal/store<br/>Model / Insert / Claim / writeback"]

  write["outbox/write<br/>Writer（写侧）"]
  drain["outbox/drain<br/>Drainer（投递侧）"]

  publish --> message
  store --> message

  write --> message
  write --> store
  write --> log

  drain --> message
  drain --> store
  drain --> publish
  drain --> log
```

可选适配器只依赖契约包和第三方 SDK，核心包不依赖它们：

```mermaid
flowchart LR
  message["outbox/message"]
  log["outbox/log"]
  publish["outbox/publish"]
  drain["outbox/drain"]

  otelprop["contrib/otelprop"] --> message
  otelprop --> otel["otel/trace"]

  workerservice["examples/workerservice"] --> drain
  publishers["examples/{kafka,http,handler}publisher"] --> message
  publishers --> publish
```

| 包 | 职责 | 内部依赖 | 外部依赖 |
| --- | --- | --- | --- |
| `outbox/message` | Message / Header / 函数选项（纯数据） | 无 | 无 |
| `outbox/log` | `Logger` 接口与限流日志 | 无 | 无 |
| `internal/store` | 唯一 SQL 层：`Insert` / `Claim` / 写回；不对外 | message | gorm |
| `outbox/publish` | `Publisher` 契约与 `Permanent` | message | 无 |
| `outbox/write` | 写侧：`Migrate` / `Insert` / `Requeue` | store, message, log | gorm |
| `outbox/drain` | 投递侧：领取、投递、写回 | store, publish, message, log | gorm |
| `outbox/contrib/otelprop` | 把 traceparent 与 tracestate 注入消息头 | message | otel/trace |
| `examples/*publisher` | 下游适配器示例 | message, publish | franz-go、net/http 等 |
| `examples/workerservice` | 把 `Drainer` 接到进程生命周期 | drain | 无 |
| `internal/testdb` | 集成测试 DSN 读取 | 无 | gorm、mysql driver |

分层规则：`message` 是底层数据契约；`internal/store` 与 `publish` 单向依赖它；`write` 与 `drain`
是两个入口，都向下依赖 `store`，彼此不依赖；`contrib/` 与 `examples/` 只能依赖契约包，因此替换实现
只需要换包。

Claim 使用 `(route, dead_at, scheduled_at)` 索引。修改 Claim 查询后，合并前请在生产规模的表上跑
`EXPLAIN`；执行计划应使用 `idx_outbox_claim`，而不是全表扫描。

## 约定

- 代码注释、错误信息与日志用中文；标识符、类型名以及 `panic` 等术语保持英文。用户文档默认英文，
  提供 `_zh-CN` 兄弟文件（`README.md` / `README.zh-CN.md`、`CHANGELOG.md` / `CHANGELOG_zh-CN.md`、
  `CONTRIBUTING.md` / `CONTRIBUTING.zh-CN.md`），并在文件顶部互相链接。
- 导出标识符必须有以标识符名开头的文档注释；结构体字段注释放在字段上一行，并以字段名开头。
- 注释只用普通标点，不使用箭头、长破折号或 emoji。
- `write` 与 `drain` 是包名；类型名是 `Writer` 与 `Drainer`，正文提到组件时用这两个类型名。
- `internal/store` 不属于公开 API：`Writer` 与 `Drainer` 各自按 `Config.Table` 构造一个 `Store`。
  建表与死信重放分别通过 `Writer.Migrate` 与 `Writer.Requeue` 暴露。
- 每个包的测试都必须能在没有数据库时通过（集成测试自动跳过）；核心包不得依赖 `contrib/`，
  CI 通过 `go list -deps` 检查这一点。

## CI

`.github/workflows/ci.yml` 在 Go 1.26 与 1.27 上运行，并覆盖 MySQL 8.0 与 8.4 两种 service container。
测试 job 依次执行：检查核心包没有引入 `go-redis`、`otel`、`prometheus` 或 Kafka 客户端，
运行 `gofmt -l .`、`go build ./...`、`go vet ./...`，再运行 `go test -race -count=1 ./...`。
独立的 lint job 运行 `golangci-lint` 与 `govulncheck`，与本地 `make lint`、`make vuln` 一致。

版本号遵循 SemVer，每次发布都由人工更新 `CHANGELOG.md` 与 `CHANGELOG_zh-CN.md`；完整流程见
[`RELEASING.md`](RELEASING.md)，漏洞上报见 [`SECURITY.md`](SECURITY.md)。
