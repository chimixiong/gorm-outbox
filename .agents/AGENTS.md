# AGENTS.md

给在本仓库工作的 AI 代理的最小上下文。硬性约束见同目录 `RULES.md`，两者冲突时以 `RULES.md` 为准。

## 项目是什么

`github.com/chimixiong/gorm-outbox` 是一个 Go 的事务性 Outbox 库：业务写入与消息入队放在同一个
MySQL 事务里，后台 `Drainer` 异步投递，解决双写问题。

- Go 1.22；GORM 1.25+（go.mod 当前 `v1.31.2`）；MySQL 8.0+，**只支持 MySQL**
- 核心包只依赖 GORM 与标准库；Kafka / Redis / Prometheus / OpenTelemetry 都是可选 `contrib`
- 语义：at-least-once、无序、库内不去重、成功即删、唤醒只是加速器、死信人工 `Requeue`

## 目录与职责

```
outbox/                  对外库
  message/               Message / Header / 函数选项（纯数据）
  write/                 Writer：事务内 Insert、Migrate/Ensure、Notify、Requeue
  drain/                 Drainer：Claim、Publisher 调用、写回、退避/死信、Hooks
  publish/               Publisher 契约、Permanent/IsPermanent、PublishEach
  notify/                Notifier / Subscriber / 进程内实现
  hook/                  Hooks 回调定义
  log/                   Logger 抽象、SetLogger、限流器
  contrib/redisnotify/   Redis pub/sub 唤醒
  contrib/otelprop/      traceparent 传播
  contrib/promhook/      Prometheus Hooks
  skills/                给 AI 编程用的 skill（公开 API 变更时同步）
internal/store/          唯一 SQL 层：Model、Migrate/Ensure、Insert/Claim/Delete/RetryLater/DeadLetter/Requeue/Stats
internal/testdb/         集成测试 DSN 与连接复用
examples/                Kafka / HTTP / handler Publisher、进程生命周期
deploy/                  本地 MySQL + Redis Cluster compose（不参与库构建）
config/                  Writer / Drainer 默认值参考 YAML（库不读取）
main.go                  本地可运行 demo（.gitignore 忽略）
```

依赖方向是单向的：`write`/`drain` → `internal/store`、`message`、`publish`、`notify`、`hook`、`log`；
`publish`/`hook`/`store` → `message`；`message`、`log`、`notify` 是叶子。不要制造反向依赖。

## 构建与测试

```bash
gofmt -l .                 # 应为空
go vet ./...
go test ./...              # 单测；不设置 DSN 时集成测试自动 Skip
```

集成测试（MySQL 必须带 `parseTime=True`，`loc` 与会话时区一致）：

```bash
cp deploy/.env.example deploy/.env
docker compose -f deploy/docker-compose.yml up -d

export OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local'
export OUTBOX_TEST_REDIS_ADDR=127.0.0.1:7001
export OUTBOX_TEST_REDIS_PASSWORD=outbox_redis
go test -race ./...
```

- `internal/testdb.DSNSkip` / `Open` 负责按环境变量跳过；Redis 测试同样按 `OUTBOX_TEST_REDIS_ADDR` 跳过。
- CI 跑 `go vet ./...` 和 `go test -race ./...`，并检查核心包依赖图里不含 `go-redis`、`otel`、`prometheus`。
  CI 里核心包列表目前仍写着旧的 `./outbox/store`；改动包布局或该列表时一并修正。
- 基准：`go test ./outbox/... -run '^$' -bench . -benchmem`。

## 架构不变量

改任何代码前先确认不会破坏这些：

1. **SQL 只在 `internal/store`**。`write`/`drain` 不写裸 SQL，不导出 `Store`；`Writer` 与 `Drainer`
   各自按 `Config.Table` 构造并持有自己的 `Store`。
2. **MySQL only**。没有方言抽象；`Migrate`、`Ensure`、`NewDrainer`、`Insert`、`Requeue` 入口先
   `ensureMySQL`。换数据库是改代码，不是加实现。
3. **配置默认值只在 `Config.Validate` 生效**；构造时再调一次。不要在构造函数或 SQL 层偷偷补默认值。
4. **`Model` 与 `ModelColumn` 字段必须一一对应**，`init` 会 panic；加列时两处一起改。
5. **表名在每个公开入口校验**：`^[a-z][a-z0-9_]{0,63}$` 且以 `_outbox` 结尾；之后只做拼接。
6. **数据库时钟**：首投 `scheduled_at` 用列默认值 `CURRENT_TIMESTAMP(3)`；退避用 `NOW(3)` +
   `DATE_ADD`。不要用应用时钟写首投时间。
7. **attempts 栅栏**：Claim 时自增，`RetryLater` / `DeadLetter` 的 UPDATE 必须带 `attempts` 相等条件；
   成功删除不加栅栏（幂等）。
8. **写侧必须拒绝非事务句柄**（`ensureTx`）；`Notify` 只在提交后、非阻塞、失败不影响正确性。
9. **投递侧不信任 Publisher**：结果切片短了按失败补齐、超长忽略、panic 转成该批错误；下游故障
   永远不让 `Run` 返回。写回失败不回滚投递，靠租约过期恢复。
10. **语义承诺不可悄悄扩大**：at-least-once、无序、不去重、成功即删、唤醒可丢、`ScheduledAt`
    只保证不早于、没有投递历史。

## 修改约定

- **公开 API / 行为变更**：同步 `README.md` + `README.zh-CN.md` + `CHANGELOG.md` + `CHANGELOG_zh-CN.md`
  + `outbox/skills/` 中受影响的 skill。0.x 允许破坏性变更，但必须在 CHANGELOG 写明迁移方式。
- **配置字段变更**：同步 `config/writer.yaml` / `config/drainer.yaml`、README 默认值表（双语）、
  `Validate` 与测试。
- **表结构变更**：只在 `internal/store/model.go` 与迁移逻辑里改；`Ensure` 要能发现缺列；
  `Model`/`ModelColumn` 同步；补集成测试。不要手写第二份 DDL。
- **新增核心依赖**：先证明标准库/GORM 做不到；核心包不能引入 `contrib` 的客户端；同步 CI 依赖检查。
- **注释用中文**，错误信息统一 `outbox: ` 前缀；README/CHANGELOG 保持中英两版内容对应。
- **测试**：单测不连数据库；集成测试用 `testdb` 环境变量门控；表驱动、断言可复现行为。
  不要为了通过而删测试或放宽断言。
- 新增 Publisher 适配器优先放 `examples/`；可复用、与核心语义相关的观测/唤醒实现放 `contrib/`。

## 代码风格

- `gofmt` + `go vet` 必须干净；标准库优先，避免新依赖。
- 错误用 `%w` 包装，带上下文（表名、id、attempts）；库代码不 `log.Fatal`、不吞错误。
- 导出符号必须有注释，说明契约与副作用；并发安全的类型在注释里写清。
- 高频日志必须走 `log.Limiter` 或调用方限流；不要在热路径构造大对象。

## 常见任务入口

| 任务 | 先读 |
| --- | --- |
| 接入方式、接线示例、对外承诺 | `README.md`，`outbox/doc.go` |
| 写侧行为 | `outbox/write/write.go`、`outbox/write/config.go`、`internal/store/store.go` |
| 投递/退避/死信 | `outbox/drain/dispatch.go`、`outbox/drain/config.go` |
| 表结构与 SQL | `internal/store/model.go`、`internal/store/migrate.go` |
| 行为契约与测试方式 | `CONTRIBUTING.md`、对应包的 `_test.go` |
| 给用户 AI 的使用说明 | `outbox/skills/gorm-outbox/SKILL.md`、`outbox/skills/gorm-outbox-ops/SKILL.md` |
