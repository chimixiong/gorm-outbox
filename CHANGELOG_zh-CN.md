# Changelog

[English](CHANGELOG.md) | 简体中文

版本号遵循 SemVer。0.x 阶段小版本之间可能有 API 调整，升级前请对照本文件。

## v0.4.0

给 `Writer.Insert` 加上事务句柄的运行时检查。一处行为变更，迁移方式见下。

### 变更

- `Writer.Insert` 现在会在运行时拒绝非事务句柄：`nil`、普通 `*gorm.DB`（如 `gorm.Open` 的根句柄）、
  以及 `Begin` 已失败的句柄都会报错，空批次也一样。检查接受实现 `gorm.TxCommitter` 的 `ConnPool`，
  因此 `*sql.Tx` 与开启 `PrepareStmt` 时的 `*gorm.PreparedStmtTX` 都不受影响。迁移方式：传
  `db.Transaction` 回调里的 `tx`；原先传根 `db` 的调用点会在业务事务之外写行（幽灵消息），
  升级后会直接报错。

## v0.3.1

### 修复

- `examples/httppublisher` 参考实现改为最多读取并丢弃 4 KiB 响应体，与 Publisher 文档一致：小响应仍可
  复用连接，超大响应不会拖住连接回收。

## v0.3.0

收紧 `BackoffBase` 校验并修正文档，无公开 API 变更。

### 变更

- `Config.BackoffBase` 不能小于 1ms：`scheduled_at` 是 `datetime(3)` 列，更短的退避会与当前毫秒
  重合，等效于立即重试。迁移方式：把亚毫秒值调大；这类值原本就表现为立即重试。

### 文档

- 澄清 `IdleInterval`（空闲轮询，满批且全部成功立即继续下一轮）、`MaxAttempts`（可重试失败在最后一次
  Claim 仍失败时才进死信；`Permanent` 仍直接进死信）、`created_at`/`updated_at` 的时钟来源，以及
  哪些 `headers` JSON 形态会让 `Claim` 失败。

## v0.2.0

面向 0.x 用户的兼容性调整版本：移除一个公开 API、传播 `tracestate`，并修正文档口径。迁移方式见移除条目。

### 新增

- `otelprop` 在 `traceparent` 之外同时传播 `tracestate`：`WithTrace` 写入两个头，
  `ContextWithHeaders` 两者都恢复。

### 变更

- CI 覆盖 MySQL 8.0 与 8.4，并新增 `golangci-lint` 与 `govulncheck` 检查。

### 修复

- `httppublisher` 不再产生重复的 `Content-Type` 或 `outbox-id`，`kafkapublisher` 不再产生重复的
  `outbox-id`：保留键由适配器拥有，消息头里的同名键会被跳过。
- `handlerpublisher.New` 拷贝一份 handler map，构造后修改调用方 map 不会再产生竞争。
- Drainer 的写回错误补上 `outbox: ` 前缀。

### 文档

- route 按列 collation 匹配：大小写变体可能是同一条 route，尾随空格取决于 `PAD_ATTRIBUTE`。
- `Message.ID` 只在单表自增序列上保证递增。
- 公开入口注明 `ctx` 不能为 nil。

### 移除

- `Drainer.RunOnce` 与 `Drainer.RunOnceRoute`。它们在 `Run`/`Close` 的生命周期之外单跑一轮，只返回
  领取条数而不是投递成功条数，脚本无法区分整批成功与整批失败。迁移方式：用 `Run` 投递（它没有单轮
  边界）、用 `Close` 停止；只需验证 Publisher 时，直接调用它或走 `publish.PublishEach`。库不再提供
  跨本表所有 route 的一次性排空入口。

## v0.1.0

首个版本。事务性 Outbox：把业务写入与消息投递放进同一个数据库事务，再由后台 Drainer 异步投递。
只绑定 MySQL 8.0+ 与 GORM，投递只有轮询，核心包不引入任何中间件客户端。要求 Go 1.26+，
最低版本由修复后的 `golang.org/x/text`、`klauspost/compress` 与 OpenTelemetry 决定。

### 写入侧（outbox/write）

- `NewWriter(*Config)` 构造 `Writer`：并发安全、不持有连接。它按 `Config.Table` 自己绑定 SQL 层，
  调用方只在需要的地方传 `db`；不接受任何选项。
- `Insert(ctx, tx, msgs...)` 在调用方的事务里写 outbox 行，不返回生成的 ID。空批次传 nil 句柄也会被
  拒绝；但库不检查句柄是否真的是事务，调用方必须传 `db.Transaction` 回调里的 `tx`。任一条消息校验
  失败都会在落库前让整次调用返回 error。
- 校验：`Route` 非空且不超过 128 字符，`Payload` 非空且不超过 65535 字节（MySQL `BLOB` 上限），
  `Headers` 序列化后不超过 8 KiB。`scheduled_at` 不由调用方写入，由列默认值生成首投时间。
- `Migrate(ctx, db)` 建表并创建 `idx_outbox_claim` 索引，对已有表补齐缺失的列与索引。它包的是 GORM
  `AutoMigrate`，也会按 Model 校正已有列的类型与长度（例如把 `varchar(64)` 改成 `varchar(128)`），
  大表上要预期 `ALTER TABLE`。可重复执行，但不提供迁移锁（由发布任务或单实例执行），也不修改已有
  索引定义；InnoDB 与手工列变更由调用方负责。
- `Requeue(ctx, db, ids...)` 把空闲死信放回待投递；带租约的死信拒绝重放。
- 写侧不推送：提交后没有额外的通知步骤，新行由 Drainer 轮询发现，`IdleInterval` 同时也是写侧的
  延迟旋钮。
- `NewWriter` 构造时打印 `outbox: 写入器就绪` 并带上 table，便于和 Drainer 启动日志直接对比。

### 投递侧（outbox/drain）

- `NewDrainer(cfg, db, publisher)` 构造 `Drainer`，它按 `Config.Table` 自己绑定 SQL 层，不接受任何
  选项。`Run` 阻塞，`Close` 幂等并停止 `Run`，`RunOnce` / `RunOnceRoute` 用于测试与手工排空。
- `Close` 先于 `Run` 调用时把 Drainer 标记为已关闭，之后的 `Run` 直接返回 `context.Canceled`，
  不启动任何东西，因此 `go Run(ctx); Close(ctx)` 不会留下仍在轮询的循环。
- `Close` 的 ctx 结束时返回 `ctx.Err()`，即使 worker 恰好同时完成；调用方的停机超时总能被观察，
  不再依赖 select 的随机选择。
- 投递只有轮询。每个 worker 跑一轮后，按本轮结果睡 `IdleInterval`（无积压）、`ErrorInterval`
  （领取失败）或 `MinRetryInterval`（满批但有失败）；满批且全部投递成功则立刻进入下一轮。没有订阅者、
  推送通道或 broker 唤醒需要运维。
- 领取：`FOR UPDATE SKIP LOCKED` 加租约，`attempts` 在领取时自增并作为写回的栅栏值；截止时间在数据库
  时钟上计算，不用应用时钟。领取顺序未定义：通常随 `idx_outbox_claim`，但那是优化器的计划而不是承诺。
  `headers` 假定由本库写入，用户改表导致的结构变化由用户负责。
- 写回：成功即删；可重试失败按指数退避加 equal jitter 延后；永久失败或达到 `MaxAttempts` 进死信
  （`dead_at` 保留，`scheduled_at` 由数据库时钟推到 100 年后）。退避与死信仍逐条写回，一条坏行不会
  拖垮整批。
- `MaxAttempts` 是 Claim 总次数上限（含首次投递，30 表示 30 次投递、29 次重试），必须在 `[1, 1000]`。
- `WritebackTimeout` 用脱离 Run 取消的 ctx 约束写回，停机时不会自动让在途批次写回失败。
- `Config.Validate` 要求 `Lease > PublishTimeout + WritebackTimeout`，零值补文档里的默认值，负数报错。
  `Workers` 上限为 100，避免配置写错后创建无上限的 goroutine 与并发 Claim。
- 下游故障不退出：领取失败退避重试，单条写回失败不影响同批其他消息，`Publisher` panic 被转成该条错误。
- `PublishEach` 每次调用前检查 `ctx.Err()`，ctx 结束就停止调用 `fn`，剩余消息返回 ctx 错误并稍后重试。
  已经卡在 `fn` 里的调用无法被打断，Publisher 必须自己响应 ctx。
- `PublishLogInterval`（默认 10s）为投递失败日志限流；每条失败都尝试记录，但所有消息共享一个
  窗口，窗口内最多一条。`StoreLogInterval`（默认 10s）为数据库错误日志限流。

### SQL 层（internal/store）

- 不对外。它是单表唯一的 SQL 入口：`Insert`、`Claim`、`Delete`、`RetryLater`、`DeadLetter`、`Requeue`。
  表名在构造时按白名单校验，之后只做拼接。
- `Writer` 与 `Drainer` 各自按 `Config.Table` 建一个 `Store` 并持有它，调用方不构造也不传 `Store`。
- Claim 使用 `idx_outbox_claim(route, dead_at, scheduled_at)`；已有旧索引的表需要手工重建。
- 非 MySQL 连接在真正执行 MySQL 语句时报错。

### 契约与工具

- `outbox/message`：`Message`、`Header` 与函数选项，纯数据，无依赖。
- `outbox/publish`：`Publisher` 契约（等长逐条归因、panic 兜底、响应 ctx 截止、透传 `Message.ID`）、
  `PublishFunc`、`PublishEach`、`Permanent` 与 `IsPermanent`。
- `outbox/log`：`Logger` 最小接口，全局 `SetLogger` 与 `DefaultLogger`，默认转给 `log/slog`；
  高频日志用 `Limiter` 按窗口限流。

### 可选集成（outbox/contrib）

- `otelprop`：把 traceparent 写入消息头，并在投递侧从消息头恢复父上下文。nil ctx、message 与 headers
  都有处理；解析按 W3C 前向兼容规则，接受非 `00` 版本与追加字段，忽略保留 flag 位。

### 示例与配套

- `examples/kafkapublisher`、`examples/httppublisher`、`examples/handlerpublisher`：下游适配器示例，
  演示逐条归因、ID 透传与永久失败分类。`kafkapublisher.New` 返回 `(*Publisher, error)` 并拒绝 nil
  client；只有 `*kerr.Error` 且 `Retriable=false` 才进死信，`UnknownServerError` 是例外，
  客户端哨兵与传输错误也都保持可重试。
- `examples/workerservice`：把 `Drainer` 接到进程生命周期的最小写法。
- `deploy/`：MySQL 的 docker-compose，供本地集成测试使用。
- `config/`：writer 与 drainer 默认配置的 YAML 参照（库不读这些文件）。

### 语义与边界

- 投递语义是 at-least-once，重复投递是正常输入，消费端必须幂等。
- 不保证任何投递顺序，包括单实例、`Workers` 为 1；需要顺序时用 `Message.ID` 在消费端重组。
- 组件不做去重，也不保证 exactly-once、投递历史或 `scheduled_at` 的精确性。首投不早于写入时刻，
  重试由库的退避驱动，调用方不能指定投递时间。
- 投递只有轮询，延迟下限是一个 `IdleInterval`。
- 成功即删，表规模只与当前积压相关；死信保留到 `Requeue` 或人工归档。
