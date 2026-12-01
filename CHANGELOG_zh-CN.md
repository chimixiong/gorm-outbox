# Changelog

[English](CHANGELOG.md) | 简体中文

版本号遵循 SemVer。0.x 阶段小版本之间可能有 API 调整，升级前请对照本文件。

## v0.1.0

首个版本。事务性 Outbox：把业务写入与消息投递放进同一个数据库事务，再由后台
Drainer 异步投递。只绑定 MySQL 8.0+ 与 GORM，核心包不引入任何中间件客户端。

### 写入侧（outbox/write）

- `NewWriter(*Config)` 构造 `Writer`，并发安全、不持有连接。它按 `Config.Table`
  自己绑定 SQL 层，调用方只在需要的地方传 `db`。
- `Insert(ctx, tx, msgs...)` 在调用方的事务里写 outbox 行，不返回生成的 ID。库不检查句柄是否为事务，
  调用方必须传 `db.Transaction` 回调里的 `tx`。
- 校验：`Route` 非空且不超过 128 字符，`Payload` 非空且不超过 65535 字节（MySQL `BLOB` 上限），`Headers`
  序列化后不超过 8 KiB。`scheduled_at` 不写入，由数据库默认值生成首投时间。
- `Notify(ctx)` 在事务提交后宣告新消息，可选 `WithNotifier` 注入；失败只记限流日志，
  不影响写入与正确性。
- `Migrate(db)` 建表并创建 `idx_outbox_claim` 索引；对已有表补齐缺失的列与索引。可重复执行；
  不提供迁移锁，需由发布任务或单实例执行。它不修改已有索引定义；InnoDB 与手工列变更由调用方负责。
- `Requeue(ctx, db, ids...)` 把空闲死信放回待投递；带租约的死信拒绝重放。

### 投递侧（outbox/drain）

- `NewDrainer(cfg, db, publisher)` 构造 `Drainer`，它按 `Config.Table` 自己绑定 SQL 层。
  `Run` 阻塞、`Close` 幂等并停止 `Run`（应在 `Run` 启动后调用，启动前是空操作），`RunOnce` / `RunOnceRoute` 用于测试与手工排空。
- 领取：`FOR UPDATE SKIP LOCKED` 加租约，`attempts` 在领取时自增并作为写回的栅栏值；
  截止时间在数据库时钟上计算，不用应用时钟。`headers` 假定由本库写入，用户改表导致的结构变化由用户负责。
- 写回：成功即删；可重试失败按指数退避加 equal jitter 延后；永久失败或达到
  `MaxAttempts` 进死信（`dead_at` 保留，`scheduled_at` 由数据库时钟推到 100 年后）。退避/死信仍逐条写回。
- `WritebackTimeout` 用脱离 Run 取消的 ctx 约束写回，停机时不会自动让在途批次写回失败。
- 下游故障不退出：领取失败退避重试，单条写回失败不影响同批其他消息，`Publisher`
  panic 被转成该条错误。
- 唤醒：`WithSubscriber` 注入订阅源，信号扇出到每个 worker 的容量 1 通道，突发自动合并；
  不注入时是纯轮询。

### SQL 层（internal/store）

- 不对外。它是单表唯一的 SQL 入口：`Insert`、`Claim`、`Delete`、`RetryLater`、`DeadLetter`、
  `Requeue`。表名在构造时按白名单校验，之后只做拼接。
- `Writer` 与 `Drainer` 各自按 `Config.Table` 建一个 `Store` 并持有它，调用方不构造也不传 `Store`。
- Claim 使用 `idx_outbox_claim(route, dead_at, scheduled_at)`；已有旧索引的表需要手工重建。
- 非 MySQL 连接在真正执行 MySQL 语句时报错。

### 契约与工具

- `outbox/message`：`Message`、`Header` 与函数选项，纯数据，无依赖。
- `outbox/publish`：`Publisher` 契约（等长逐条归因、panic 兜底、响应 ctx 截止、
  透传 `Message.ID`）、`PublishFunc`、`PublishEach`、`Permanent` 与 `IsPermanent`。
- `outbox/notify`：`Notifier`、`Subscriber`、`NotifySubscriber` 与进程内实现；
  唤醒只是加速器，通知丢失、重复、乱序都不影响正确性。
- `outbox/log`：`Logger` 最小接口，全局 `SetLogger` 与 `DefaultLogger`，默认转给
  `log/slog`；高频日志用 `Limiter` 按窗口限流。

### 可选集成（outbox/contrib）

- `redisnotify`：基于 Redis pub/sub 的唤醒实现，含 channel 前缀、发布间隔合并、
  发布超时与丢弃计数，`Close` 停止后台 goroutine。
- `otelprop`：把 traceparent 写入消息头，并在投递侧从消息头恢复父上下文。

### 示例与配套

- `examples/kafkapublisher`、`examples/httppublisher`、`examples/handlerpublisher`：
  下游适配器示例，演示逐条归因、ID 透传与永久失败分类。
- `examples/workerservice`：把 `Drainer` 接到进程生命周期的最小写法。
- `deploy/`：MySQL 与 Redis Cluster 的 docker-compose 及配置，供本地集成测试使用。
- `config/`：writer 与 drainer 默认配置的 YAML 参照（库不读这些文件）。

### 语义与边界

- 投递语义是 at-least-once，重复投递是正常输入，消费端必须幂等。
- 不保证任何投递顺序，包括单实例、`Workers` 为 1；需要顺序时用 `Message.ID` 在消费端重组。
- 组件不做去重，也不保证 exactly-once、投递历史或 `scheduled_at` 的精确性。
- 成功即删，表规模只与当前积压相关。
