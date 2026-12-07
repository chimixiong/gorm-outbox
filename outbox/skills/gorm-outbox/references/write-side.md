# 写侧：Writer 与消息

## 构造

```go
w, err := write.NewWriter(&write.Config{
	Table: "orders_outbox",
})
```

- `cfg` 不能为 nil；`NewWriter` 会补默认值并校验，非法表名/配置直接返回 error。
- Writer 保留 `cfg` 指针，构造后不要改；除构造期外只读，`Insert` / `Requeue` 可并发调用。
- 只有 `Config`，没有依赖注入选项。
- 表名规则：`^[a-z][a-z0-9_]{0,63}$` 且以 `_outbox` 结尾。`orders_outbox` 合法，`Orders_outbox`、
  `order_outbox_v2`、`outbox` 都会被拒绝。

## Config

| 字段 | 默认 | 约束 | 说明 |
| --- | --- | --- | --- |
| `Table` | 无 | 必填，规则见上 | Writer 按它绑定内部 SQL 层 |
| `MaxPayload` | 65535 字节 | 0 表示默认；负数或 > 65535 报错 | 单条 Payload 字节上限；不得超过 MySQL BLOB 上限 |

零值表示"用默认"；负数会报错。`Validate()` 只在这里生效，`NewWriter` 内部会再调一次。

## 建表与启动检查

```go
// 发布任务 / 迁移 job / 单实例启动：建表或升级结构，可重复执行。
if err := w.Migrate(ctx, db); err != nil {
	return fmt.Errorf("outbox 建表失败: %w", err)
}
```

`Migrate` 就是 GORM `AutoMigrate`，不是并发安全的，本库不提供迁移锁。多实例同时跑可能撞上
`Duplicate key name` 之类的 DDL 错误，所以必须单点执行。新表会同时创建 `idx_outbox_claim`；
已有表会补齐缺失的列与索引。注意它也会按 Model 校正已有列的类型与长度（例如 `varchar(64)`
改成 `varchar(128)`），大表上可能触发 `ALTER TABLE`；它不修改已有索引定义。InnoDB 与手工列变更
由调用方负责。

## 事务内写入

```go
err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
	if err := tx.Create(&order).Error; err != nil {
		return err
	}
	return w.Insert(ctx, tx,
		message.NewMessage([]byte(`{"order_id":1001}`),
			message.WithRoute("order.created"),
			message.WithHeader("source", "order-service"),
		),
	)
})
if err != nil {
	return err // 业务写入和 outbox 行一起回滚
}
// 提交成功后无需通知：投递侧按 IdleInterval 轮询。
```

要点：

- `tx` 必须是正在进行中的事务句柄。传 `nil`、普通 `db` 或 `Begin` 失败的句柄都会返回 error：
  `Begin` 失败时返回其携带的错误。事务检查接受实现 `gorm.TxCommitter` 的 `ConnPool`，兼容
  `*sql.Tx` 与开启 `PrepareStmt` 的事务句柄。原子性仍由调用方与事务边界保证。
- 一次可传多条消息，同一事务内原子写入。事务句柄正确时空切片直接返回 nil；`tx` 为 nil 或非事务句柄时即使空切片也报错。
- 任一条消息校验失败，整次 `Insert` 返回 error；调用方应把 error 返回给事务回调以回滚。
- `Insert` 不写 `scheduled_at`，首投时间由列默认值 `CURRENT_TIMESTAMP(3)` 生成；不要依赖应用时钟。
- 不要把业务写入放到 `Insert` 之后另起事务，否则又回到双写问题。

## Message

```go
type Message struct {
	ID       int64    // 数据库生成，单表通常递增；消费端去重/重组用
	Route    string   // 必填，Drainer 按它领取
	Payload  []byte   // 必填
	Headers  []Header // 可选
	Attempts int32    // 投递侧只读，Claim 时自增
}
```

构造：

```go
message.NewMessage(payload, message.WithRoute("order.created"))
message.NewMessage(payload,
	message.WithRoute("order.created"),
	message.WithHeaders(message.Header{Key: "tenant", Value: "42"}),
)
```

校验（`Writer.validate`，不碰数据库）：

| 字段 | 规则 |
| --- | --- |
| `Route` | 非空，按 UTF-8 字符数不超过 128 |
| `Payload` | 非空，字节数不超过 `Config.MaxPayload`（默认 65535 字节） |
| `Headers` | JSON 序列化后不超过 8 KiB |

`Insert` 不返回生成的 ID；写侧也不能指定 `ScheduledAt`，延迟投递需要在 outbox 之外实现。

`ID`、`Attempts` 由数据库和 Claim 提供，写侧不要填。`Route` 是库的不透明字符串：它可以是 Kafka topic、
HTTP URL 或本地 handler 的键，具体含义由你的 Publisher 决定。

## 投递触发（无唤醒）

本版本没有写侧唤醒：Writer 只负责把行写进表，投递靠 Drainer 轮询：空闲时按 `IdleInterval`，
满批且全部成功会立即进入下一轮。延迟要求更高时调小 `IdleInterval`（代价是更多空 Claim），
不要通过其他途径推送 outbox 行。

## Requeue（死信重放）

```go
n, err := w.Requeue(ctx, db, ids...)
```

- 只对 `dead_at IS NOT NULL AND locked_until IS NULL` 的行生效，返回实际重放行数。
- 清 `dead_at` / `attempts` / `last_error`，把 `scheduled_at` 拉回 `NOW(3)`。
- 仍有租约的死信说明有在途处理，会被拒绝（影响 0 行）。
- payload 本身非法时不要重放：修业务数据，从写侧重新产生一条消息。
- 需要 UPDATE 权限；运维侧的等价 SQL 与排查流程见 `gorm-outbox-ops` skill。

## 常见写侧错误

| 写法 | 问题 |
| --- | --- |
| `w.Insert(ctx, db, msg)` | 普通 db 会被拒绝；不要依赖报错兜底，必须传事务句柄 |
| `tx := db.Begin(); ...; w.Insert(ctx, someDB, msg)` | 事务句柄丢失；传普通 db 会报错 |
| 事务提交后再 `Insert` | 回到双写；事务成功但插入失败时消息丢失 |
| 每条消息一个事务 | 失去与业务写入的原子性，且吞吐差 |
| 用 outbox 存大文件/图片 | 超过 `MaxPayload`，或把表撑大、拖慢 Claim |
| 依赖 `ScheduledAt` 做定时任务 | 首投不早于写入时间，退避由库控制，不是调度器 |
