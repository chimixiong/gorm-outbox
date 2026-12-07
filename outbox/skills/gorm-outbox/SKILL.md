---
name: gorm-outbox
description: 在 Go/GORM/MySQL 服务里接入 gorm-outbox（github.com/chimixiong/gorm-outbox）：事务性 Outbox、业务事务内入队、后台 Drainer 轮询投递、Publisher 适配器与观测。任务涉及 outbox、事务消息、双写、可靠事件发布、at-least-once、死信，或要读写出 <name>_outbox 表时，先读本 skill，即使没有点名 gorm-outbox。
---

# gorm-outbox 集成

单表即队列：写侧在业务事务里插一行，后台 `Drainer` 用 `FOR UPDATE SKIP LOCKED` + 租约领取，交给
`Publisher`，成功删行、失败退避、永久失败进死信。写侧只依赖数据库，投递失败只影响延迟，不会静默丢消息。

- 模块：`github.com/chimixiong/gorm-outbox`，Go 1.26+，GORM 1.31.2+，MySQL 8.0+（只支持 MySQL）
- 核心包只用 GORM 和标准库；Kafka / HTTP 由 `examples/` 里的适配器展示
- 只有轮询：没有推送、webhook 或 broker 唤醒

## 何时用

- 一个业务写入和一条要发出去的事件必须同生共死：事务提交则事件必达，回滚则事件不存在。
- 下游是 Kafka、HTTP、进程内 handler 等，允许 at-least-once，消费端能做幂等。
- 需要把"业务行没有消息 / 消息没有业务行"的中间态消掉。

## 何时不要用

| 需求 | 原因 |
| --- | --- |
| 跨数据库/跨库事务 | outbox 只保证同一 MySQL 库内的事务原子性 |
| exactly-once 或严格顺序 | 库只给 at-least-once、无序；顺序要在消费端用 `Message.ID` 重组 |
| 用户指定延时投递 | 首投时间由数据库 `CURRENT_TIMESTAMP(3)` 决定，只有重试会退避 |
| 大对象/长任务队列 | payload 默认上限 65535 字节；库不管理任务生命周期 |
| 需要投递历史 | 成功即删，表里只剩当前积压与死信 |

## 语义契约（写代码前先接受）

| 主题 | 结论 |
| --- | --- |
| 投递 | at-least-once。重复是正常输入，消费端必须按 `Message.ID` 幂等 |
| 顺序 | 完全无序，单实例、`Workers=1` 也一样 |
| 去重 | 库不做；`Message.ID` 单表自增，通常递增，跨主切换或手工修复后不保证严格单调，可用于去重/重组 |
| 唤醒 | 无。Drainer 按 `IdleInterval` 轮询；空闲时新消息最多等一个间隔，满批且全部成功会立即进入下一轮 |
| 成功 | 立即删行，表大小只反映当前积压 |
| 失败 | 指数退避 + equal jitter；`publish.Permanent(err)` 立即死信，可重试错误达到 `MaxAttempts` 且本次仍失败才死信 |
| 死信 | 保留 `dead_at` 行，人工用 `Writer.Requeue` 重放 |
| 不保证 | exactly-once、投递历史、精确 `ScheduledAt`、与业务表的 payload 一致性 |
| 不提供 | 延迟投递（写侧不能指定 `ScheduledAt`）、`Insert` 返回生成的 ID |

## 接线骨架

下面是一个完整的单进程例子：业务写 + outbox 写同事务，同进程 Drainer 投递，进程退出时优雅停机。
真实 Publisher 的写法见 `references/publishers.md`。

```go
package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/drain"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"github.com/chimixiong/gorm-outbox/outbox/write"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func main() {
	// DSN 必须 parseTime=True；loc 与 MySQL 会话时区一致，否则 scheduled_at 解析会偏。
	db, err := gorm.Open(mysql.Open("user:pass@tcp(127.0.0.1:3306)/app?charset=utf8mb4&parseTime=True&loc=Local"), &gorm.Config{})
	if err != nil {
		log.Fatal(err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	w, err := write.NewWriter(&write.Config{Table: "orders_outbox"})
	if err != nil {
		log.Fatal(err)
	}

	// 只能在发布任务、迁移 job 或单实例启动路径执行；AutoMigrate 没有迁移锁，
	// 且会按 Model 校正已有列的类型与长度，大表上可能触发 ALTER TABLE。
	if err := w.Migrate(ctx, db); err != nil {
		log.Fatal(err)
	}

	// 业务写入与 outbox 写入必须共用这个 tx 句柄。
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// tx.Create(&order) 等业务写入...
		return w.Insert(ctx, tx, message.NewMessage(
			[]byte(`{"order_id":1001}`),
			message.WithRoute("order.created"),
		))
	})
	if err != nil {
		log.Fatal(err)
	}
	// 最小 Publisher：逐条投递并收集结果。真实下游见 references/publishers.md。
	pub := publish.PublishFunc(func(ctx context.Context, msgs []*message.Message) []error {
		return publish.PublishEach(ctx, msgs, func(ctx context.Context, m *message.Message) error {
			// 投递一条；不可重试的错误必须包 publish.Permanent(err)。
			return nil
		})
	})

	d, err := drain.NewDrainer(&drain.Config{
		Table: "orders_outbox",
		Route: "order.created", // 与 Message.Route 使用同一拼写
	}, db, pub)
	if err != nil {
		log.Fatal(err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(runCtx) }()

	select {
	case err := <-errCh: // 只有 ctx 取消或 Close 才会返回
		if err != nil {
			log.Printf("outbox run: %v", err)
		}
	case <-runCtx.Done():
	}

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer closeCancel()
	if err := d.Close(closeCtx); err != nil {
		log.Printf("outbox close: %v", err)
	}
}
```

## 硬约束

| 规则 | 违反的后果 |
| --- | --- |
| `Insert(ctx, tx, ...)` 必须在业务事务内，传 `db.Transaction` 回调里的 `tx` | 普通 db 会被 `Insert` 拒绝；绕过事务契约仍可能在业务回滚后留下幽灵消息 |
| Writer 与 Drainer 的 `Table` 必须相同 | 写 A 表、投 B 表，消息永远不投递，且没有报错 |
| `Message.Route` 必须与 Drainer 的 `Config.Route` 匹配（按列 collation 比较） | 不匹配则该 route 不被领取；一个 Drainer 只认一个 route |
| `Publisher.Publish` 返回与 `msgs` 等长、下标一一对应的错误切片 | 归因错位：成功的消息被重试，失败的消息被删除 |
| 不可重试的错误用 `publish.Permanent(err)` 包装 | 无意义重试到 `MaxAttempts`，延迟死信告警 |
| 消费端按 `Message.ID` 幂等 | 重复消费造成业务副作用 |
| `Migrate` 只由单点执行 | 并发 `AutoMigrate` 可能撞重复索引等 DDL 错误；它还会校正已有列，需评估大表 `ALTER TABLE` |
| `Lease > PublishTimeout + WritebackTimeout` | 配置校验强制；写回余量不足会放大重复投递 |
| 延迟要求高于 `IdleInterval` | 只有轮询，没有推送；调小 `IdleInterval` 换更频繁的空 Claim（满批全成功会立即继续，不受此限） |
| 不要直接读写 outbox 表来"修状态" | 绕过栅栏和租约；运维操作见 `gorm-outbox-ops` skill |

字段上限：`Route` 不超过 128 字符；`Payload` 非空且不超过 `MaxPayload`（默认 65535 字节）；`Headers` 序列化后不超过 8 KiB；
`last_error` 截断到 512 字符。表名必须匹配 `^[a-z][a-z0-9_]{0,63}$` 并以 `_outbox` 结尾。

## 参考文件

按任务读，不要一次全读：

| 任务 | 文件 |
| --- | --- |
| Writer、表结构、事务内写入、Requeue、消息字段 | [references/write-side.md](references/write-side.md) |
| Drainer 配置、Run/Close、路由部署、租约与退避、日志 | [references/delivery-side.md](references/delivery-side.md) |
| 实现 HTTP / Kafka / handler / 任意下游的 Publisher，错误分类与批量归因 | [references/publishers.md](references/publishers.md) |
| 建表迁移、积压告警、死信重放、事故排查、DSN 时区、容量与调优 | 同级 skill `../gorm-outbox-ops/SKILL.md` |

## 交付前自检

1. 业务写入和 `Insert` 是否在同一个 `db.Transaction` 回调里，且用的是回调的 `tx`。
2. Writer 与 Drainer 的 `Table` 是否相同、消息与 Drainer 的 `Route` 是否使用同一拼写。
3. Publisher 是否返回等长切片、逐条归因、`Permanent` 分类正确、透传 `Message.ID`。
4. 消费端是否对 `Message.ID` 幂等，代码/文档是否明确无序与可能重复。
5. `Migrate` 是否只放在迁移 job/单实例路径。
6. 停机是否用独立 ctx 调 `Close`，而不是仅取消 `Run` 的 ctx。
7. 延迟目标与 `IdleInterval` 是否匹配（纯轮询，没有唤醒兜底）。
