# gorm-outbox

[English](README.md) | 简体中文

[![ci](https://github.com/chimixiong/gorm-outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/chimixiong/gorm-outbox/actions/workflows/ci.yml)

事务性 Outbox 组件：业务写入与消息投递在**同一个数据库事务**里完成，后台 Drainer 负责投递。

它解决的是双写不一致。先写库再发消息，发消息失败消息就丢了；先发消息再写库，事务回滚了消息已经飞出去。把消息写进业务库的同一个事务，再由后台进程投递，就不会出现"有业务行没消息"或"有消息没业务行"。

- 单表即队列：每个业务流一张 `<name>_outbox`，领取用 `FOR UPDATE SKIP LOCKED` 加租约，多实例天然协作
- 无中间件依赖：核心包只依赖 GORM 与标准库，Kafka、HTTP 由示例适配器展示
- 纯轮询：Drainer 按 `IdleInterval` 领取到期行（满批且全部投递成功会立即继续下一轮），没有推送、webhook 或 broker 唤醒需要运维

## 安装

```bash
go get github.com/chimixiong/gorm-outbox
```

- Go 1.26+、GORM 1.31.2+、MySQL 8.0+
- 库不建库、不建连接池、不提供迁移锁：表由 `Writer.Migrate` 建（发布任务或单实例执行），建表时同时创建 `idx_outbox_claim` 索引；对已有表，GORM `AutoMigrate` 会补齐缺失的列与索引，也会按 Model 校正已有列的类型与长度（例如把 `varchar(64)` 改成 `varchar(128)`），大表上可能触发 `ALTER TABLE`；不修改已有索引定义。InnoDB 与手工列变更仍由调用方负责

## 语义契约（先读）

| 事项 | 结论 |
| --- | --- |
| 投递语义 | **at-least-once**；重复投递是正常输入，消费端必须幂等 |
| 顺序 | **不保证任何顺序**，包括单实例、`Workers=1` |
| 去重 | 组件不做；提供 `Message.ID`（单表自增，通常递增；跨主切换或手工修复后不保证严格单调） |
| 唤醒 | 无。Drainer 按 `IdleInterval` 轮询；空闲时新消息最多等一个间隔，满批且全部成功会立即进入下一轮 |
| 成功 | 行立即删除；表规模只与当前积压相关 |
| 失败 | 指数退避加 equal jitter；`Permanent(err)` 立即死信；Claim 总次数（含首次投递）达 `MaxAttempts` 且本次仍失败才死信 |
| 死信 | 通过 `dead_at` 保留，人工 `Writer.Requeue` 重放 |
| 不保证 | exactly-once、投递历史、`ScheduledAt` 精确性、payload 与业务表内容一致 |

需要顺序时用 `Message.ID` 做"只接受更新的"消费端重组。需要下游分区（如 Kafka key）时，由业务把分区键放进 payload 或 headers，并在自己的 Publisher 里映射；组件不提供 `msg_key`。

## 工作流程

```mermaid
flowchart TD
  subgraph WRITE["写入方（业务服务）"]
    BIZ["业务写入"] --> TX["同一个数据库事务"]
    INSERT["Writer.Insert()<br/>INSERT outbox 行"] --> TX
    TX -->|commit| OK["事务提交"]
  end

  subgraph DRAIN["投递方（Drainer）"]
    WAIT["按 IdleInterval 轮询"] --> CLAIM["Claim<br/>FOR UPDATE SKIP LOCKED<br/>打租约 + attempts+1"]
    CLAIM --> PUB["Publisher.Publish(ctx, batch)<br/>事务外，逐条回执"]
    PUB --> RESULT{"每条结果"}
    RESULT -->|成功| DEL["DELETE<br/>成功即删"]
    RESULT -->|可重试失败| RETRY["RetryLater<br/>attempts 栅栏 + 指数退避"]
    RESULT -->|Permanent / 达上限| DEAD["DeadLetter<br/>写 dead_at，行保留"]
  end

  OK --> DB[("MySQL<br/>&lt;name&gt;_outbox")]
  INSERT -.-> DB
  DB --> WAIT
  RETRY -. "scheduled_at 到期" .-> WAIT
  DEAD -. "人工 Requeue" .-> WAIT
```

写入侧只依赖数据库。投递侧或下游故障只会影响投递延迟，不会让消息静默丢失；重复投递由消费端幂等吸收。

## 30 秒上手

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/drain"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"github.com/chimixiong/gorm-outbox/outbox/write"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func main() {
	db, err := gorm.Open(mysql.Open("user:pass@tcp(127.0.0.1:3306)/app?parseTime=true&loc=Local"), &gorm.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	// 1. 写入器：按 Table 自己绑定 SQL 层，建表也由它提供接口
	w, err := write.NewWriter(&write.Config{Table: "orders_outbox"})
	if err != nil {
		log.Fatal(err)
	}

	// 建表或升级结构（发布任务或单实例执行；库不提供迁移锁）
	// 本示例以单进程运行，所以在启动路径调用 Migrate。
	if err := w.Migrate(ctx, db); err != nil {
		log.Fatal(err)
	}

	// 2. 写入：必须在业务事务里
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// ... 业务写入 ...
		return w.Insert(ctx, tx, message.NewMessage([]byte(`{"order_id":1}`),
			message.WithRoute("order.created"),
		))
	})
	if err != nil {
		log.Fatal(err)
	}

	// 3. 投递：同样只给配置和 db，Drainer 自己绑定 SQL 层
	// 空闲时它按 IdleInterval 轮询（默认 1s），想要更低延迟就调小它。
	d, err := drain.NewDrainer(&drain.Config{Table: "orders_outbox", Route: "order.created"}, db,
		publish.PublishFunc(func(ctx context.Context, msgs []*message.Message) []error {
			errs := make([]error, len(msgs))
			for i := range msgs {
				// ... 投递；不可重试的错误用 publish.Permanent(err) 包装 ...
			}
			return errs
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(ctx, 24*time.Hour)
	defer cancel()
	if err := d.Run(runCtx); err != nil { // 阻塞；下游故障不会让它退出
		log.Fatal(err)
	}
}
```

投递侧接进程生命周期时，用独立 ctx 等它收尾。`Close` 幂等，但不做停机前排空：未写回的行仍持有租约，过期后会被下一个进程领走。

取消被刻意当作可重试失败处理：批次 ctx 结束后 `publish.PublishEach` 不再调用 Publisher，剩余消息
统一返回 ctx 错误，于是 `Run` 把它们按"重试"写回：`attempts` 加 1，`scheduled_at` 往后推一个退避。
这些消息确实没被确认投递过，所以这是预期行为，不是缺陷。代价是每次优雅停机都会让在途批次消耗一次
`attempts` 并叠加一次退避：滚动重启频繁、或 `BackoffBase` 调得很短的部署，会比稳态更快逼近
`MaxAttempts`，`MaxAttempts` 要按这个节奏预留。这样被中断的行 `last_error` 会记为 `context canceled`。

```go
errCh := make(chan error, 1)
go func() { errCh <- d.Run(ctx) }()
<-ctx.Done()

closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
_ = d.Close(closeCtx)
```

可运行示例：

- [`examples/httppublisher`](examples/httppublisher)：HTTP 端点适配器（4xx 永久失败，408/425/429 除外）
- [`examples/handlerpublisher`](examples/handlerpublisher)：进程内 handler 分发
- [`examples/kafkapublisher`](examples/kafkapublisher)：franz-go 适配器（逐条归因、透传 ID）
- [`examples/workerservice`](examples/workerservice)：与进程生命周期的约 25 行对接

## 数据模型

每个业务流一张 `<name>_outbox` 表，字段与索引完全一致：

| 字段 | 语义 |
| --- | --- |
| `id` | 自增；消费端可用于乱序重组 |
| `route` | 目的地，组件透明；一个 Drainer 只匹配一个值（按列 collation 比较） |
| `payload` / `headers` | 消息体 / 消息头（JSON） |
| `attempts` | 领取次数（崩溃也计数）；退避与死信依据 |
| `scheduled_at` | 下次可投时间；首投由数据库默认当前时间，未来仅表示退避中 |
| `locked_until` | 领取租约；崩溃后自动过期 |
| `last_error` | 最近失败原因（按字符截断到 512） |
| `dead_at` | 死信标记；死信行 `scheduled_at` 通过数据库时钟推到 100 年后 |
| `created_at` / `updated_at` | 行时间戳。插入时两者都由 GORM autotime 用应用时钟写入；之后每次领取与写回都用数据库时钟 `NOW(3)` 覆盖 `updated_at`，应用时钟偏移时两列会互相矛盾。投递判断不用它们，也不要用它们做告警 |

索引为 `idx_outbox_claim(route, dead_at, scheduled_at)`，时间列 `datetime(3)`。
新表由 `Migrate` 直接创建索引；已有表缺少该索引时会补建；GORM `AutoMigrate` 也会按 Model 校正
已有列的类型与长度，旧表上要预期 `ALTER TABLE`。它不修改已有索引定义。旧索引
`(route, scheduled_at)` 需要手工重建，旧 `idx_outbox_dead` 需要手工删除。

表名规则：必须以 `_outbox` 结尾，`^[a-z][a-z0-9_]{0,63}$`，最长 64 字符。`NewWriter` 与 `NewDrainer` 在构造时校验；`Migrate` 与 `Requeue` 使用已绑定的表，不再接收表名。

`route` 按列的 collation 比较，通常继承数据库默认值（MySQL 8 上是 `utf8mb4_0900_ai_ci`；手工建表时用
`SHOW FULL COLUMNS` 确认实际值）：大小写变体算同一条 route；尾随空格是否忽略取决于 collation 的
`PAD_ATTRIBUTE`（`NO PAD` 下空格敏感）。写侧不做规范化，同一业务流请只用一种拼写。

## API 速查

| 角色 | 符号 |
| --- | --- |
| 建表 | `Writer.Migrate(ctx, db)` |
| 写入 | `write.NewWriter`、`message.NewMessage` 加 `WithRoute/WithHeader/WithHeaders`、`Insert` |
| 投递 | `drain.NewDrainer`、`Run`/`Close` |
| 运维 | `Writer.Requeue` 重放死信 |
| 适配 | `publish.Publisher`、`PublishFunc`、`PublishEach`、`Permanent`/`IsPermanent` |
| 日志 | `log.Logger`、`log.SetLogger` |
| 链路追踪 | `contrib/otelprop` |

## 配置默认值

`write.Config.Validate()` 与 `drain.Config.Validate()` 负责补齐默认值并校验，构造时会再调一次。两个 `Config` 各自声明 `Table`，由各自的 SQL 层在构造时校验。

普通配置项写进 `Config`；没有依赖注入选项。

同样的默认值另有一份 YAML 参照：[`config/writer.yaml`](config/writer.yaml)、[`config/drainer.yaml`](config/drainer.yaml)。库不读配置文件，这两个文件只用于对照。

| 字段 | 默认 | 说明 |
| --- | --- | --- |
| `MaxPayload`（`write.Config`） | 65535 字节 | 单条 payload 上限，受 MySQL `BLOB` 列限制 |
| `StoreLogInterval`（`drain.Config`） | 10s | 数据库错误日志限流窗口 |
| `PublishLogInterval`（`drain.Config`） | 10s | 投递失败逐条日志的采样窗口；每条失败都尝试记录，由窗口限流 |
| `Workers` | 2 | 并发轮次数，1 到 100 |
| `BatchSize` | 200 | 单轮领取上限，1 到 1000 |
| `IdleInterval` | 1s | 未领满一批时的轮询间隔（含无积压）；满批且全部成功会立即进入下一轮 |
| `ErrorInterval` | 1s | 领取失败后的退避 |
| `MinRetryInterval` | 25ms | 满批但有失败时的最小间隔 |
| `Lease` | 60s | 必须大于 `PublishTimeout + WritebackTimeout` |
| `PublishTimeout` | 30s | 单批投递的 ctx 截止（尽力而为），必须大于 0 |
| `WritebackTimeout` | 10s | 单批写回预算；脱离 Run 取消，必须大于 0 |
| `MaxAttempts` | 30 | Claim 总次数上限（含首次投递），达上限且本次仍失败才进死信；必须在 [1, 1000] |
| `BackoffBase` / `BackoffMax` | 1s / 30s | equal jitter 落在 `[d/2, d)`；`BackoffBase` 不能小于 1ms（`datetime(3)` 精度） |


## 误用清单

| 误用 | 后果 | 能否拦住 |
| --- | --- | --- |
| `Insert(ctx, db, msg)` 传普通 db | 直接报错；检查识别不了另一数据库实例的裸事务，传入后仍会写出幽灵消息（消息已提交、业务可能回滚） | `nil` 与普通 db 都会被拒绝；必须传 `db.Transaction` 回调里的 `tx`（支持 PrepareStmt） |
| `Insert` 传入另一数据库实例的事务 | 没有跨库原子性，消息可能独立提交 | 不能；同库原子性由调用方保证 |
| 事务提交之后才 `Insert` | 回到双写，写库成功、outbox 失败即丢失 | 不能，只能靠代码评审 |
| `write.Config.Table` 与 `drain.Config.Table` 不一致 | 写 A 表、Drainer 盯 B 表，永远不投 | 不能，靠对比 Writer/Drainer 启动日志（都会打印 `table`） |
| `Message.Route` 与 `Config.Route` 按字节不同 | 通常不投；若列 collation 认为相等仍会投（`_ci` 下大小写变体） | 不能，靠启动日志与 `SELECT DISTINCT route` |
| 把大文件塞进 payload | 表膨胀、下游永久失败 | 能，写侧拒绝 |
| 用 `Claim` 做巡检 | 打租约并烧 `attempts`，干扰投递 | 不能，改用运维 SQL |
| 用手写 SQL 清空 outbox 来回滚 | 丢掉未投递消息 | 不能，停掉 Drainer 即可 |

## 运维

### 告警看什么

告警只看 `due_age_seconds`（最早未锁定到期行的等待时长，即下面的查询），`pending_due` 作辅助。**不要用总行数或最早创建时间告警**：它们包含退避中的未来行，会让告警长期虚高。

不要只看 `locked`：租约在 `Lease` 后过期，`locked` 会回落到 0，但那一批消息仍未投递。真正的信号是进程存活时 `due_age_seconds` 持续上升、`attempts` 停止增长：worker 卡在 `Publish` 里，Go 无法强杀该 goroutine，按适配器事故处理（超时、阻塞的 SDK 调用）。

### 跨表巡检

```sql
SELECT 'orders_outbox' AS tbl,
       COUNT(*) AS pending_due,
       TIMESTAMPDIFF(SECOND,
         MIN(CASE WHEN locked_until IS NULL OR locked_until <= NOW(3) THEN scheduled_at END),
         NOW(3)) AS due_age_seconds,
       MAX(attempts) AS max_attempts,
       COALESCE(SUM(locked_until > NOW(3)), 0) AS locked
  FROM orders_outbox WHERE dead_at IS NULL AND scheduled_at <= NOW(3);
```

多张表时把这段 `UNION ALL` 起来，或者在监控里对每张表各跑一次。

### 死信处置

```sql
SELECT id, route, attempts, last_error FROM orders_outbox WHERE dead_at IS NOT NULL;

-- 修好根因后重放（等价于 Writer.Requeue）
UPDATE orders_outbox
   SET dead_at = NULL, attempts = 0, scheduled_at = NOW(3),
       locked_until = NULL, last_error = NULL, updated_at = NOW(3)
 WHERE id = ?
   AND dead_at IS NOT NULL
   AND locked_until IS NULL;
```

payload 本身非法时不要重放：修正业务数据后由业务侧重写一条新消息。

死信默认永久保留，需要按保留期归档并分批清理，例如：

```sql
DELETE FROM orders_outbox
 WHERE dead_at IS NOT NULL
   AND dead_at < NOW() - INTERVAL 30 DAY
 LIMIT 1000;
```

按保留期定时执行；库不提供 purge API。

### 重启与 attempts

每次"领取后进程挂掉"都会让 `attempts` 加一。滚动发布只造成少量上涨；崩溃循环可能把正常消息推进死信。先修稳进程，必要时临时调大 `MaxAttempts`，修复后对死信 `Requeue`。

### 时区与 DSN

DSN 必须 `parseTime=true`，`loc` 建议与 MySQL 会话时区一致。首投 `scheduled_at` 由数据库默认值生成，不依赖应用时钟；但读取 `scheduled_at` 时仍按 `loc` 解析，不一致会让告警口径与日志时间偏移。部署细节见 [`deploy/README.md`](deploy/README.md)。

## 常见问题

**延迟为什么不是 0？** worker 空闲时会在下一次 Claim 前等待 `IdleInterval`（默认 1s），所以在上次
空 Claim 之后写入的消息最多等一个间隔；满批且全部投递成功会立即进入下一轮。本版本没有唤醒通道，
需要更低延迟就调小 `IdleInterval`，代价是更多空 Claim。

**为什么收到重复消息？** at-least-once 的必然结果：投递成功但删除失败、租约过期被重领、进程在投递后崩溃，都会重投。按 `Message.ID` 做幂等即可。

**能不能保证顺序？** 不能，`Workers=1` 也不保证。需要顺序就在消费端用 `Message.ID` 重组。

**表会涨多大？** 只与当前积压相关，成功即删。死信会一直留着，需要人工 `Requeue` 或归档。

**能换 PostgreSQL 吗？** 不能。SQL 直接写 MySQL 语法（`FOR UPDATE SKIP LOCKED`、`DATE_ADD`、`NOW(3)`），非 MySQL 连接在真正执行这些语句时才会报错。

**能延迟投递或拿到插入后的 ID 吗？** 不能。写侧不接受 `ScheduledAt`，`Insert` 也不返回生成的 ID；`scheduled_at` 只服务重试退避。延迟任务放在 outbox 之外，或使用单独的调度表；需要事后定位该行时，把关联数据写进 payload 或 headers。

## 已知取舍

- 只绑定 MySQL：不做方言抽象，非 MySQL 连接在真正执行 MySQL 语句时报错
- `Migrate` 不提供迁移锁，也不是纯增量：`AutoMigrate` 会按 Model 校正已有列类型与长度，必须单点执行，并在大表上评估 `ALTER TABLE` 影响
- 一个 Drainer 只认一条 route：每个 route 值起一个 Drainer；同一 `(表, route)` 可以起多个实例，靠 `FOR UPDATE SKIP LOCKED` 与租约协作。
- 成功即删：没有投递历史
- `PublishTimeout` 是尽力而为，前提是 Publisher 在截止内返回；防重复靠租约加 `attempts` 栅栏。
  Publisher 不响应截止会永久占住 worker：Go 无法强杀 goroutine，`Close` 只能等自己的 ctx 到期。
- `WritebackTimeout` 是停机写回预算；领取窗口覆盖投递加写回，因此 `Validate` 要求 `Lease > PublishTimeout + WritebackTimeout`
- 死信查询与清理按 `dead_at` 扫描，没有专用索引；清理请小批量执行。
- 单批最多持有 `BatchSize` 乘 `MaxPayload` 字节；默认约 13 MiB/worker，`BatchSize=1000` 时可达 65 MiB。内存紧张时调小 `BatchSize`/`MaxPayload`，大对象放对象存储
- `headers` 按 `Writer.Insert` 写入的结构读取；手工改表产生的坏行（例如 `headers` 不是合法 JSON）会让
  `Claim` 整批失败，该 route 永久停摆：`attempts` 只在领取成功后自增，坏行永远到不了 `MaxAttempts`，
  也不会自动进死信。按 id 把该行 `dead_at` 置位隔离。库不校验也不修复用户改过的行。

## 开发与测试

```bash
make check                                       # 构建、gofmt、lint（含 govet）、vuln、单元测试
make test                                        # 只跑单元测试，无需数据库
OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local' \
  make test-integration                          # 带 -race 的集成测试（需先起 MySQL）
```

`make lint` 运行 `golangci-lint`，`make vuln` 运行 `govulncheck`。集成测试在 `OUTBOX_TEST_DSN` 未设置时自动跳过。
本地环境、基准测试、工程结构与包依赖图见 [`CONTRIBUTING.zh-CN.md`](CONTRIBUTING.zh-CN.md)。

## License

MIT，见 [`LICENSE`](LICENSE)。
