---
name: gorm-outbox-ops
description: 运维 gorm-outbox 的 MySQL outbox 表：建表/迁移与启动检查、积压告警（due_age_seconds）、死信排查与 Requeue 重放、重启与 attempts 膨胀、DSN 时区、日志解读、容量与配置调优。用户要查 outbox 积压、处理死信、写巡检 SQL、做上线迁移或事故定位投递延迟时使用本 skill；接入代码用 gorm-outbox skill。
---

# gorm-outbox 运维

一张 `<name>_outbox` 表就是一个队列：成功即删、失败退避、永久失败标 `dead_at`。运维对象只有三样：
**到期积压**、**死信**、**数据库/下游错误**。不要把它们混成一个"总行数"指标。

接入与 API 细节见 `../gorm-outbox/SKILL.md`；本 skill 只讲表、SQL、告警、事故处理。

## 表结构

逻辑列（`Migrate` 是唯一权威来源，需要 DBA 审核时先在预发执行 `Migrate` 再 `SHOW CREATE TABLE`）：

| 列 | 含义 |
| --- | --- |
| `id` | 自增主键，单表内通常递增；消费端可用于去重/重组 |
| `route` | 目的地，Drainer 按它领取 |
| `payload` / `headers` | 消息体 / JSON 消息头 |
| `attempts` | 领取次数，崩溃也计数；驱动退避与死信 |
| `scheduled_at` | 下次可投递时间；首投由列默认值 `CURRENT_TIMESTAMP(3)` 生成 |
| `locked_until` | 领取租约到期时间，NULL 表示空闲 |
| `last_error` | 最近一次失败，按字符截断到 512 |
| `dead_at` | 死信标记；死信行的 `scheduled_at` 由数据库时钟推到 100 年后 |
| `created_at` / `updated_at` | 时间戳。插入时两者都由 GORM autotime 用应用时钟写入；之后领取与写回用数据库 `NOW(3)` 覆盖 `updated_at`，时钟偏移时两列会互相矛盾，都别用来告警 |

索引：`idx_outbox_claim(route, dead_at, scheduled_at)`；时间列都是 `datetime(3)`。旧表需要手工重建 Claim 索引并删除旧 `idx_outbox_dead`；`Migrate` 会补建缺失索引，但不修改已有索引定义。它也会按 Model 校正已有列的类型与长度，大表上可能触发 `ALTER TABLE`。
表名必须匹配 `^[a-z][a-z0-9_]{0,63}$` 并以 `_outbox` 结尾。

## 上线与升级

| 动作 | 谁执行 | 说明 |
| --- | --- | --- |
| `Writer.Migrate(ctx, db)` | 发布任务 / 迁移 job / 单实例 | 建表并创建 `idx_outbox_claim`、补缺失列与索引，并按 Model 校正已有列类型/长度；可重复执行，但**没有迁移锁**，不能每个实例都跑 |

- 多实例同时 `Migrate` 可能撞 `Duplicate key name` 等 DDL 错误，必须单点。
- DSN 必须 `parseTime=True`；`loc` 与 MySQL 会话时区一致。首投时间用数据库时钟，但读取
  `scheduled_at` 用 `loc` 解析，不一致会让告警时长和日志时间整体偏移。
- 迁移到新表/新 route 时，确认 Writer 与 Drainer 的 `Table` 相同、消息与 Drainer 的 `Route` 使用同一拼写
  （route 按列 collation 比较）；
  Writer 构造时会打印 `table`，Drainer 启动时会打印 `table` 和 `route`，对比两边即可。

## 健康巡检

按 route 看，比整表聚合更早发现单条 route 卡死：

```sql
SELECT route,
       COUNT(*)                                        AS pending_due,
       TIMESTAMPDIFF(SECOND,
         MIN(CASE WHEN locked_until IS NULL OR locked_until <= NOW(3) THEN scheduled_at END),
         NOW(3)) AS due_age_seconds,
       MAX(attempts)                                   AS max_attempts,
       COALESCE(SUM(locked_until > NOW(3)), 0)         AS locked
  FROM orders_outbox
 WHERE dead_at IS NULL
   AND scheduled_at <= NOW(3)
 GROUP BY route;
```

整表汇总：

```sql
SELECT COUNT(*)                                        AS pending_due,
       TIMESTAMPDIFF(SECOND,
         MIN(CASE WHEN locked_until IS NULL OR locked_until <= NOW(3) THEN scheduled_at END),
         NOW(3)) AS due_age_seconds,
       MAX(attempts)                                   AS max_attempts,
       COALESCE(SUM(locked_until > NOW(3)), 0)         AS locked
  FROM orders_outbox
 WHERE dead_at IS NULL
   AND scheduled_at <= NOW(3);
```

死信：

```sql
SELECT COUNT(*) AS dead FROM orders_outbox WHERE dead_at IS NOT NULL;
```

多张表：对每张表各跑一次，或把上面的查询用 `UNION ALL` 拼起来（每段换表名）。

### 告警口径

| 指标 | 是否告警 | 原因 |
| --- | --- | --- |
| `due_age_seconds`（最早未锁定到期行等了多久） | **主告警** | 直接反映投递延迟，唯一必需信号 |
| `pending_due` | 次要 | 量大但很快清空不必告警；结合 due_age |
| `dead > 0` | 告警 | 死信不会自动恢复，必须人工处理；写死信成功时 Drainer 会逐条打 Error 日志 |
| 总行数 / 最早 `created_at` | **不要告警** | 包含未来才到期的退避行，指标长期偏高，会掩盖真实积压 |
| `pending_due` 含 `locked` | 注意口径 | 已领取未写回的行也算到期；"还没人领"要减 `locked` |


## 死信处理

### 定位

```sql
SELECT id, route, attempts, last_error, created_at
  FROM orders_outbox
 WHERE dead_at IS NOT NULL
 ORDER BY dead_at
 LIMIT 100;
```

按 `last_error` 分类：

- 下游不可用、鉴权过期、topic/目标不存在：修下游后重放。
- payload 非法、字段缺失、约束冲突：**不要重放**。修业务数据，从写侧重新产生一条消息，
  然后归档/清理这条死信。
- 超时/网络类错误：通常是下游抖动，可直接重放。

死信默认永久保留，且没有专用 `dead_at` 索引；需要按保留期归档并分批清理，例如：

```sql
DELETE FROM orders_outbox
 WHERE dead_at IS NOT NULL
   AND dead_at < NOW() - INTERVAL 30 DAY
 LIMIT 1000;
```

### 重放

应用内（需要该表的 UPDATE 权限）：

```go
n, err := w.Requeue(ctx, db, ids...)
```

等价 SQL：

```sql
UPDATE orders_outbox
   SET dead_at = NULL,
       attempts = 0,
       scheduled_at = NOW(3),
       locked_until = NULL,
       last_error = NULL,
       updated_at = NOW(3)
 WHERE id = ?
   AND dead_at IS NOT NULL
   AND locked_until IS NULL;
```

- 条件 `dead_at IS NOT NULL AND locked_until IS NULL` 不能省：仍有租约说明有在途处理，重放会打架。
- 重放会重置 `attempts`；根因没修就重放，只会再死一次。
- 重放后消息重新进入原 route 的队列，需要对应 Drainer 在跑。
- 死信行会一直保留；确认不再需要后按保留策略归档再删除，删除前先导出。

## 事故排查

先看三个数：`pending_due`、`locked`、`dead`，再看 `last_error` 和 Drainer 日志。

| 现象 | 可能原因 | 下一步 |
| --- | --- | --- |
| `pending_due` 高、`locked` 先高后回落，`attempts` 停滞 | Publisher 卡住，worker 被占满；租约过期后 `locked` 回落 | 看 `due_age_seconds` 是否持续上升、`attempts` 是否停止增长；Go 无法强杀不返回的 Publisher，按适配器事故处理（超时、阻塞的 SDK 调用） |
| `pending_due` 高、`locked` 低 | Drainer 没跑、table 不一致、route 不匹配 | 核对启动日志的 `table`/`route`；`SELECT DISTINCT route`（route 按列 collation 比较，`_ci` 下大小写不区分） |
| 某 route 有积压，其他正常 | 该 route 的 Drainer 或下游故障 | 按 route 查 `last_error`，单独处理 |
| 所有 `scheduled_at` 都在未来 | 连续失败进入退避 | `SELECT last_error, COUNT(*) ... WHERE dead_at IS NULL GROUP BY last_error` |
| 重启后出现死信 | 崩溃循环推高 `attempts` 到 `MaxAttempts` | 先稳定进程；必要时调高 `MaxAttempts`，再重放 |
| 空闲时投递延迟约 1s | 纯轮询，`IdleInterval=1s` | 调小 `IdleInterval`（更费 DB）；本版本没有唤醒通道 |
| 单批内存过高 | `BatchSize` 乘 `MaxPayload` 决定峰值 | 调小 `BatchSize`/`MaxPayload`，大对象放对象存储 |
| `outbox: 数据库操作失败` | 连接池耗尽、锁等待、DDL、权限 | 查 MySQL 错误日志与连接池；该日志按 `StoreLogInterval` 限流，且只表示本轮放弃、稍后重试，不代表消息丢失 |
| 某 route 积压不降且反复报 Claim 扫描错误 | `headers` 坏行让整批 `Claim` 失败，route 永久停摆 | 按 id 隔离该行，见"坏行隔离" |
| 重复消费 | at-least-once 正常现象 | 消费端按 `Message.ID` 幂等；重点查删除失败/租约过期 |

补充：

- `attempts` 在每次 Claim 时自增，进程崩溃也算。滚动发布通常只消耗几次；崩溃循环会快速推高。
- "投递成功但删除失败"会在租约过期后重投，这是设计行为，不是数据损坏。
- 不要用 `Claim` 做巡检/看数据：它会打租约、烧 `attempts`，干扰真实投递。只读 SQL 即可。
- 不要为了"回滚"手动清空 outbox：未投递消息会直接丢失。要停投递只需停掉 Drainer。

### 坏行隔离

`headers` 损坏（手工改表、写入方绕过库）会让该表的 `Claim` 整批报错。`attempts` 只在领取成功后
自增，坏行不会进死信，route 会一直重试并永久停摆，日志被 `StoreLogInterval` 限流成一条。

#### 第一步：定位坏行

`Claim` 把 `headers` 反序列化成 `[]message.Header`，所以顶层既不是数组也不是 JSON `null`、
某个元素不是对象，或元素的 `key`/`value` 存在且既不是字符串也不是 `null` 时，整批会失败。
注意**不能只看 `JSON_TYPE(headers)`**：`[1,2]`、`[{"key":1,"value":"v"}]` 的顶层类型也是
`ARRAY`，一样会卡住 `Claim`；而 `[{}]`、`[{"key":null,"value":"v"}]` 是合法输入。

```sql
SELECT t.id
  FROM orders_outbox t
 WHERE t.dead_at IS NULL
   AND t.headers IS NOT NULL
   AND JSON_TYPE(t.headers) <> 'NULL'
   AND (JSON_TYPE(t.headers) <> 'ARRAY'
        OR EXISTS (SELECT 1
                     FROM JSON_TABLE(t.headers, '$[*]' COLUMNS(obj JSON PATH '$')) AS j
                    WHERE JSON_TYPE(j.obj) <> 'OBJECT'
                       OR (JSON_TYPE(JSON_EXTRACT(j.obj, '$.key')) IS NOT NULL
                           AND JSON_TYPE(JSON_EXTRACT(j.obj, '$.key')) NOT IN ('STRING', 'NULL'))
                       OR (JSON_TYPE(JSON_EXTRACT(j.obj, '$.value')) IS NOT NULL
                           AND JSON_TYPE(JSON_EXTRACT(j.obj, '$.value')) NOT IN ('STRING', 'NULL'))));
```

要点：

- `headers IS NULL` 是合法状态（写侧可以不带消息头）。JSON 字面量 `null` 也合法，所以要显式排除
  `JSON_TYPE(headers) = 'NULL'`。
- `JSON_EXTRACT` 取不存在的路径返回 SQL NULL，`JSON_TYPE` 为 SQL NULL 而不是 `'NULL'`，因此缺字段、
  字段是 `null`、多出其他字段都能反序列化成功，必须放行。
- `JSON_TABLE` 需要 MySQL 8.0+。确认结果与 Drainer 日志里的 `json: cannot unmarshal` 报错对齐后再往下走。
- **这条 SQL 只检查小写 `$.key` / `$.value`**。Go 的 `encoding/json` 字段匹配不区分大小写：
  `[{"Key":1,"value":"v"}]`、`[{"KEY":1,"value":"v"}]`、`[{"key":"a","Value":1}]` 都会让 `Claim`
  失败，但上面的 SQL 不会命中。它是小写形态的近似巡检，不是无遗漏；大小写变体需要按
  `JSON_KEYS` + `LOWER` 扩展，或用 Go 脚本逐行 `json.Unmarshal` 对照。已核对的小写形态中，
  `[{}]`、`[{"key":null,..}]`、`null` 合法；`[1,2]`、`"s"`、`5`、`[[1]]`、`[false]` 会命中。
  命中集合与 `Claim` 失败集合一致。

#### 第二步：按 id 隔离

```sql
-- 先确认目标行；不要用 Claim 巡检。
SELECT id, route, attempts, scheduled_at, last_error
  FROM orders_outbox
 WHERE id = ?;

-- 设 dead_at 后不再被 Claim；locked_until 非空说明仍有在途处理，等租约过期再执行。
UPDATE orders_outbox
   SET dead_at    = NOW(3),
       last_error = LEFT(CONCAT('manual isolate: ', COALESCE(last_error, '')), 512),
       updated_at = NOW(3)
 WHERE id = ?
   AND dead_at IS NULL
   AND locked_until IS NULL;
```

隔离后该行按死信管理：导出留档，或修复 `headers` 后用 `Writer.Requeue` 放回。只对确认的 id 执行，
不要批量 UPDATE 整个表。

#### 同类失效模式

`attempts` 是有符号 32 位 `INT`。手工把它改到 `2147483647` 后，领取时的 `attempts + 1` 会撞
`Out of range value for column 'attempts'`，`Claim` 整批失败：表现与坏行完全相同（route 永久停摆、
`attempts` 不再增长）。`Config.Validate` 已把 `MaxAttempts` 限在 `[1, 1000]`，库自己走不到
这一步，但手改数据可以。修法同样是按 id 把 `attempts` 调回正常范围，或置 `dead_at` 隔离。

## 日志速查

| 日志 | 级别 | 含义 |
| --- | --- | --- |
| `outbox: 投递器启动` | Info | 含 `table`、`route`、`workers`、`batch`、`idle_interval` |
| `outbox: 消息投递失败` | Warn | 逐条失败，按 `PublishLogInterval` 采样；高频，需聚合 |
| `outbox: 消息进入死信` | Error | 写库成功后才出现；必须处理 |
| `outbox: 数据库操作失败` | Error | 按 `StoreLogInterval` 限流；只表示本轮放弃、稍后重试 |

日志限流意味着"只看到一条"不等于"只发生一次"；结合 SQL 指标判断。

## 容量与调优

- 成功即删，表大小只反映当前积压与死信；不需要按时间分区来清理历史。
- 死信会永久保留并计入总行数，定期按保留策略归档；不要让它们无限增长。
- `pending`（总未投递）包含未来退避行，不能当积压；巡检只用 `scheduled_at <= NOW(3)`。
- 空闲时延迟由 `IdleInterval` 决定，满批全成功会立即继续；只有轮询，没有唤醒通道兜底。
- 吞吐不足：先确认 Publisher/下游能力，再提高 `Workers`、`BatchSize`；盲目加 worker 只会放大下游压力。
- 大量重复：检查 `PublishTimeout` 是否过短、`Lease` 是否有余量（校验要求 `Lease > PublishTimeout + WritebackTimeout`），
  以及 Publisher 是否把成功误报为失败。
- 退避太激进：调大 `BackoffBase` / `BackoffMax`；检查永久错误是否漏包 `Permanent`。

## 变更检查清单

1. 新表/新 route：先 `Migrate`（单点），再部署对应 route 的 Drainer，最后才放量写入。
2. 升级：`Migrate` 单点执行，再滚动实例。
3. 下线投递：停掉 Drainer；不要清表、不要删行。
4. 调整 `Lease` / `PublishTimeout` / `MaxAttempts` / `BatchSize`：重启后生效，变更前确认下游超时与容量。
5. 投递延迟升高：先看 Drainer 是否存活、`IdleInterval` 是否被调大；没有外部唤醒可依赖。
