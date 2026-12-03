# 投递侧：Drainer

## 构造

```go
d, err := drain.NewDrainer(&drain.Config{
	Table: "orders_outbox",
	Route: "order.created",
}, db, publisher)
```

- `cfg`、`db`、`publisher` 都不能为 nil；`cfg` 会被补默认值并校验。
- `db` 必须是 MySQL；库不做 dialector 预检，非 MySQL 连接在真正执行 MySQL 专用语句时报错。
- Drainer 按 `Config.Table` 自建 SQL 层，调用方不需要、也不能构造 `internal/store`。
- `Route` 必填，不超过 128 字符；一个 Drainer 只领取一个 route。
- 一个进程可以跑多个 Drainer（不同 route 或不同表），各自 `Run` 在一个 goroutine 里。

## Config

| 字段 | 默认 | 约束/说明 |
| --- | --- | --- |
| `Table` | 无 | 必填，`^[a-z][a-z0-9_]{0,63}$` 且以 `_outbox` 结尾 |
| `Route` | 无 | 必填，不超过 128 字符；与消息使用同一拼写（按列 collation 比较） |
| `Workers` | 2 | `[1, 100]`，并发轮次数 |
| `BatchSize` | 200 | `[1, 1000]`，单轮领取上限 |
| `IdleInterval` | 1s | `> 0`，未领满一批时的轮询间隔（含无积压）；满批全成功会立即进入下一轮 |
| `ErrorInterval` | 1s | `> 0`，领取失败后的退避 |
| `MinRetryInterval` | 25ms | `> 0`，满批但有失败时的最小间隔 |
| `Lease` | 60s | 必须 `> PublishTimeout + WritebackTimeout` |
| `PublishTimeout` | 30s | `> 0`，单批投递 ctx 截止（整批预算） |
| `WritebackTimeout` | 10s | `> 0`，单批写回预算；脱离 Run 取消 |
| `MaxAttempts` | 30 | `[1, 1000]`，Claim 总次数上限（含首次投递），达到上限的那次投递仍失败才进死信 |
| `BackoffBase` | 1s | `>= 1ms`（`scheduled_at` 是 `datetime(3)`） |
| `BackoffMax` | 30s | `>= BackoffBase` |
| `StoreLogInterval` | 10s | 0 表示默认 10s、负数报错；数据库错误日志限流窗口 |
| `PublishLogInterval` | 10s | 0 表示默认 10s、负数报错；每条投递失败都尝试记日志，按窗口采样 |

零值取默认，负数报错。`Validate` 在 `NewDrainer` 内再跑一次，字面量构造绕不过校验。

## 生命周期

```go
errCh := make(chan error, 1)
go func() { errCh <- d.Run(runCtx) }()

select {
case err := <-errCh:
	return err // 只有 ctx 取消或 Close 才会返回；下游故障不会让它退出
case <-runCtx.Done():
}

closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
if err := d.Close(closeCtx); err != nil {
	return err
}
<-errCh
```

- `Run(ctx)` 阻塞；父 ctx 取消返回 `ctx.Err()`，`Close` 主动停机返回 `context.Canceled`。
- `Run` 只能调用一次，返回后调 `Close`；`Close` 幂等。`Close` 先于 `Run` 调用时，`Run` 直接返回
  `context.Canceled`，不会再启动；因此 `go Run(ctx); Close(ctx)` 不会留下仍在轮询的 goroutine。
- `Close` 等待在途轮次结束，但不强制排空：未写回结果的行仍持有租约，过期后由下一个进程领取。
  因此停机时**不要**只取消 `Run` 的 ctx 就退出，也不要用被取消的 ctx 调 `Close`；如果传入的
  ctx 已结束，`Close` 会返回 `ctx.Err()`，即使 worker 恰好同时完成。
- 下游故障、Publisher 报错、数据库写回失败都不会让 `Run` 返回，只影响延迟。

## 路由与部署拓扑

- 一张表可以承载多个 route；每个 route 必须有自己的 Drainer。
- route 按列 collation 比较，不做字节比较、也不规范化：`_ci` collation 下大小写变体算同一条 route，
  尾随空格是否敏感取决于 `PAD_ATTRIBUTE`（`NO PAD` 敏感）。同一业务流只用一种拼写，否则
  `SELECT DISTINCT route` 与启动日志都会误导排查。
- 不要指望一个 Drainer 覆盖所有 route：它的 Claim 固定过滤 `Config.Route`。
- 同一个 `(表, route)` 可以起多个实例/多个 Drainer，靠 `FOR UPDATE SKIP LOCKED` 与租约协作，
  不需要额外协调。
- 不同 route 的吞吐互不影响；某个 route 的下游故障只堆积它自己的行。

```go
// 同进程多 route：每个 route 一个 Drainer、一个 goroutine。
routes := []string{"order.created", "order.paid"}
for _, route := range routes {
	d, err := drain.NewDrainer(&drain.Config{Table: "orders_outbox", Route: route}, db, pub)
	// 启动并在退出时逐个 Close
}
```

## 领取与写回语义

1. Claim 在短事务里 `SELECT ... FOR UPDATE SKIP LOCKED`，给行打 `locked_until` 租约，同时
   `attempts + 1` 并提交。
2. 领取后调用 `Publisher.Publish(ctx, batch)`，ctx 带 `PublishTimeout` 截止。
3. 逐条结果：

| 结果 | 动作 |
| --- | --- |
| `nil` | 立即删除该行（按批删） |
| 可重试错误 | `RetryLater`：清租约，`scheduled_at = NOW(3) + delay`，写 `last_error` |
| 可重试错误且 `attempts >= MaxAttempts`，或 `publish.Permanent(err)` | `DeadLetter`：写 `dead_at`，`scheduled_at` 由数据库时钟推到 100 年后 |

- 退避是指数 + equal jitter：`base, 2*base, 4*base ...` 封顶 `BackoffMax`，实际等待落在 `[d/2, d)`。
- 写回带 `attempts` 栅栏：租约被别的实例抢走后，旧写回自然 0 行生效。
- 可重试失败与死信逐条写回；单条 attempts 栅栏未命中或写回失败不影响同批其他消息。
- 逐条写回是刻意设计，不要合并成批量 UPDATE：每条消息的栅栏值（领取时的 `attempts`）、退避时长
  （随自己的 `attempts` 指数增长）和 `last_error` 都不同；合并写会让"部分命中"无法归因（分不清是栅栏
  落空还是行已删除），还会因一条坏行整批失败，重新引入"一条卡住一批"的停摆面。代价是 N 条失败行
  = N 次 UPDATE，满批失败时总耗时可能逼近 `WritebackTimeout`，需要连带调小 `BatchSize`。
- 停机时 ctx 取消被当作可重试失败：批次剩余消息返回 ctx 错误（如 `context.Canceled`），于是走 `RetryLater`，
  `attempts` 加 1 且 `scheduled_at` 推后一个退避。这是预期行为（这些消息确实没被确认投递），
  但频繁滚动重启会更快逼近 `MaxAttempts`，`last_error` 会记 `context canceled`。
- 写回失败不回滚已完成的投递，也不在本轮重试写回；只按 `StoreLogInterval` 记错误日志，等租约过期后重新领取。
  "投递成功但删除失败"会产生重复投递，这是 at-least-once 的预期。
- Claim 时 `attempts` 自增，进程崩溃也算一次；滚动发布通常只消耗几次，崩溃循环会快速推高 attempts。
- `headers` 假定由本库写入。用户自行改表产生的坏行（例如 `headers` 不是合法 JSON）会让该表整个
  `Claim` 批次失败：`attempts` 不自增，坏行到不了 `MaxAttempts`，该 route 永久停摆且不会自动
  进死信。库不校验也不修复；按 id 把该行 `dead_at` 置位隔离，定位与隔离见 `gorm-outbox-ops` skill。

## Publisher 结果的防御

Drainer 不信任 Publisher 的返回值：

- 返回切片比 `msgs` 短：缺失项按可重试错误处理。
- 返回切片比 `msgs` 长：多余项忽略。
- Publisher panic：转成本批每条一个错误，不会炸掉 worker。

这些只是兜底，正常实现仍必须等长、逐条归因（见 `publishers.md`）。

## 投递触发

- 只有轮询：每个 worker 跑一轮后按本轮结果选 `IdleInterval` / `ErrorInterval` / `MinRetryInterval`
  再睡一轮，没有订阅、推送或 broker 唤醒。
- `IdleInterval` 决定空闲时下一次 Claim 的等待上限；满批且全部成功会立即进入下一轮。调小它换更低
  空闲延迟，代价是更频繁的空 Claim。
- 不要用查表或自行补投来替代 Drainer：成功即删、写回有窗口，表里的行状态不能直接推断投递结果。

## 日志

- `log.SetLogger(l)` 设置全局 Logger（默认 `log/slog`），Writer/Drainer 在构造时取快照，
  之后设置不影响已构造实例。高频日志由库内限流。
- 库不再提供内置观测适配器；需要观测时消费日志或自行查询表。

## 调优

| 现象 | 调整 |
| --- | --- |
| 空闲时延迟约 `IdleInterval` | 调小 `IdleInterval`（更费 DB）；本版本没有唤醒通道 |
| 吞吐不足且 Publisher 能并发 | 提高 `Workers` / `BatchSize`，先确认下游能承受 |
| 单批内存过高 | `BatchSize` 乘 `MaxPayload` 决定峰值；调小 `BatchSize`/`MaxPayload`，大对象放对象存储 |
| 下游偶发超时导致大量重复 | 提高 `PublishTimeout` 时同步提高 `Lease`；降低批次大小 |
| 重试太密/太吵 | 提高 `BackoffBase`、`BackoffMax`；检查 Publisher 是否把永久错误当可重试 |
| 重启就产生死信 | 先稳定进程；必要时临时提高 `MaxAttempts`，再 `Requeue` |

`PublishTimeout` 只是尽力而为：真正的重复防护是租约 + attempts 栅栏。`Lease` 必须严格大于
`PublishTimeout + WritebackTimeout`，否则配置校验失败（例如 30s 投递 + 10s 写回配 60s 租约）。
