# 投递侧：Drainer

## 构造

```go
d, err := drain.NewDrainer(&drain.Config{
	Table: "orders_outbox",
	Route: "order.created",
}, db, publisher,
	drain.WithSubscriber(mem),   // 可选：唤醒
)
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
| `Route` | 无 | 必填，不超过 128 字符；与消息逐字相等 |
| `Workers` | 2 | `>= 1`，并发轮次数 |
| `BatchSize` | 200 | `[1, 1000]`，单轮领取上限 |
| `IdleInterval` | 1s | `> 0`，无积压时的轮询间隔 |
| `ErrorInterval` | 1s | `> 0`，领取失败后的退避 |
| `MinRetryInterval` | 25ms | `> 0`，满批但有失败时的最小间隔 |
| `Lease` | 60s | 必须 `> PublishTimeout + WritebackTimeout` |
| `PublishTimeout` | 30s | `> 0`，单批投递 ctx 截止（整批预算） |
| `WritebackTimeout` | 10s | `> 0`，单批写回预算；脱离 Run 取消 |
| `MaxAttempts` | 30 | `[1, 1000]`，达到后进死信 |
| `BackoffBase` | 1s | `> 0` |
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
- `Run` 只能调用一次，返回后调 `Close`；`Close` 幂等，但 Run 未启动时是空操作，
  应在 `Run` 启动后调用。
- `Close` 等待在途轮次结束，但不强制排空：未写回结果的行仍持有租约，过期后由下一个进程领取。
  因此停机时**不要**只取消 `Run` 的 ctx 就退出，也不要用被取消的 ctx 调 `Close`。
- 下游故障、Publisher 报错、数据库写回失败都不会让 `Run` 返回，只影响延迟。
- `RunOnce(ctx)` 跑一轮并返回领取条数，使用 `Config.Route`；`RunOnceRoute(ctx, route)` 可覆盖 route，
  route 为空表示本表所有 route。两者都用于测试/手动排空；它们不参与 `Close` 的等待，建议在 Run
  未启动或已停止时调用。

## 路由与部署拓扑

- 一张表可以承载多个 route；每个 route 必须有自己的 Drainer。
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
| `publish.Permanent(err)` 或 `attempts >= MaxAttempts` | `DeadLetter`：写 `dead_at`，`scheduled_at` 由数据库时钟推到 100 年后 |

- 退避是指数 + equal jitter：`base, 2*base, 4*base ...` 封顶 `BackoffMax`，实际等待落在 `[d/2, d)`。
- 写回带 `attempts` 栅栏：租约被别的实例抢走后，旧写回自然 0 行生效。
- 可重试失败与死信逐条写回；单条 attempts 栅栏未命中或写回失败不影响同批其他消息。
- 逐条写回是刻意设计，不要合并成批量 UPDATE：每条消息的栅栏值（领取时的 `attempts`）、退避时长
  （随自己的 `attempts` 指数增长）和 `last_error` 都不同；合并写会让"部分命中"无法归因（分不清是栅栏
  落空还是行已删除），还会因一条坏行整批失败，重新引入"一条卡住一批"的停摆面。代价是 N 条失败行
  = N 次 UPDATE，满批失败时总耗时可能逼近 `WritebackTimeout`，需要连带调小 `BatchSize`。
- 停机时 ctx 取消被当作可重试失败：批次剩余消息返回 `context.Context` 错误，于是走 `RetryLater`，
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

## 唤醒（Subscriber）

```go
// 同进程：Writer 与 Drainer 共享同一个实例。
mem := notify.NewMemoryNotifySubscriber()
w, _ := write.NewWriter(cfg, write.WithNotifier(mem))
d, _ := drain.NewDrainer(dcfg, db, pub, drain.WithSubscriber(mem))

// 跨进程：同一个 redisnotify.Notifier 同时实现写侧通知和读侧订阅。
rn, err := redisnotify.New(redisClient)
if err != nil {
	return err
}
w, _ := write.NewWriter(cfg, write.WithNotifier(rn))
d, _ := drain.NewDrainer(dcfg, db, pub, drain.WithSubscriber(rn))
defer rn.Close() // 等 Writer/Drainer 都停止后再关
```

- 不注入 Subscriber 就是纯轮询，功能完整。
- Subscriber 通道关闭只停止唤醒，Drainer 继续轮询，不会退出。
- `redisnotify` 的 `Notify` 永不阻塞调用方；队列满时丢弃并累加 `Dropped()`，只影响延迟。
  可调选项：`WithChannelPrefix`（默认 `outbox:wake:`）、`WithMinGap`（默认 20ms）、
  `WithPublishTimeout`（默认 200ms）、`WithQueueSize`（默认 1024）、`WithWarnLogInterval`
  （失败日志限流窗口，按表独立，默认 10s）、`WithLogger`。选项传负数时 `New` 返回 error。
- 唤醒信号本身可能丢、可能重复；不要把它当投递确认。

## 日志

- `log.SetLogger(l)` 设置全局 Logger（默认 `log/slog`），Writer/Drainer 在构造时取快照，
  之后设置不影响已构造实例。高频日志由库内限流。
- 库不再提供内置观测适配器；需要观测时消费日志或自行查询表。

## 调优

| 现象 | 调整 |
| --- | --- |
| 延迟底线是 `IdleInterval` | 接 `notify` / `redisnotify`；或调小 `IdleInterval`（更费 DB） |
| 吞吐不足且 Publisher 能并发 | 提高 `Workers` / `BatchSize`，先确认下游能承受 |
| 单批内存过高 | `BatchSize` 乘 `MaxPayload` 决定峰值；调小 `BatchSize`/`MaxPayload`，大对象放对象存储 |
| 下游偶发超时导致大量重复 | 提高 `PublishTimeout` 时同步提高 `Lease`；降低批次大小 |
| 重试太密/太吵 | 提高 `BackoffBase`、`BackoffMax`；检查 Publisher 是否把永久错误当可重试 |
| 重启就产生死信 | 先稳定进程；必要时临时提高 `MaxAttempts`，再 `Requeue` |

`PublishTimeout` 只是尽力而为：真正的重复防护是租约 + attempts 栅栏。`Lease` 必须严格大于
`PublishTimeout + WritebackTimeout`，否则配置校验失败（例如 30s 投递 + 10s 写回配 60s 租约）。
