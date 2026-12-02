# Publisher 适配器

Publisher 是库与下游之间唯一的接口。写错这里，Drainer 的分支逻辑就会失真：成功的消息被重试、
失败的消息被删除、永久失败无限重试。

## 接口

```go
type Publisher interface {
	Publish(ctx context.Context, msgs []*message.Message) []error
}
```

契约（实现必须满足）：

1. 返回值与 `msgs` 等长、下标一一对应；`errs[i] == nil` 表示第 i 条成功。
2. 逐条归因，不能因为一条失败就整批返回错误，否则队头阻塞。真正的整批失败（broker 不可达）
   自然会让每条都带错误，不算违约。
3. 永久失败必须用 `publish.Permanent(err)` 包装，Drainer 会跳过重试直接进死信。
4. 应该利用下游的批量能力，但必须等到结果才知道成败，不能"发出去就返回 nil"。
5. 不得 panic（包括自己起的 goroutine）。Drainer 会兜底，但归因和日志会失真。
6. 必须响应 `ctx` 截止，并在 `PublishTimeout` 内返回：Drainer 用
   `context.WithTimeout(ctx, PublishTimeout)` 控制单批耗时，但 Go 无法打断不返回的调用。
   超过截止仍不返回会占死该 worker，`Close` 也只能等到调用方 ctx 到期。超时不是防重复手段，
   防重复靠租约与 `attempts` 栅栏。
7. 把 `Message.ID` 透传给下游（消息属性、header、请求头），消费端靠它幂等/去重。

## 最简实现：逐条

```go
func (p *Publisher) Publish(ctx context.Context, msgs []*message.Message) []error {
	return publish.PublishEach(ctx, msgs, p.publishOne)
}

func (p *Publisher) publishOne(ctx context.Context, m *message.Message) error {
	// 投递单条；永久失败返回 publish.Permanent(err)。
	return nil
}
```

`publish.PublishEach` 保证等长、下标对应，并把单条 panic 转成该条的错误。每条调用前检查 ctx：
ctx 已结束就不再调用 fn，剩余项统一返回 `ctx.Err()`（可重试）。它无法打断已经卡在单条调用里的
请求，所以 `fn` 仍必须自己响应 ctx。适合 HTTP、本地 handler、每次调用只能发一条的 SDK。
批量下游不要用它逐条打网络，应该实现真正的批量 + 归因。

## 并发/批量归因模板

以 franz-go 为例：逐条异步 Produce，用下标捕获结果，等全部回执再返回。其他异步 SDK 同理：
回调里写回自己的下标，`Wait` 到全部完成，不能"发出去就返回 nil"。

```go
func (p *Publisher) Publish(ctx context.Context, msgs []*message.Message) []error {
	errs := make([]error, len(msgs))
	var wg sync.WaitGroup

	for i := range msgs {
		m := msgs[i]
		idx := i // 捕获循环变量，避免闭包错位
		headers := make([]kgo.RecordHeader, 0, len(m.Headers)+1)
		for _, h := range m.Headers {
			if strings.EqualFold(h.Key, "outbox-id") {
				continue // 保留键由适配器写入，跳过同名消息头
			}
			headers = append(headers, kgo.RecordHeader{Key: h.Key, Value: []byte(h.Value)})
		}
		headers = append(headers, kgo.RecordHeader{
			Key:   "outbox-id",
			Value: []byte(strconv.FormatInt(m.ID, 10)),
		})
		rec := &kgo.Record{Topic: m.Route, Value: m.Payload, Headers: headers}
		wg.Add(1)
		p.client.Produce(ctx, rec, func(_ *kgo.Record, err error) {
			defer wg.Done()
			errs[idx] = classify(err)
		})
	}

	wg.Wait()
	return errs
}
```

- 每条结果写回自己的下标；不要用共享的 `err` 或 `errors.Join` 代替逐条结果。
- 下游支持批量时，按 batch 调用，但逐条检查 batch 响应里的每个条目并映射回原下标；
  批量请求整体失败（网络、认证）时给每条都返回该错误。
- `context.Canceled` / `DeadlineExceeded` 原样返回（可重试），不要包 `Permanent`。

## 永久失败分类

`publish.Permanent(err)` 返回的错误实现 `Unwrap()`，`errors.Is/As` 仍能取到原始错误；
`publish.IsPermanent(err)` 用来判断（例如打指标）。只包装**重试也不会成功**的错误：

| 下游 | 可重试 | 永久 |
| --- | --- | --- |
| HTTP | 网络错误、5xx、408、425、429 | 其余 4xx（400/401/403/404/409/422 等） |
| Kafka | context 取消/超时、`ErrClientClosed`/`ErrMaxBuffered`/`ErrRecordTimeout`/`ErrRecordRetries`/`ErrAborting`、传输错误、`Retriable=true` 的 broker 错误、`UnknownServerError` | `*kerr.Error` 且 `Retriable=false`（topic 非法、消息过大、鉴权失败） |
| 本地 handler | handler 返回的普通 error | `publish.Permanent(err)` 包装的 error |
| 数据库/API | 超时、连接失败、5xx、限流 | 约束冲突、字段非法、目标不存在、鉴权失败 |

不要包装 `context.Canceled` / `context.DeadlineExceeded`：这类失败要留给退避重试。
不要用字符串匹配状态码；按下游的错误类型/状态码判断。

HTTP 示例（route 即 URL）：

```go
func (p *Publisher) publishOne(ctx context.Context, m *message.Message) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, m.Route, bytes.NewReader(m.Payload))
	if err != nil {
		return publish.Permanent(err) // URL 非法，重试无意义
	}
	req.Header.Set("outbox-id", strconv.FormatInt(m.ID, 10))
	req.Header.Set("Content-Type", "application/octet-stream")
	for _, h := range m.Headers {
		if strings.EqualFold(h.Key, "outbox-id") || strings.EqualFold(h.Key, "Content-Type") {
			continue // 保留键由适配器写入，跳过同名消息头
		}
		req.Header.Add(h.Key, h.Value)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		return fmt.Errorf("http 投递失败: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusRequestTimeout,
		resp.StatusCode == http.StatusTooEarly,
		resp.StatusCode == http.StatusTooManyRequests:
		return fmt.Errorf("http 投递失败: %s", resp.Status)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return publish.Permanent(fmt.Errorf("http 永久失败: %s", resp.Status))
	default:
		return fmt.Errorf("http 投递失败: %s", resp.Status)
	}
}
```

Kafka（franz-go）的分类：**只把 `*kerr.Error` 且 `Retriable=false` 判永久，`UnknownServerError` 例外**。

```go
func classify(err error) error {
	if err == nil {
		return nil
	}
	var ke *kerr.Error
	if errors.As(err, &ke) && !ke.Retriable && !errors.Is(err, kerr.UnknownServerError) {
		return publish.Permanent(err)
	}
	return err
}
```

不要写成"`kerr.IsRetriable` 为假就 `Permanent`"：`ErrClientClosed`、`ErrMaxBuffered`、
`ErrRecordTimeout`、`ErrRecordRetries`、`ErrAborting` 以及拨号/TLS/DNS 等传输错误都不是
`*kerr.Error`，`kerr.IsRetriable` 对它们恒为 false，会被误判成死信。
`kerr.UnknownServerError` 的 `Retriable` 也是 false，但它表示 broker 内部异常或客户端不认识的
新错误码（`kerr.ErrorForCode` 对未知码也返回它），重试可能恢复，所以单独放行。

本地 handler：

```go
func (p *Publisher) publishOne(ctx context.Context, m *message.Message) error {
	h, ok := p.handlers[m.Route]
	if !ok {
		return publish.Permanent(fmt.Errorf("没有 route %q 的 handler", m.Route))
	}
	return h(ctx, m)
}
```

Handler panic 会被兜底成可重试错误；确定性失败（坏 payload、非法字段）应在 Handler 里显式返回
`publish.Permanent(err)`，不要靠 panic 表达，否则会重试到 `MaxAttempts` 才进死信。

没有 broker 的场景可以直接用 handler Publisher；进程崩溃时未投递的消息仍在表里，重启后继续投递。

## 透传 ID、Headers 与 trace

- 至少透传 `Message.ID`。Kafka 用 `outbox-id` header，HTTP 用同名请求头，SDK 用消息属性。
  消费端以它做幂等键。
- `Message.Headers` 是字符串键值对，直接映射到下游 header/属性。
- `outbox-id`（以及 HTTP 的 `Content-Type`）是适配器保留键：映射消息头前先跳过同名键，再写规范值，
  避免下游收到重复头或被业务值覆盖。
- OpenTelemetry：写侧 `message.NewMessage(payload, message.WithRoute(...), otelprop.WithTrace(ctx))`；
  投递侧在 Publisher 内 `ctx := otelprop.Each(ctx, m)` 恢复父 span，再创建子 span。
  没有有效 span 时 `WithTrace` 不写任何头。

## 不要做的事

| 写法 | 问题 |
| --- | --- |
| 返回 `nil` 或短切片 | Drainer 把缺失项当失败重试，已成功的消息可能重复 |
| 一条失败返回整批错误 | 队头阻塞，所有消息被重试，下游放大 |
| 把 4xx/topic 不存在当可重试 | 重试到 `MaxAttempts`，延迟死信 |
| 把超时/网络错误包 `Permanent` | 一次抖动直接进死信 |
| 内部无限重试直到成功 | 占住 worker 与租约，绕过库的退避/死信策略 |
| 异步发送后立即返回 nil | 丢失无法被发现，破坏 at-least-once |
| 在下游做去重来"实现 exactly-once" | 库只保证 at-least-once；去重只能让重复无副作用 |

库已经负责重试、退避、死信和租约；Publisher 只负责"这一批的每一条，下游到底收没收到"。

## 测试 Publisher

- 表驱动覆盖：成功、可重试错误、`Permanent` 错误、上下文取消、返回长度异常、panic。
- 断言返回切片长度等于输入、下标对应、`publish.IsPermanent` 分类正确。
- 消息头里的非保留键允许重复：HTTP 适配器对它们用 `Header.Add` 保留重复，Kafka 头也保留重复；
  保留键（`outbox-id`、HTTP 的 `Content-Type`）由适配器统一写入。
- 想连 Drainer 一起验证：`NewDrainer` 后起 `Run`，轮询表直到出现预期状态或超时，再 `Close`，然后直接查表断言 `attempts` / `scheduled_at` / `dead_at`（运维查询见 ops skill）。
