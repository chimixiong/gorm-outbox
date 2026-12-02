// Package publish 定义把消息交给最终下游的契约，以及永久失败的标记。
//
// 适配器（Kafka、HTTP、本地 handler 或任意系统）只需实现 Publisher。
// 具体实现见 examples/ 与 contrib/。
package publish

import (
	"context"
	"errors"
	"fmt"

	"github.com/chimixiong/gorm-outbox/outbox/message"
)

// Publisher 把一批消息投递到最终目的地（消息中间件 / HTTP / 本地 handler / 任意系统）。
//
// 契约（实现方必须满足，否则 Drainer 的分支逻辑会失真）：
//
//  1. 返回值必须与 msgs 等长、下标一一对应；errs[i] == nil 表示第 i 条成功。
//  2. 逐条归因：不能因为一条失败就整批返回错误（否则队头阻塞）。
//     真正的整批失败（中间件不可达）自然会让每条都带错误，不算违约。
//  3. 永久失败必须用 Permanent(err) 包装：Drainer 据此跳过重试直接进死信。
//  4. 应当在内部利用批量能力，但必须等到结果才知道成败。
//  5. 实现方不得 panic，包括自己起的 goroutine。
//  6. 必须响应 ctx 截止，并在 PublishTimeout 内返回：Drainer 用
//     context.WithTimeout(ctx, PublishTimeout) 控制单批耗时，但无法打断不返回的调用。
//     超过截止仍不返回会占死该 worker，Close 也只能等到调用方 ctx 到期。
//     超时不是防重复手段，防重复靠租约和 attempts 栅栏。
//  7. 应当把 Message.ID 透传给下游（header / 消息属性 / 请求头）。
type Publisher interface {
	Publish(ctx context.Context, msgs []*message.Message) []error
}

// PublishFunc 让普通函数满足 Publisher（测试与简单场景用）。
type PublishFunc func(ctx context.Context, msgs []*message.Message) []error

// Publish 实现 Publisher。
func (f PublishFunc) Publish(ctx context.Context, msgs []*message.Message) []error {
	return f(ctx, msgs)
}

// PublishEach 把 msgs 逐条交给 fn，收集逐条结果。ctx 不能为 nil。
//
// 它保证返回切片与 msgs 等长且下标对应，并把 panic 转成该条的错误。
// 每条调用前检查 ctx：ctx 已结束就不再调用 fn，剩余项统一记为 ctx.Err()
// （原样返回 context.Canceled / DeadlineExceeded，可重试）。这限制了过期后的额外调用，
// 但无法打断已经卡在 fn 里的那条调用；单条调用的上界仍由 fn 响应 ctx 决定。
func PublishEach(ctx context.Context, msgs []*message.Message, fn func(ctx context.Context, msg *message.Message) error) []error {
	errs := make([]error, len(msgs))
	for i := range msgs {
		if err := ctx.Err(); err != nil {
			for j := i; j < len(msgs); j++ {
				errs[j] = err
			}
			return errs
		}
		errs[i] = publishOne(ctx, msgs[i], fn)
	}
	return errs
}

// publishOne 调一次逐条投递函数，并把 panic 转成该条的错误。
func publishOne(ctx context.Context, msg *message.Message, fn func(ctx context.Context, msg *message.Message) error) (err error) {
	defer func() {
		if rec := recover(); rec != nil {
			err = fmt.Errorf("outbox: publisher panic: %v", rec)
		}
	}()
	return fn(ctx, msg)
}

type permanentError struct {
	err error
}

func (e *permanentError) Error() string {
	return "outbox: permanent: " + e.err.Error()
}

func (e *permanentError) Unwrap() error { return e.err }

// Permanent 标记重试也不会成功的失败：超大小限制、非法记录、鉴权失败、目标不存在。
//
// 返回的错误实现 Unwrap()，errors.Is/As 仍能取到原始错误。
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err: err}
}

// IsPermanent 判断错误是否被 Permanent 包装。
func IsPermanent(err error) bool {
	if err == nil {
		return false
	}
	var pe *permanentError
	return errors.As(err, &pe)
}
