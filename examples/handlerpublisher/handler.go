// Package handlerpublisher 是一个把 outbox 消息投递给进程内 handler 的 Publisher 示例。
//
// 没有 broker 的场景（单服务、定时任务、内部事件）可以直接用 route 映射 handler；
// 代价是进程崩溃时未投递的消息仍在 outbox 表里，重启后会继续投递（at-least-once）。
package handlerpublisher

import (
	"context"
	"fmt"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
)

// Handler 处理一条消息。返回 publish.Permanent(err) 表示不要重试。
//
// panic 会被 PublishEach 兜底成该条的可重试错误：确定性失败（坏 payload、非法字段）
// 不要靠 panic 表达，请在 Handler 里自己返回 publish.Permanent(err)，
// 否则该消息会重试到 MaxAttempts 才进死信。
type Handler func(ctx context.Context, msg *message.Message) error

// Publisher 按 route 分发到本地 handler。
type Publisher struct {
	handlers map[string]Handler
}

// New 用 route 与 handler 的映射构造 Publisher；没注册的 route 按永久失败处理。
// 构造时拷贝一份，之后调用方再修改原 map 不会影响 Publisher，也不产生数据竞争。
func New(handlers map[string]Handler) *Publisher {
	cp := make(map[string]Handler, len(handlers))
	for route, h := range handlers {
		cp[route] = h
	}
	return &Publisher{handlers: cp}
}

// Publish 实现 publish.Publisher。
func (p *Publisher) Publish(ctx context.Context, msgs []*message.Message) []error {
	return publish.PublishEach(ctx, msgs, p.publishOne)
}

// publishOne 按 route 找 handler；没注册的 route 按永久失败处理。
func (p *Publisher) publishOne(ctx context.Context, msg *message.Message) error {
	h, ok := p.handlers[msg.Route]
	if !ok {
		return publish.Permanent(fmt.Errorf("没有 route %q 的 handler", msg.Route))
	}
	return h(ctx, msg)
}
