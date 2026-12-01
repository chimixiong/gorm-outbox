// Package notify 定义写侧唤醒与读侧订阅的契约。
//
// 唤醒只是加速器：通知丢失、重复、乱序都不影响正确性，轮询是兜底。
package notify

import (
	"context"
	"sync"
)

// Notifier 是写侧唤醒通知。实现必须非阻塞、快速；失败由调用方记限流日志，不影响写入。
type Notifier interface {
	Notify(ctx context.Context, table string) error
}

// Subscriber 是读侧的订阅唤醒。实现可以关闭通道来表示停止订阅；调用方只读不关。
// 容量建议为 1：突发信号天然合并。
type Subscriber interface {
	Subscribe(table string) <-chan struct{}
}

// NotifySubscriber 同时具备写侧通知与读侧订阅能力。
type NotifySubscriber interface {
	Notifier
	Subscriber
}

// MemoryNotifySubscriber 是进程内实现：同时满足 Notifier 与 Subscriber。
// 用于测试，或写入方与投递方在同一进程时。
type MemoryNotifySubscriber struct {
	// mu 保护 subs。
	mu sync.Mutex
	// subs 按表保存容量 1 的通道。
	subs map[string]chan struct{}
}

// NewMemoryNotifySubscriber 创建进程内通知器。
func NewMemoryNotifySubscriber() *MemoryNotifySubscriber {
	return &MemoryNotifySubscriber{subs: make(map[string]chan struct{})}
}

// Notify 实现 Notifier。没有订阅者时直接丢弃，不阻塞。
func (n *MemoryNotifySubscriber) Notify(_ context.Context, table string) error {
	n.mu.Lock()
	ch := n.subs[table]
	n.mu.Unlock()
	if ch == nil {
		return nil
	}
	select {
	case ch <- struct{}{}:
	default:
	}
	return nil
}

// Subscribe 实现 Subscriber。同一张表始终返回同一个容量 1 的通道。
func (n *MemoryNotifySubscriber) Subscribe(table string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	ch := n.subs[table]
	if ch == nil {
		ch = make(chan struct{}, 1)
		n.subs[table] = ch
	}
	return ch
}

var _ NotifySubscriber = (*MemoryNotifySubscriber)(nil)
