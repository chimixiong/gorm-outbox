package notify

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestMemoryNotifySubscriberChannelIdentity 验证同一表返回同一通道、不同表隔离。
func TestMemoryNotifySubscriberChannelIdentity(t *testing.T) {
	n := NewMemoryNotifySubscriber()

	orders := n.Subscribe("orders_outbox")
	ordersAgain := n.Subscribe("orders_outbox")
	payments := n.Subscribe("payments_outbox")

	if orders != ordersAgain {
		t.Fatal("同一张表应返回同一个通道")
	}
	if orders == payments {
		t.Fatal("不同表不应共享通道")
	}
	if cap(orders) != 1 || cap(payments) != 1 {
		t.Fatalf("通道容量 = %d/%d, want 1", cap(orders), cap(payments))
	}
}

// TestMemoryNotifySubscriberTableIsolation 验证通知只送达对应表。
func TestMemoryNotifySubscriberTableIsolation(t *testing.T) {
	n := NewMemoryNotifySubscriber()
	orders := n.Subscribe("orders_outbox")
	payments := n.Subscribe("payments_outbox")

	if err := n.Notify(context.Background(), "orders_outbox"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-orders:
	default:
		t.Fatal("orders 未收到通知")
	}
	select {
	case <-payments:
		t.Fatal("payments 不应收到 orders 的通知")
	default:
	}

	if err := n.Notify(context.Background(), "payments_outbox"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-payments:
	default:
		t.Fatal("payments 未收到通知")
	}
}

// TestMemoryNotifySubscriberNoSubscriberDoesNotBlock 验证无订阅者时 Notify 不阻塞。
func TestMemoryNotifySubscriberNoSubscriberDoesNotBlock(t *testing.T) {
	n := NewMemoryNotifySubscriber()
	for range 100 {
		if err := n.Notify(context.Background(), "nobody_outbox"); err != nil {
			t.Fatal(err)
		}
	}
}

// TestMemoryNotifySubscriberBurstAndReuse 验证突发合并为一次信号，消费后可再次通知。
func TestMemoryNotifySubscriberBurstAndReuse(t *testing.T) {
	n := NewMemoryNotifySubscriber()
	ch := n.Subscribe("orders_outbox")

	// 突发合并为 1 个信号。
	for range 10 {
		_ = n.Notify(context.Background(), "orders_outbox")
	}
	select {
	case <-ch:
	default:
		t.Fatal("未收到信号")
	}
	select {
	case <-ch:
		t.Fatal("突发应合并为 1 个信号")
	default:
	}

	// 消费后再次通知应能重新收到。
	if err := n.Notify(context.Background(), "orders_outbox"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("消费后再次通知未收到")
	}
}

// TestMemoryNotifySubscriberCanceledContext 验证 Notify 不依赖调用方 ctx。
func TestMemoryNotifySubscriberCanceledContext(t *testing.T) {
	n := NewMemoryNotifySubscriber()
	ch := n.Subscribe("orders_outbox")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if err := n.Notify(ctx, "orders_outbox"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	default:
		t.Fatal("Notify 不依赖 ctx，取消后仍应通知")
	}
}

// TestMemoryNotifySubscriberConcurrent 验证并发 Notify/Subscribe 不丢通道且容量保持 1。
func TestMemoryNotifySubscriberConcurrent(t *testing.T) {
	n := NewMemoryNotifySubscriber()
	const goroutines = 64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := range goroutines {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			if i%2 == 0 {
				_ = n.Notify(context.Background(), "orders_outbox")
				return
			}
			ch := n.Subscribe("orders_outbox")
			select {
			case <-ch:
			case <-time.After(time.Second):
			}
		}(i)
	}
	close(start)
	wg.Wait()

	// 所有 Notify 已返回；通道要么有 1 个信号，要么被某个 Subscribe 消费。
	ch := n.Subscribe("orders_outbox")
	select {
	case <-ch:
	default:
	}
	select {
	case <-ch:
		t.Fatal("通道容量应始终为 1")
	default:
	}
}
