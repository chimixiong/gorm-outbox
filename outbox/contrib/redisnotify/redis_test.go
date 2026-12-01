package redisnotify

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// TestNewNilClient 验证 nil client 在构造时直接报错。
func TestNewNilClient(t *testing.T) {
	n, err := New(nil)
	if err == nil || n != nil {
		t.Fatalf("New(nil) = %v, %v, want nil, error", n, err)
	}
}

// TestNotifySubscribe 是 Redis 集成测试：验证 publish 到 subscribe 的唤醒链路。
func TestNotifySubscribe(t *testing.T) {
	addr := os.Getenv("OUTBOX_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("OUTBOX_TEST_REDIS_ADDR 未设置，跳过 Redis 集成测试")
	}
	client := redis.NewClient(&redis.Options{
		Addr:     addr,
		Password: os.Getenv("OUTBOX_TEST_REDIS_PASSWORD"),
	})
	defer client.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis ping: %v", err)
	}

	n, err := New(client, WithMinGap(time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	ch := n.Subscribe("orders_outbox")
	// 订阅是异步建立的：等 SUBSCRIBE 生效后再发（通知丢失本身是允许的）。
	time.Sleep(200 * time.Millisecond)
	if err := n.Notify(context.Background(), "orders_outbox"); err != nil {
		t.Fatal(err)
	}
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatal("未收到 Redis 唤醒")
	}
}
