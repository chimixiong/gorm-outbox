package redisnotify

import (
	"context"
	"errors"
	"os"
	"sync"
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

// fakeRedis 只实现测试需要的 Publish；其余 UniversalClient 方法由嵌入的 nil 接口占位。
type fakeRedis struct {
	redis.UniversalClient
	mu       sync.Mutex
	channels []string
	err      error
}

func (f *fakeRedis) Publish(_ context.Context, channel string, _ interface{}) *redis.IntCmd {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.channels = append(f.channels, channel)
	return redis.NewIntResult(1, f.err)
}

func (f *fakeRedis) publishedChannels() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.channels...)
}

// captureLogger 记录 Warn 调用，用于断言失败日志的限流与内容。
type captureLogger struct {
	mu    sync.Mutex
	warns []string
}

func (l *captureLogger) Debug(string, ...any) {}
func (l *captureLogger) Info(string, ...any)  {}
func (l *captureLogger) Error(string, ...any) {}
func (l *captureLogger) Warn(msg string, _ ...any) {
	l.mu.Lock()
	l.warns = append(l.warns, msg)
	l.mu.Unlock()
}

func (l *captureLogger) warningCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.warns)
}

// TestOptionWiring 验证各 Option 在构造时写入对应字段。
func TestOptionWiring(t *testing.T) {
	logger := &captureLogger{}
	n, err := New(&fakeRedis{},
		WithChannelPrefix("wake:"),
		WithMinGap(5*time.Millisecond),
		WithPublishTimeout(50*time.Millisecond),
		WithQueueSize(8),
		WithWarnLogInterval(time.Minute),
		WithLogger(logger),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	if n.prefix != "wake:" {
		t.Errorf("prefix = %q", n.prefix)
	}
	if n.minGap != 5*time.Millisecond {
		t.Errorf("minGap = %s", n.minGap)
	}
	if n.publishTimeout != 50*time.Millisecond {
		t.Errorf("publishTimeout = %s", n.publishTimeout)
	}
	if n.warnWindow != time.Minute {
		t.Errorf("warnWindow = %s", n.warnWindow)
	}
	if cap(n.queue) != 8 {
		t.Errorf("queue 容量 = %d, want 8", cap(n.queue))
	}
	if n.logger != logger {
		t.Error("logger 未生效")
	}
}

// TestNewOptionDefaults 验证 WithPublishTimeout / WithQueueSize / WithWarnLogInterval 传 0 时保持默认值。
func TestNewOptionDefaults(t *testing.T) {
	n, err := New(&fakeRedis{}, WithPublishTimeout(0), WithQueueSize(0), WithWarnLogInterval(0))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	if n.publishTimeout != 200*time.Millisecond {
		t.Fatalf("publishTimeout = %s, want 200ms", n.publishTimeout)
	}
	if cap(n.queue) != 1024 {
		t.Fatalf("queue 容量 = %d, want 1024", cap(n.queue))
	}
	if n.warnWindow != 10*time.Second {
		t.Fatalf("warnWindow = %s, want 10s", n.warnWindow)
	}
}

// TestNewRejectsNegativeOptions 验证 WithPublishTimeout / WithQueueSize / WithWarnLogInterval 传负数时报错。
func TestNewRejectsNegativeOptions(t *testing.T) {
	if _, err := New(&fakeRedis{}, WithPublishTimeout(-time.Second)); err == nil {
		t.Fatal("WithPublishTimeout(-1s) 应报错")
	}
	if _, err := New(&fakeRedis{}, WithQueueSize(-1)); err == nil {
		t.Fatal("WithQueueSize(-1) 应报错")
	}
	if _, err := New(&fakeRedis{}, WithWarnLogInterval(-time.Second)); err == nil {
		t.Fatal("WithWarnLogInterval(-1s) 应报错")
	}
}

// TestPublishUsesPrefixAndMinGap 验证发布使用 channel 前缀，并按 minGap 合并同表突发。
func TestPublishUsesPrefixAndMinGap(t *testing.T) {
	client := &fakeRedis{}
	n, err := New(client, WithChannelPrefix("wake:"), WithMinGap(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	n.publish("orders_outbox")
	n.publish("orders_outbox")

	got := client.publishedChannels()
	if len(got) != 1 || got[0] != "wake:orders_outbox" {
		t.Fatalf("published = %v, want [wake:orders_outbox]", got)
	}
}

// TestPublishFailureLogsOncePerWindow 验证发布失败只记一条限流日志，但每次都真正尝试发布。
func TestPublishFailureLogsOncePerWindow(t *testing.T) {
	client := &fakeRedis{err: errors.New("redis down")}
	logger := &captureLogger{}
	n, err := New(client, WithLogger(logger), WithMinGap(0))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	n.publish("orders_outbox")
	n.publish("orders_outbox")

	if got := len(client.publishedChannels()); got != 2 {
		t.Fatalf("Publish 次数 = %d, want 2", got)
	}
	if got := logger.warningCount(); got != 1 {
		t.Fatalf("失败日志条数 = %d, want 1", got)
	}
}

// TestPublishFailureLogsPerTable 验证失败日志按表独立限流：一张表的抖动不吞掉另一张表的日志。
func TestPublishFailureLogsPerTable(t *testing.T) {
	client := &fakeRedis{err: errors.New("redis down")}
	logger := &captureLogger{}
	n, err := New(client, WithLogger(logger), WithMinGap(0))
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	n.publish("orders_outbox")
	n.publish("payments_outbox")

	if got := logger.warningCount(); got != 2 {
		t.Fatalf("失败日志条数 = %d, want 2（两张表各一条）", got)
	}
}

// TestNotifyQueueFullDropsAndCounts 验证队列满时 Notify 不阻塞，丢弃并累计计数。
func TestNotifyQueueFullDropsAndCounts(t *testing.T) {
	logger := &captureLogger{}
	n := &Notifier{
		queue:      make(chan string),
		ctx:        context.Background(),
		logger:     logger,
		loggedAt:   make(map[string]time.Time),
		warnWindow: time.Second,
	}
	for i := 0; i < 2; i++ {
		if err := n.Notify(context.Background(), "orders_outbox"); err != nil {
			t.Fatal(err)
		}
	}
	if got := n.Dropped(); got != 2 {
		t.Fatalf("Dropped = %d, want 2", got)
	}
	if got := logger.warningCount(); got != 1 {
		t.Fatalf("丢弃日志条数 = %d, want 1（每 100 次一条）", got)
	}
}

// TestNotifyReachesDispatchLoop 验证 Notify 经队列由 dispatchLoop 发布，不依赖真实 Redis。
func TestNotifyReachesDispatchLoop(t *testing.T) {
	client := &fakeRedis{}
	n, err := New(client)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()

	if err := n.Notify(context.Background(), "orders_outbox"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(time.Second)
	for len(client.publishedChannels()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("dispatchLoop 未发布唤醒")
		}
		time.Sleep(time.Millisecond)
	}
	if got := client.publishedChannels()[0]; got != "outbox:wake:orders_outbox" {
		t.Fatalf("channel = %q", got)
	}
}

// TestCloseIsIdempotentAndStopsNotify 验证 Close 幂等，关闭后 Notify 静默、Subscribe 返回已关闭通道。
func TestCloseIsIdempotentAndStopsNotify(t *testing.T) {
	n, err := New(&fakeRedis{})
	if err != nil {
		t.Fatal(err)
	}
	n.Close()
	n.Close()

	if err := n.Notify(context.Background(), "orders_outbox"); err != nil {
		t.Fatalf("关闭后 Notify = %v", err)
	}
	select {
	case <-n.Subscribe("orders_outbox"):
	default:
		t.Fatal("关闭后 Subscribe 应返回已关闭通道")
	}
	if got := n.Dropped(); got != 0 {
		t.Fatalf("Dropped = %d, want 0", got)
	}
}
