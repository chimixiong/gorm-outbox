// Package redisnotify 提供基于 Redis pub/sub 的 outbox 唤醒实现。
//
// 通知只降延迟，不承担正确性：丢失、重复、乱序都正常，Drainer 的轮询是兜底。
package redisnotify

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	outboxlog "github.com/chimixiong/gorm-outbox/outbox/log"
	"github.com/chimixiong/gorm-outbox/outbox/notify"
	"github.com/redis/go-redis/v9"
)

// Notifier 同时实现 notify.Notifier 与 notify.Subscriber（即 notify.NotifySubscriber）。
type Notifier struct {
	client redis.UniversalClient
	// prefix 是 channel 前缀，默认 "outbox:wake:"。
	prefix string
	// minGap 是同一张表两次 PUBLISH 的最小间隔，合并突发。
	minGap time.Duration
	// publishTimeout 是单次 PUBLISH 的超时。
	publishTimeout time.Duration
	// logger 库内部日志实现，默认取 outbox/log 的全局默认。
	logger outboxlog.Logger

	// queue 是待发布表名的缓冲区，满则丢弃并计数。
	queue chan string
	// dropped 是因队列满而丢弃的通知数。
	dropped atomic.Int64

	// mu 保护 closed / last / subs / loggedAt。
	mu sync.Mutex
	// last 是每张表最近一次 PUBLISH 的时间，配合 minGap 做合并。
	last map[string]time.Time
	// subs 是每张表的订阅通道，一个表只起一个订阅 goroutine。
	subs map[string]*sub
	// loggedAt 是每张表最近一次失败日志时间，配合 warnWindow 按表独立限流，
	// 避免一张表抖动时吞掉另一张表的失败日志。
	loggedAt map[string]time.Time
	// warnWindow 是发布失败日志的限流窗口，默认 10s；WithWarnLogInterval 可改。
	warnWindow time.Duration
	// closed 标记 Close 已开始，防止之后还有 Subscribe 调用 wg.Add。
	closed bool

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// sub 是一条订阅的通道容器。
type sub struct {
	ch chan struct{}
}

// settings 是 New 组装 Notifier 前的可选项集合。
type settings struct {
	prefix         string
	minGap         time.Duration
	publishTimeout time.Duration
	queueSize      int
	warnWindow     time.Duration
	logger         outboxlog.Logger
}

// Option 配置 Notifier 的构造参数。
type Option func(*settings)

// WithChannelPrefix 设置 channel 前缀，默认 "outbox:wake:"。
func WithChannelPrefix(p string) Option { return func(s *settings) { s.prefix = p } }

// WithMinGap 设置同一张表的最小发布间隔，默认 20ms。
func WithMinGap(d time.Duration) Option { return func(s *settings) { s.minGap = d } }

// WithPublishTimeout 设置单次 PUBLISH 超时，默认 200ms；0 表示默认，负数报错。
func WithPublishTimeout(d time.Duration) Option { return func(s *settings) { s.publishTimeout = d } }

// WithQueueSize 设置待发布缓冲区容量，默认 1024；0 表示默认，负数报错。
func WithQueueSize(size int) Option { return func(s *settings) { s.queueSize = size } }

// WithWarnLogInterval 设置发布失败日志的限流窗口，按表独立，默认 10s；0 表示默认，负数报错。
func WithWarnLogInterval(d time.Duration) Option { return func(s *settings) { s.warnWindow = d } }

// WithLogger 设置日志实现，默认取 outbox/log 的全局默认。
func WithLogger(l outboxlog.Logger) Option {
	return func(s *settings) {
		if l != nil {
			s.logger = l
		}
	}
}

// New 基于 Redis pub/sub 构造 Notifier；调用方负责 Close。client 不能为 nil，
// WithPublishTimeout / WithQueueSize / WithWarnLogInterval 传负数时返回 error。
func New(client redis.UniversalClient, opts ...Option) (*Notifier, error) {
	if client == nil {
		return nil, errors.New("outbox: redisnotify.New 的 client 不能为 nil")
	}
	cfg := settings{
		prefix:         "outbox:wake:",
		minGap:         20 * time.Millisecond,
		publishTimeout: 200 * time.Millisecond,
		queueSize:      1024,
		warnWindow:     10 * time.Second,
		logger:         outboxlog.DefaultLogger(),
	}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.publishTimeout < 0 {
		return nil, fmt.Errorf("outbox: WithPublishTimeout 不能为负, 实际 %s", cfg.publishTimeout)
	}
	if cfg.publishTimeout == 0 {
		cfg.publishTimeout = 200 * time.Millisecond
	}
	if cfg.queueSize < 0 {
		return nil, fmt.Errorf("outbox: WithQueueSize 不能为负, 实际 %d", cfg.queueSize)
	}
	if cfg.queueSize == 0 {
		cfg.queueSize = 1024
	}
	if cfg.warnWindow < 0 {
		return nil, fmt.Errorf("outbox: WithWarnLogInterval 不能为负, 实际 %s", cfg.warnWindow)
	}
	if cfg.warnWindow == 0 {
		cfg.warnWindow = 10 * time.Second
	}
	ctx, cancel := context.WithCancel(context.Background())
	n := &Notifier{
		client:         client,
		prefix:         cfg.prefix,
		minGap:         cfg.minGap,
		publishTimeout: cfg.publishTimeout,
		logger:         cfg.logger,
		queue:          make(chan string, cfg.queueSize),
		last:           make(map[string]time.Time),
		loggedAt:       make(map[string]time.Time),
		subs:           make(map[string]*sub),
		warnWindow:     cfg.warnWindow,
		ctx:            ctx,
		cancel:         cancel,
	}
	n.wg.Add(1)
	go n.dispatchLoop()
	return n, nil
}

// Notify 不阻塞调用方：队列满时直接丢弃并计数。
func (n *Notifier) Notify(_ context.Context, table string) error {
	select {
	case <-n.ctx.Done():
		return nil
	default:
	}
	select {
	case n.queue <- table:
	default:
		if n.dropped.Add(1)%100 == 1 {
			n.logWarn(table, fmt.Errorf("唤醒队列已满，累计丢弃 %d 次", n.dropped.Load()))
		}
	}
	return nil
}

// Subscribe 惰性订阅，并返回容量 1 的信号通道（天然合并突发）。
func (n *Notifier) Subscribe(table string) <-chan struct{} {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.closed {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	s := n.subs[table]
	if s == nil {
		s = &sub{ch: make(chan struct{}, 1)}
		n.subs[table] = s
		n.wg.Add(1)
		go n.subscribe(table, s.ch)
	}
	return s.ch
}

// Dropped 返回因队列满而丢弃的通知数。
func (n *Notifier) Dropped() int64 { return n.dropped.Load() }

// Close 停止后台 goroutine 与订阅。幂等；与 Subscribe 并发调用安全。
func (n *Notifier) Close() {
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		n.wg.Wait()
		return
	}
	n.closed = true
	n.mu.Unlock()

	n.cancel()
	n.wg.Wait()
}

// subscribe 为一张表起一个 Redis 订阅 goroutine，把消息合流到容量 1 的通道。
func (n *Notifier) subscribe(table string, ch chan struct{}) {
	defer n.wg.Done()
	ps := n.client.Subscribe(n.ctx, n.prefix+table)
	defer ps.Close()
	messages := ps.Channel()
	for {
		select {
		case <-n.ctx.Done():
			return
		case _, ok := <-messages:
			if !ok {
				return
			}
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
}

// dispatchLoop 串行消费 queue，按 minGap 合并同表的 PUBLISH。
func (n *Notifier) dispatchLoop() {
	defer n.wg.Done()
	for {
		select {
		case <-n.ctx.Done():
			return
		case table := <-n.queue:
			n.publish(table)
		}
	}
}

// publish 按 minGap 限速发布一次唤醒；失败只记日志，不影响正确性。
func (n *Notifier) publish(table string) {
	now := time.Now()
	n.mu.Lock()
	if last, ok := n.last[table]; ok && now.Sub(last) < n.minGap {
		n.mu.Unlock()
		return
	}
	n.last[table] = now
	n.mu.Unlock()

	ctx, cancel := context.WithTimeout(n.ctx, n.publishTimeout)
	defer cancel()
	if err := n.client.Publish(ctx, n.prefix+table, "1").Err(); err != nil {
		n.logWarn(table, err)
	}
}

// logWarn 按表独立的时间窗记一条发布失败日志：Redis 抖动时不能刷屏，
// 一张表的失败也不吞掉另一张表的日志。
func (n *Notifier) logWarn(table string, err error) {
	n.mu.Lock()
	if time.Since(n.loggedAt[table]) < n.warnWindow {
		n.mu.Unlock()
		return
	}
	n.loggedAt[table] = time.Now()
	n.mu.Unlock()
	n.logger.Warn("outbox: redis 唤醒发布失败（仅影响延迟）", "table", table, "error", err)
}

var _ notify.NotifySubscriber = (*Notifier)(nil)
