// Package drain 是投递侧：领取本表到期的消息，交给 publish.Publisher，按结果回写。
// 回写有三种结果：成功即删、可重试失败退避、永久失败或达上限进死信。
// 下游故障只影响投递延迟，不会让 Run 退出。
package drain

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/chimixiong/gorm-outbox/internal/store"
	outboxlog "github.com/chimixiong/gorm-outbox/outbox/log"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/notify"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"gorm.io/gorm"
)

// storeAPI 是 Drainer 依赖的最小 Store 能力；*store.Store 天然满足，测试注入 fake。
type storeAPI interface {
	Claim(ctx context.Context, db *gorm.DB, q *store.ClaimQuery) ([]*message.Message, error)
	Delete(ctx context.Context, db *gorm.DB, ids []int64) (int64, error)
	RetryLater(ctx context.Context, db *gorm.DB, attempts int32, id int64, delay time.Duration, cause error) error
	DeadLetter(ctx context.Context, db *gorm.DB, attempts int32, id int64, cause error) (int64, error)
}

// 编译期断言：*store.Store 必须满足 storeAPI。
var _ storeAPI = (*store.Store)(nil)

// Drainer 领取本表的消息、交给 Publisher、按结果写回。
// Run 阻塞，Close 幂等并停止 Run；Close 应在 Run 启动后调用。
type Drainer struct {
	// cfg 是 Validate 后的投递配置指针；构造后调用方不应再修改。
	cfg *Config
	// db 是 Drainer 持有的 GORM 连接池；Store 不持有连接，每次调用由 Drainer 传入。
	db *gorm.DB
	// st 是 Claim 与写回接口；生产为 *store.Store，单元测试注入 fake。
	st storeAPI
	// publisher 负责把消息交给最终下游。
	publisher publish.Publisher
	// logger 是库内部日志实现，构造时取全局默认（默认 slog）。
	logger outboxlog.Logger
	// subscriber 是可选唤醒订阅；nil 表示纯轮询。
	subscriber notify.Subscriber

	// mu 保护 Run/Close 的启动与取消状态。
	mu sync.Mutex
	// started 标记 Run 是否已调用（只允许一次）。
	started bool
	// cancel 用于停止 Run。
	cancel context.CancelFunc
	// wg 等待所有后台 goroutine 退出（workers/fanout）。
	wg sync.WaitGroup
	// ready 在 Run 注册完所有 goroutine 后关闭，避免 Close 的 Wait 与 Add 并发。
	ready chan struct{}
	// wakeChs 是每个 worker 的唤醒通道，容量为 1，突发自然合并。
	wakeChs []chan struct{}

	// storeLog 是数据库错误日志的限流器，窗口由 Config.StoreLogInterval 决定。
	storeLog *outboxlog.Limiter
	// publishLog 是投递失败逐条日志的限流器，窗口由 Config.PublishLogInterval 决定。
	publishLog *outboxlog.Limiter
}

// DrainerOption 配置 Drainer。
type DrainerOption func(*Drainer)

// WithSubscriber 注入唤醒订阅；不注入时只轮询。
func WithSubscriber(s notify.Subscriber) DrainerOption {
	return func(d *Drainer) { d.subscriber = s }
}

// NewDrainer 创建投递器。cfg、db、publisher 必须非 nil；cfg 会被补齐默认值并校验。
// 投递器按 Config.Table 自行绑定 SQL 层。
func NewDrainer(cfg *Config, db *gorm.DB, publisher publish.Publisher, opts ...DrainerOption) (*Drainer, error) {
	if cfg == nil {
		return nil, errors.New("outbox: NewDrainer 的 cfg 不能为 nil")
	}
	if db == nil {
		return nil, errors.New("outbox: NewDrainer 的 db 不能为 nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	st, err := store.NewStore(&store.Config{Table: cfg.Table})
	if err != nil {
		return nil, err
	}
	return newDrainer(cfg, db, st, publisher, opts...)
}

// newDrainer 是测试缝：允许注入 fake 的 storeAPI，NewDrainer 建好 Store 后转调它。
func newDrainer(cfg *Config, db *gorm.DB, st storeAPI, publisher publish.Publisher, opts ...DrainerOption) (*Drainer, error) {
	if cfg == nil {
		return nil, errors.New("outbox: Drainer 的 cfg 不能为 nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	if st == nil {
		return nil, errors.New("outbox: Drainer 的 store 不能为 nil")
	}
	if publisher == nil {
		return nil, errors.New("outbox: Drainer 的 publisher 不能为 nil")
	}

	d := &Drainer{
		cfg:        cfg,
		db:         db,
		st:         st,
		publisher:  publisher,
		logger:     outboxlog.DefaultLogger(),
		storeLog:   outboxlog.NewLimiter(cfg.StoreLogInterval),
		publishLog: outboxlog.NewLimiter(cfg.PublishLogInterval),
		ready:      make(chan struct{}),
	}
	for _, opt := range opts {
		opt(d)
	}
	return d, nil
}

// Run 阻塞投递，直到 ctx 结束。
//
// 返回值语义：
//   - 父 ctx 结束，返回 ctx.Err()；
//   - Close 主动停机，返回 context.Canceled；
//   - 其余情况一律不返回：下游故障不会让 Run 退出。
//
// Run 只能调用一次；返回后请调用 Close。
func (d *Drainer) Run(ctx context.Context) error {
	d.mu.Lock()
	if d.started {
		d.mu.Unlock()
		return errors.New("outbox: Drainer.Run 只能调用一次")
	}
	d.started = true
	runCtx, cancel := context.WithCancel(ctx)
	d.cancel = cancel
	d.mu.Unlock()
	defer cancel()

	notify := "off"
	if d.subscriber != nil {
		notify = "on"
	}
	d.logger.Info("outbox: 投递器启动",
		"table", d.cfg.Table, "route", d.cfg.Route, "workers", d.cfg.Workers,
		"batch", d.cfg.BatchSize, "idle_interval", d.cfg.IdleInterval, "notify", notify)

	// 通知订阅
	if d.subscriber != nil {
		if src := d.subscriber.Subscribe(d.cfg.Table); src != nil {
			d.wakeChs = make([]chan struct{}, d.cfg.Workers)
			for i := range d.wakeChs {
				d.wakeChs[i] = make(chan struct{}, 1)
			}
			d.wg.Add(1)
			go d.fanout(runCtx, src)
		}
	}

	for id := range d.cfg.Workers {
		d.wg.Add(1)
		go d.loop(runCtx, id)
	}
	close(d.ready)

	d.wg.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	return runCtx.Err()
}

// Close 停止投递并等待在途轮次结束。幂等；Run 未启动时是空操作，建议在 Run 启动后调用。
//
// 不做停机前强制排空：未写回结果的行仍持有租约，过期后会被下一个进程领走。
func (d *Drainer) Close(ctx context.Context) error {
	d.mu.Lock()
	started, cancel, ready := d.started, d.cancel, d.ready
	d.mu.Unlock()

	// Run 未启动
	if !started || cancel == nil {
		return nil
	}

	// Run 已启动
	cancel()

	// 等 Run 把全部 goroutine 注册进 WaitGroup，避免 Add 与 Wait 并发。
	select {
	case <-ready:
	case <-ctx.Done():
		return ctx.Err()
	}

	// 等待所有 goroutine 结束
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RunOnce 跑一轮并返回领取条数。使用 Config.Route。用于测试，以及手动排空的运维脚本。
// 它不参与 Close 的等待；建议在 Run 未启动或已停止时调用，避免停机后仍在写库。
func (d *Drainer) RunOnce(ctx context.Context) (int, error) {
	return d.RunOnceRoute(ctx, d.cfg.Route)
}

// RunOnceRoute 跑一轮并返回领取条数，route 覆盖 Config.Route。
// route 为空表示本表所有 route，用于一次性排空或补投；其余行为与 RunOnce 相同。
func (d *Drainer) RunOnceRoute(ctx context.Context, route string) (int, error) {
	n, _, err := d.dispatchOnce(ctx, 0, route)
	return n, err
}

// loop 是单个 worker 的主循环：领取、投递、写回，再按本轮结果决定睡多久或立刻再来。
func (d *Drainer) loop(ctx context.Context, id int) {
	defer d.wg.Done()

	for {
		if ctx.Err() != nil {
			return
		}

		n, sent, err := d.dispatchOnce(ctx, id, d.cfg.Route)
		switch {
		case err != nil && ctx.Err() == nil:
			d.logStoreError(id, err)
			if !d.sleepOrWake(ctx, d.cfg.ErrorInterval, id) {
				return
			}
			continue

		case n >= d.cfg.BatchSize && sent == n:
			// 领到满批且这一轮真的投出去了：立刻再来一轮，不睡。
			continue

		case n >= d.cfg.BatchSize:
			// 满批但至少有失败：失败行已退避，睡一小会儿，避免毫秒级连打。
			if !d.sleepOrWake(ctx, d.cfg.MinRetryInterval, id) {
				return
			}
			continue
		}

		if !d.sleepOrWake(ctx, d.cfg.IdleInterval, id) {
			return
		}
	}
}

// sleepOrWake 睡 dur，或被唤醒立即返回。返回 false 表示 ctx 已取消。
func (d *Drainer) sleepOrWake(ctx context.Context, dur time.Duration, id int) bool {
	timer := time.NewTimer(dur)
	defer timer.Stop()

	if id >= 0 && id < len(d.wakeChs) {
		select {
		case <-ctx.Done():
			return false
		case <-timer.C:
			return true
		case <-d.wakeChs[id]:
			return true
		}
	}
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// fanout 把唤醒源扇出到每个 worker 的独立通道（容量为 1，突发自然合并）。
func (d *Drainer) fanout(ctx context.Context, src <-chan struct{}) {
	defer d.wg.Done()
	for {
		select {
		case <-ctx.Done():
			return
		case _, ok := <-src:
			if !ok {
				return
			}
			for _, ch := range d.wakeChs {
				select {
				case ch <- struct{}{}:
				default:
				}
			}
		}
	}
}

// logStoreError 按 Config.StoreLogInterval 限流记一条数据库错误日志。
func (d *Drainer) logStoreError(workerID int, err error) {
	if d.storeLog.Allow(time.Now()) {
		d.logger.Error("outbox: 数据库操作失败（本轮放弃，稍后重试）", "table", d.cfg.Table, "worker", workerID, "error", err)
	}
}

// logPublishFailure 记一条消息的投递失败日志：每条失败都到这里，按 Config.PublishLogInterval 采样。
func (d *Drainer) logPublishFailure(msg *message.Message, err error) {
	if !d.publishLog.Allow(time.Now()) {
		return
	}
	d.logger.Warn("outbox: 消息投递失败", "table", d.cfg.Table, "id", msg.ID, "route", msg.Route, "attempts", msg.Attempts, "error", err)
}
