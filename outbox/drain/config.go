package drain

import (
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/chimixiong/gorm-outbox/internal/store"
)

// Config 是投递侧的全部参数。零值字段由 Validate 补默认值。
type Config struct {
	// Table 是本实例负责投递的表名，必须形如 <name>_outbox。
	Table string

	// Route 是本实例负责的 route，必填；一个实例只认一个 route。
	Route string

	// Workers 是并发轮次数。0 表示默认 2；其他值必须在 [1, 100]。
	Workers int

	// BatchSize 是单轮领取上限。0 表示默认 200；其他值必须在 [1, 1000]。
	BatchSize int

	// IdleInterval 是未领满一批时的轮询间隔（含无积压）。0 表示默认 1s；其他值必须大于 0。
	// 满批且全部投递成功时不会等待，立即进入下一轮。
	IdleInterval time.Duration

	// ErrorInterval 是领取失败后的退避间隔。0 表示默认 1s；其他值必须大于 0。
	ErrorInterval time.Duration

	// MinRetryInterval 是领到满批但有失败时的最小间隔，避免毫秒级连打。
	// 0 表示默认 25ms；其他值必须大于 0。
	MinRetryInterval time.Duration

	// Lease 是领取后的独占时长。0 表示默认 60s；必须大于 PublishTimeout + WritebackTimeout。
	Lease time.Duration

	// PublishTimeout 是单批投递上界，通过 ctx 传给 Publisher。0 表示默认 30s；其他值必须大于 0。
	// 它是整批预算，不是单条消息预算。
	PublishTimeout time.Duration

	// WritebackTimeout 是单批写回上界。0 表示默认 10s；其他值必须大于 0。
	// 写回使用脱离 Run 取消的 ctx，停机时也会尝试把在途结果落库。
	WritebackTimeout time.Duration

	// MaxAttempts 是 Claim 总次数的上限（含首次投递）；达到上限的那次投递仍失败才进死信。
	// MaxAttempts=30 表示最多 30 次投递、29 次重试，不是 30 次重试。
	// 0 表示默认 30；其他值必须在 [1, 1000]。
	MaxAttempts int32

	// BackoffBase 是指数退避的起点。0 表示默认 1s；其他值必须至少 1ms，
	// 因为 scheduled_at 是 datetime(3)，更短的退避会与当前毫秒重合。
	BackoffBase time.Duration

	// BackoffMax 是指数退避的封顶。0 表示默认 30s；其他值必须大于等于 BackoffBase。
	// equal jitter 后实际等待落在 [d/2, d)。
	BackoffMax time.Duration

	// StoreLogInterval 是数据库错误日志的限流窗口。0 表示默认 10s，负数报错。
	StoreLogInterval time.Duration

	// PublishLogInterval 是投递失败逐条日志的限流窗口，按窗口采样。0 表示默认 10s，负数报错。
	// 每条失败都尝试记日志，频率完全由这个窗口控制。
	PublishLogInterval time.Duration
}

// Validate 补默认值并校验。默认值只在这里生效。
//
// NewDrainer 内部会再调一次，防止代码字面量构造绕过。
func (c *Config) Validate() error {
	if c.Workers == 0 {
		c.Workers = 2
	}
	if c.BatchSize == 0 {
		c.BatchSize = 200
	}
	if c.IdleInterval == 0 {
		c.IdleInterval = time.Second
	}
	if c.ErrorInterval == 0 {
		c.ErrorInterval = time.Second
	}
	if c.MinRetryInterval == 0 {
		c.MinRetryInterval = 25 * time.Millisecond
	}
	if c.Lease == 0 {
		c.Lease = 60 * time.Second
	}
	if c.PublishTimeout == 0 {
		c.PublishTimeout = 30 * time.Second
	}
	if c.WritebackTimeout == 0 {
		c.WritebackTimeout = 10 * time.Second
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 30
	}
	if c.BackoffBase == 0 {
		c.BackoffBase = time.Second
	}
	if c.BackoffMax == 0 {
		c.BackoffMax = 30 * time.Second
	}
	if c.StoreLogInterval == 0 {
		c.StoreLogInterval = 10 * time.Second
	}
	if c.PublishLogInterval == 0 {
		c.PublishLogInterval = 10 * time.Second
	}

	table := store.Config{Table: c.Table}
	if err := table.Validate(); err != nil {
		return err
	}
	if c.Route == "" {
		return errors.New("outbox: Config.Route 不能为空（一个 Drainer 只认一个 route）")
	}
	if utf8.RuneCountInString(c.Route) > store.ModelLimit.Route {
		return fmt.Errorf("outbox: Config.Route 超过 %d 字符: %d", store.ModelLimit.Route, utf8.RuneCountInString(c.Route))
	}
	if c.StoreLogInterval < 0 {
		return fmt.Errorf("outbox: Config.StoreLogInterval 不能为负，实际 %s", c.StoreLogInterval)
	}
	if c.PublishLogInterval < 0 {
		return fmt.Errorf("outbox: Config.PublishLogInterval 不能为负，实际 %s", c.PublishLogInterval)
	}
	if c.Workers < 1 || c.Workers > 100 {
		return fmt.Errorf("outbox: Config.Workers 必须在 [1, %d]，实际 %d", 100, c.Workers)
	}
	if c.BatchSize < 1 || c.BatchSize > 1000 {
		return fmt.Errorf("outbox: Config.BatchSize 必须在 [1, 1000]，实际 %d", c.BatchSize)
	}
	if c.IdleInterval <= 0 {
		return errors.New("outbox: Config.IdleInterval 必须 > 0")
	}
	if c.ErrorInterval <= 0 {
		return errors.New("outbox: Config.ErrorInterval 必须 > 0")
	}
	if c.MinRetryInterval <= 0 {
		return errors.New("outbox: Config.MinRetryInterval 必须 > 0")
	}
	if c.PublishTimeout <= 0 {
		return fmt.Errorf("outbox: Config.PublishTimeout 必须大于 0，实际 %s", c.PublishTimeout)
	}
	if c.WritebackTimeout <= 0 {
		return fmt.Errorf("outbox: Config.WritebackTimeout 必须大于 0，实际 %s", c.WritebackTimeout)
	}
	if c.Lease <= c.PublishTimeout+c.WritebackTimeout {
		return fmt.Errorf("outbox: Config.Lease (%s) 必须大于 PublishTimeout + WritebackTimeout (%s)",
			c.Lease, c.PublishTimeout+c.WritebackTimeout)
	}
	if c.MaxAttempts < 1 {
		return fmt.Errorf("outbox: Config.MaxAttempts 必须 >= 1，实际 %d", c.MaxAttempts)
	}
	if c.MaxAttempts > 1000 {
		return fmt.Errorf("outbox: Config.MaxAttempts 必须在 [1, 1000]，实际 %d", c.MaxAttempts)
	}
	if c.BackoffBase < time.Millisecond {
		return fmt.Errorf("outbox: Config.BackoffBase 不能小于 1ms（scheduled_at 是 datetime(3)），实际 %s", c.BackoffBase)
	}
	if c.BackoffMax < c.BackoffBase {
		return errors.New("outbox: Config.BackoffMax 必须 >= BackoffBase")
	}
	return nil
}

// planOpts 是 planSettle 需要的全部输入。
type planOpts struct {
	// MaxAttempts 是可重试失败进入死信前允许的最大 attempts。
	MaxAttempts int32
	// Base、Max 是退避起点与封顶。
	Base, Max time.Duration

	// Jitter 抖动函数，nil 表示使用默认的 equal jitter：d/2 到 d，含 d/2，不含 d。
	Jitter func(time.Duration) time.Duration
}

// planOpts 从 Config 生成 planSettle 所需的最小参数集。
func (c *Config) planOpts() *planOpts {
	return &planOpts{MaxAttempts: c.MaxAttempts, Base: c.BackoffBase, Max: c.BackoffMax}
}
