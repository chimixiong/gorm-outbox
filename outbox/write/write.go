// Package write 是写侧：在调用方的事务里把消息写进 outbox 表，可选写后唤醒。
package write

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/chimixiong/gorm-outbox/internal/store"
	outboxlog "github.com/chimixiong/gorm-outbox/outbox/log"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/notify"
	"gorm.io/gorm"
)

// Writer 把消息写进调用方的事务。它不持有连接、不 Begin/Commit、不认识任何业务表。
// 除构造期外只读，Insert、Notify、Requeue 可并发调用。
type Writer struct {
	// cfg 是已校验的写入配置；构造后调用方不应再修改它。
	cfg *Config
	// st 是 SQL 出口（插入行）；事务句柄由调用方在每次调用时传入。
	st *store.Store
	// notifier 可选的写后唤醒实现；nil 表示只写库、不通知。
	notifier notify.Notifier
	// logger 库内部日志实现，构造时取全局默认（默认 slog）。
	logger outboxlog.Logger
	// notifyLog Notify 失败日志的限流器，窗口由 Config.NotifyLogInterval 决定。
	notifyLog *outboxlog.Limiter
}

// WriterOption 配置 Writer。
type WriterOption func(*Writer)

// WithNotifier 开启写后通知。
func WithNotifier(n notify.Notifier) WriterOption {
	return func(w *Writer) { w.notifier = n }
}

// NewWriter 创建写入器。cfg 会被补齐默认值并校验，nil 或非法配置返回 error；
// 构造后 Writer 直接持有该指针，调用方不得再修改。opts 只用于依赖注入（WithNotifier）。
func NewWriter(cfg *Config, opts ...WriterOption) (*Writer, error) {
	if cfg == nil {
		return nil, errors.New("outbox: NewWriter 的 cfg 不能为 nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	st, err := store.NewStore(&store.Config{Table: cfg.Table})
	if err != nil {
		return nil, err
	}
	w := &Writer{
		cfg:       cfg,
		st:        st,
		logger:    outboxlog.DefaultLogger(),
		notifyLog: outboxlog.NewLimiter(cfg.NotifyLogInterval),
	}
	for _, opt := range opts {
		opt(w)
	}

	return w, nil
}

// Migrate 创建本表或补齐缺失结构，可重复执行。
//
// AutoMigrate 不是并发安全的，本库不提供迁移锁；必须由发布任务、迁移 job 或
// 单实例启动路径调用，不能让每个实例都跑。
func (w *Writer) Migrate(ctx context.Context, db *gorm.DB) error {
	return w.st.Migrate(ctx, db)
}

// Requeue 把死信放回待投递：清 dead_at、attempts 与 last_error，scheduled_at 回到当前时间。
//
// 只对 locked_until IS NULL 的死信行生效；带租约的死信说明仍有在途处理，会被拒绝。
// 返回实际重放的行数。payload 本身非法时不要重放，应由业务侧重写一条新消息。
func (w *Writer) Requeue(ctx context.Context, db *gorm.DB, ids ...int64) (int64, error) {
	n, err := w.st.Requeue(ctx, db, ids)
	if err != nil {
		return n, err
	}
	if n > 0 {
		w.Notify(ctx)
	}
	return n, nil
}

// Insert 在 tx 里插入一条或多条消息。
//
// tx 必须是进行中的事务句柄：nil 会被拒绝，但库不检查它是否真在事务里；传普通 db
// 不报错，只会写出幽灵消息，原子性由调用方保证。scheduled_at 由列默认值
// CURRENT_TIMESTAMP(3) 生成；本方法不返回生成的 ID。
func (w *Writer) Insert(ctx context.Context, tx *gorm.DB, msgs ...*message.Message) error {
	if len(msgs) == 0 {
		return nil
	}

	models := make([]store.Model, len(msgs))
	for i, msg := range msgs {
		if msg == nil {
			return errors.New("outbox: Insert 的 Message 不能为 nil")
		}
		m := *msg
		if err := w.validate(&m); err != nil {
			return err
		}
		models[i] = store.Model{
			Route:   m.Route,
			Payload: m.Payload,
			Headers: m.Headers,
		}
	}

	return w.st.Insert(ctx, tx, models)
}

// validate 校验单条消息的 Route、Payload 与 Headers 上限；不碰数据库。
func (w *Writer) validate(m *message.Message) error {
	if m.Route == "" {
		return errors.New("outbox: Message.Route 不能为空")
	}

	routeRuneCount := utf8.RuneCountInString(m.Route)
	if routeRuneCount > store.ModelLimit.Route {
		return fmt.Errorf("outbox: Message.Route 超过 %d 字符: %d", store.ModelLimit.Route, routeRuneCount)
	}

	payloadByteCount := len(m.Payload)
	if payloadByteCount == 0 {
		return errors.New("outbox: Message.Payload 不能为空")
	}
	if payloadByteCount > w.cfg.MaxPayload {
		return fmt.Errorf("outbox: Message.Payload 超过上限 %d 字节: %d", w.cfg.MaxPayload, payloadByteCount)
	}

	raw, err := json.Marshal(m.Headers)
	if err != nil {
		return fmt.Errorf("outbox: Message.Headers 序列化失败: %w", err)
	}
	headersByteCount := len(raw)
	if headersByteCount > store.ModelLimit.Headers {
		return fmt.Errorf("outbox: Message.Headers 超过上限 %d 字节: %d", store.ModelLimit.Headers, headersByteCount)
	}
	return nil
}

// Notify 宣告本表可能有新消息。仅在事务提交成功后调用。
//
// 失败不返回错误，只记限流日志：通知是加速器，丢了有轮询兜底。
func (w *Writer) Notify(ctx context.Context) {
	if w.notifier == nil {
		return
	}
	// 调用点往往在事务返回之后，请求 ctx 可能已被取消；通知丢了不影响正确性，但没理由主动丢。
	nctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Millisecond)
	defer cancel()

	if err := w.notifier.Notify(nctx, w.cfg.Table); err != nil {
		if w.notifyLog.Allow(time.Now()) {
			w.logger.Warn("outbox: 唤醒通知失败（仅影响延迟，不影响正确性）", "table", w.cfg.Table, "error", err)
		}
	}
}
