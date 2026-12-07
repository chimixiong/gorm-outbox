// Package write 是写侧：在调用方的事务里把消息写进 outbox 表。
package write

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/chimixiong/gorm-outbox/internal/store"
	outboxlog "github.com/chimixiong/gorm-outbox/outbox/log"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"gorm.io/gorm"
)

// Writer 把消息写进调用方的事务。它不持有连接、不 Begin/Commit、不认识任何业务表。
// 除构造期外只读，Insert、Requeue 可并发调用。
type Writer struct {
	// cfg 是已校验的写入配置；构造后调用方不应再修改它。
	cfg *Config
	// st 是 SQL 出口（插入行）；事务句柄由调用方在每次调用时传入。
	st *store.Store
	// logger 库内部日志实现，构造时取全局默认（默认 slog）。
	logger outboxlog.Logger
}

// NewWriter 创建写入器。cfg 会被补齐默认值并校验，nil 或非法配置返回 error；
// 构造后 Writer 直接持有该指针，调用方不得再修改。
func NewWriter(cfg *Config) (*Writer, error) {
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
		cfg:    cfg,
		st:     st,
		logger: outboxlog.DefaultLogger(),
	}
	w.logger.Info("outbox: 写入器就绪", "table", w.cfg.Table)

	return w, nil
}

// Migrate 创建本表或补齐缺失结构，可重复执行。ctx 不能为 nil。
//
// 调用 GORM AutoMigrate：不只补缺失列，也会按 Model 校正已有列的类型与长度，
// 大表上可能触发 ALTER TABLE 的锁或重建；升级前先在预发验证。
//
// AutoMigrate 不是并发安全的，本库不提供迁移锁；必须由发布任务、迁移 job 或
// 单实例启动路径调用，不能让每个实例都跑。
func (w *Writer) Migrate(ctx context.Context, db *gorm.DB) error {
	return w.st.Migrate(ctx, db)
}

// Requeue 把死信放回待投递：清 dead_at、attempts 与 last_error，scheduled_at 回到当前时间。
// ctx 不能为 nil。
//
// 只对 locked_until IS NULL 的死信行生效；带租约的死信说明仍有在途处理，会被拒绝。
// 返回实际重放的行数。payload 本身非法时不要重放，应由业务侧重写一条新消息。
func (w *Writer) Requeue(ctx context.Context, db *gorm.DB, ids ...int64) (int64, error) {
	return w.st.Requeue(ctx, db, ids)
}

// Insert 在 tx 里插入一条或多条消息。ctx 不能为 nil。
//
// tx 必须是进行中的事务句柄（空批次也一样）：nil、普通 db 与 Begin 失败的句柄都会被拒绝，
// 开启 PrepareStmt 的事务句柄同样接受。db.Connection 回调里拿到的是单连接而不是事务，
// 同样会被拒绝；事务请统一走 db.Transaction。原子性由调用方的事务边界保证。
// scheduled_at 由列默认值 CURRENT_TIMESTAMP(3) 生成；本方法不返回生成的 ID。
func (w *Writer) Insert(ctx context.Context, tx *gorm.DB, msgs ...*message.Message) error {
	// tx 的非 nil 与事务句柄检查统一交给 store.Insert 一处维护。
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
