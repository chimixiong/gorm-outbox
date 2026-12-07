package store

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Store 是单张 <name>_outbox 表的唯一 SQL 出入口（表名在构造时校验，之后只做拼接，无注入面）。
// 它不持有连接，也不持有策略：只提供原语，退避与死信规则在 drain 的 planSettle。
type Store struct {
	// table 绑定的 <name>_outbox 表名（NewStore 时已过白名单校验）。
	table string
	// quoted 加过 MySQL 反引号的表名，所有 SQL 拼接都使用它。
	quoted string
}

// NewStore 绑定一张表。Store 不持有连接，db 由调用方（Writer 或 Drainer）在每次调用时传入。
func NewStore(cfg *Config) (*Store, error) {
	if cfg == nil {
		return nil, errors.New("outbox: NewStore 的 cfg 不能为 nil")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Store{
		table:  cfg.Table,
		quoted: quoteIdent(cfg.Table),
	}, nil
}

// Insert 在调用方的事务里批量插入消息行，返回 error 由调用方决定提交还是回滚。
//
// tx 必须是进行中的事务句柄：nil、普通 db、Begin 失败的句柄与无 Statement 的句柄都会被拒绝，
// 空批次也不放宽。tx.Error 非 nil（典型是 db.Begin() 失败）时直接返回该错误：它只说明
// 句柄已带错，不保证事务本身还能继续使用。
// 检查依据是 ConnPool 是否实现 gorm.TxCommitter，兼容 *sql.Tx 与开启 PrepareStmt 的
// *gorm.PreparedStmtTX；包在接口里的 nil 指针也拒绝，否则 Create 会 panic 而不是返回 error。
// scheduled_at 由列默认值 CURRENT_TIMESTAMP(3) 生成。本层只做 SQL 与事务句柄检查，
// 不校验消息内容；Route/Payload/Headers 的合法性在 write 侧。
func (s *Store) Insert(ctx context.Context, tx *gorm.DB, models []Model) error {
	if tx == nil {
		return errors.New("outbox: Insert 的 tx 不能为 nil")
	}
	if tx.Statement == nil {
		return errors.New("outbox: Insert 的 tx 不是有效的 GORM 句柄")
	}
	if tx.Error != nil {
		return fmt.Errorf("outbox: Insert 的 tx 已出错: %w", tx.Error)
	}
	cp, ok := tx.Statement.ConnPool.(gorm.TxCommitter)
	if !ok || isNilCommitter(cp) {
		return errors.New("outbox: Insert 的 tx 必须是事务句柄（请传 db.Transaction 回调里的 tx）")
	}
	if len(models) == 0 {
		return nil
	}
	return tx.WithContext(ctx).Table(s.quoted).
		Omit(ModelColumn.ScheduledAt).
		Create(&models).Error
}

// isNilCommitter 判断事务句柄是不是包在接口里的 nil 指针。Begin 失败会设置 tx.Error，
// 已由 Insert 先行拦截；这里只防御调用方手工传入的 typed-nil 指针（如 (*sql.Tx)(nil)
// 或 (*gorm.PreparedStmtTX)(nil)），类型断言能过，但后续执行 SQL 会 panic。
// 判定方式与 GORM 的 Commit/Rollback 一致。
func isNilCommitter(cp gorm.TxCommitter) bool {
	v := reflect.ValueOf(cp)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Map, reflect.Pointer, reflect.UnsafePointer:
		return v.IsNil()
	default:
		return false
	}
}

// ClaimQuery 是 Claim 的输入。
type ClaimQuery struct {
	// Route 为空表示本表所有 route；Drainer 总是传 Config.Route，不会留空。
	// Claim 不是只读查询：它会打租约并把 attempts 加 1，绝不能拿来做巡检。
	Route string
	// Limit 是单次领取的最大行数，必须大于 0；Drainer 侧使用 Config.BatchSize。
	Limit int
	// Lease 是领取后的独占时长，必须大于 0；Drainer 还要求它大于 PublishTimeout + WritebackTimeout。
	Lease time.Duration
}

// Claim 领取一批待投递消息：一个短事务里选行并打租约，然后立刻提交。
//
// 领取顺序未定义：通常随 idx_outbox_claim 的索引序（近似先到期先领），但那是优化器计划，
// 不是承诺；小表、计划变化或多实例并发时都无顺序保证。
// 不要加 ORDER BY：实测 MySQL 8.4 下 ORDER BY scheduled_at 会触发 filesort，
// 使 FOR UPDATE SKIP LOCKED 锁住全部匹配行而不是读满 LIMIT 即停，破坏多实例协作。
// 需要顺序时在消费端用 Message.ID 重组。
//
// 副作用：attempts 在领取时自增（崩溃也计数），返回的 Message.Attempts 已含本次，
// 同时作为写回的 fencing token。
//
// headers 由 GORM serializer 反序列化。这里假定表只由本库写入；用户改表导致的
// 非预期结构会直接返回错误，由用户处理。
func (s *Store) Claim(ctx context.Context, db *gorm.DB, q *ClaimQuery) ([]*message.Message, error) {
	if db == nil {
		return nil, errors.New("outbox: Claim 的 db 不能为 nil")
	}
	if q == nil {
		return nil, errors.New("outbox: ClaimQuery 不能为 nil")
	}
	if q.Limit <= 0 {
		return nil, errors.New("outbox: ClaimQuery.Limit 必须 > 0")
	}
	if q.Lease <= 0 {
		return nil, errors.New("outbox: ClaimQuery.Lease 必须 > 0")
	}

	var out []*message.Message
	err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		query := tx.Table(s.quoted).
			Where(clause.Eq{Column: clause.Column{Name: ModelColumn.DeadAt}, Value: nil}).
			Where(clause.Lte{Column: clause.Column{Name: ModelColumn.ScheduledAt}, Value: clause.Expr{SQL: "NOW(3)"}}).
			Where(clause.Or(
				clause.Eq{Column: clause.Column{Name: ModelColumn.LockedUntil}, Value: nil},
				clause.Lt{Column: clause.Column{Name: ModelColumn.LockedUntil}, Value: clause.Expr{SQL: "NOW(3)"}},
			))
		if q.Route != "" {
			query = query.Where(clause.Eq{Column: clause.Column{Name: ModelColumn.Route}, Value: q.Route})
		}

		var rows []Model
		if err := query.Clauses(clause.Locking{
			Strength: clause.LockingStrengthUpdate,
			Options:  clause.LockingOptionsSkipLocked,
		}).
			Limit(q.Limit).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}

		ids := make([]int64, len(rows))
		for i := range rows {
			ids[i] = rows[i].ID
		}
		if err := tx.Table(s.quoted).Where(idIn(ids)).Updates(map[string]any{
			ModelColumn.Attempts:    gorm.Expr(ModelColumn.Attempts + " + 1"),
			ModelColumn.LockedUntil: gorm.Expr(shiftTimeSQL, durationMicros(q.Lease)),
			ModelColumn.UpdatedAt:   gorm.Expr("NOW(3)"),
		}).Error; err != nil {
			return err
		}

		out = make([]*message.Message, len(rows))
		for i := range rows {
			r := &rows[i]
			out[i] = &message.Message{
				ID:       r.ID,
				Route:    r.Route,
				Payload:  r.Payload,
				Headers:  r.Headers,
				Attempts: r.Attempts + 1,
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Delete 删除已成功投递的行，返回影响行数。
// 不加 attempts 栅栏：删除是幂等的，重复执行无副作用。
func (s *Store) Delete(ctx context.Context, db *gorm.DB, ids []int64) (int64, error) {
	if db == nil {
		return 0, errors.New("outbox: Delete 的 db 不能为 nil")
	}
	if len(ids) == 0 {
		return 0, nil
	}
	res := db.WithContext(ctx).Table(s.quoted).Where(idIn(ids)).Delete(&Model{})
	return res.RowsAffected, res.Error
}

// RetryLater 对单条消息清租约并把 scheduled_at 推到 NOW(3) 加 delay。
//
// fencing：UPDATE 带 attempts 相等条件。租约被抢占后 attempts 已被新领取者加 1，
// 过期的写回自然 0 行生效。cause 写进 last_error，超长由本层按字符截断。
func (s *Store) RetryLater(ctx context.Context, db *gorm.DB, attempts int32, id int64, delay time.Duration, cause error) error {
	if db == nil {
		return errors.New("outbox: RetryLater 的 db 不能为 nil")
	}
	return db.WithContext(ctx).Table(s.quoted).
		Where(clause.Eq{Column: clause.Column{Name: ModelColumn.ID}, Value: id}).
		Where(clause.Eq{Column: clause.Column{Name: ModelColumn.Attempts}, Value: attempts}).
		Updates(map[string]any{
			ModelColumn.LockedUntil: nil,
			ModelColumn.ScheduledAt: gorm.Expr(shiftTimeSQL, durationMicros(delay)),
			ModelColumn.LastError:   errText(cause),
			ModelColumn.UpdatedAt:   gorm.Expr("NOW(3)"),
		}).Error
}

// DeadLetter 对单条消息标记死信：清租约、写 dead_at，并把 scheduled_at 推到 100 年后。
// 同样带 attempts 相等条件作为栅栏；返回受影响行数，0 表示栅栏未命中或行不存在。
// cause 写进 last_error，超长由本层按字符截断。
func (s *Store) DeadLetter(ctx context.Context, db *gorm.DB, attempts int32, id int64, cause error) (int64, error) {
	if db == nil {
		return 0, errors.New("outbox: DeadLetter 的 db 不能为 nil")
	}
	res := db.WithContext(ctx).Table(s.quoted).
		Where(clause.Eq{Column: clause.Column{Name: ModelColumn.ID}, Value: id}).
		Where(clause.Eq{Column: clause.Column{Name: ModelColumn.Attempts}, Value: attempts}).
		Updates(map[string]any{
			ModelColumn.LockedUntil: nil,
			ModelColumn.DeadAt:      gorm.Expr("NOW(3)"),
			ModelColumn.ScheduledAt: gorm.Expr("DATE_ADD(NOW(3), INTERVAL 100 YEAR)"),
			ModelColumn.LastError:   errText(cause),
			ModelColumn.UpdatedAt:   gorm.Expr("NOW(3)"),
		})
	return res.RowsAffected, res.Error
}

// Requeue 把死信放回待投递：清 dead_at、attempts、last_error，把 scheduled_at 拉回 NOW(3)。
// 只对 locked_until IS NULL 的死信行生效；非 NULL 说明数据异常或仍有在途处理，拒绝重放。
func (s *Store) Requeue(ctx context.Context, db *gorm.DB, ids []int64) (int64, error) {
	if db == nil {
		return 0, errors.New("outbox: Requeue 的 db 不能为 nil")
	}
	if len(ids) == 0 {
		return 0, nil
	}
	res := db.WithContext(ctx).Table(s.quoted).
		Where(idIn(ids)).
		Where(clause.Neq{Column: clause.Column{Name: ModelColumn.DeadAt}, Value: nil}).
		Where(clause.Eq{Column: clause.Column{Name: ModelColumn.LockedUntil}, Value: nil}).
		Updates(map[string]any{
			ModelColumn.DeadAt:      nil,
			ModelColumn.Attempts:    0,
			ModelColumn.ScheduledAt: gorm.Expr("NOW(3)"),
			ModelColumn.LockedUntil: nil,
			ModelColumn.LastError:   nil,
			ModelColumn.UpdatedAt:   gorm.Expr("NOW(3)"),
		})
	return res.RowsAffected, res.Error
}

// idIn 生成 id IN 条件。clause.IN 对单值退化为等值条件，对空切片生成恒假条件；
// 语义比 clause.Eq 传入切片更明确，后者依赖类型分支做 IN 展开。
func idIn(ids []int64) clause.Expression {
	values := make([]any, len(ids))
	for i, id := range ids {
		values[i] = id
	}
	return clause.IN{Column: clause.Column{Name: ModelColumn.ID}, Values: values}
}

// durationMicros 返回至少 1 微秒，避免极短间隔退化为 0 而变成立即重试。
func durationMicros(d time.Duration) int64 {
	n := d.Microseconds()
	if n < 1 {
		return 1
	}
	return n
}

// errText 把错误转成 last_error 的内容，按字符截断到 ModelLimit.LastError。
// 所有写 last_error 的 SQL 都走它，调用方不需要自己处理截断。
func errText(err error) string {
	if err == nil {
		return ""
	}
	return truncateRunes(err.Error(), ModelLimit.LastError)
}

// truncateRunes 按字符截断字符串，避免切断多字节字符。
func truncateRunes(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

// shiftTimeSQL 是当前时刻加 ? 微秒的 SQL 表达式，参数单位固定为微秒。
const shiftTimeSQL = "DATE_ADD(NOW(3), INTERVAL ? MICROSECOND)"

// quoteIdent 给标识符加 MySQL 反引号。表名已过白名单校验。
func quoteIdent(ident string) string {
	return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
}
