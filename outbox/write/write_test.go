package write

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/chimixiong/gorm-outbox/internal/store"
	"github.com/chimixiong/gorm-outbox/internal/testdb"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"gorm.io/gorm"
)

// setupTable 按测试名建一张独立 outbox 表，测试结束后删除。
func setupTable(t *testing.T) (*gorm.DB, string) {
	t.Helper()
	db := testdb.Open(t)
	var b strings.Builder
	for _, r := range strings.ToLower(t.Name()) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	name := b.String()
	if len(name) > 40 {
		name = name[:40]
	}
	table := "w_" + name + "_outbox"
	_ = db.Migrator().DropTable(table)
	t.Cleanup(func() { _ = db.Migrator().DropTable(table) })
	migrateTable(t, db, table)
	return db, table
}

// migrateTable 用 Store 的 Migrate 建表：测试只关心表存在，不关心迁移细节。
func migrateTable(t *testing.T, db *gorm.DB, table string) {
	t.Helper()
	s, err := store.NewStore(&store.Config{Table: table})
	if err != nil {
		t.Fatalf("NewStore(%q): %v", table, err)
	}
	if err := s.Migrate(context.Background(), db); err != nil {
		t.Fatalf("Migrate %q: %v", table, err)
	}
}

// countRows 统计满足条件的行数，查询失败直接让测试失败。
func countRows(t *testing.T, db *gorm.DB, table, where string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := db.Table(table).Where(where, args...).Count(&n).Error; err != nil {
		t.Fatalf("count: %v", err)
	}
	return n
}

// newTestWriter 用给定表名构造 Writer，便于注入测试选项。
func newTestWriter(table string, opts ...WriterOption) (*Writer, error) {
	return NewWriter(&Config{Table: table}, opts...)
}

var errTestNotifier = errors.New("notifier failed")

// captureNotifier 记录 Notify 调用次数、ctx 状态与截止时间，并可在调用时返回固定错误。
type captureNotifier struct {
	calls       int
	table       string
	errAtCall   error
	deadline    time.Time
	hasDeadline bool
	err         error
}

func (c *captureNotifier) Notify(ctx context.Context, table string) error {
	c.calls++
	c.table = table
	c.errAtCall = ctx.Err()
	c.deadline, c.hasDeadline = ctx.Deadline()
	return c.err
}

// TestNewWriter 验证默认字段、默认 logger/limiter 和非法表名拒绝。
func TestNewWriter(t *testing.T) {
	w, err := newTestWriter("orders_outbox")
	if err != nil {
		t.Fatal(err)
	}
	if w.cfg.Table != "orders_outbox" {
		t.Fatalf("table = %q", w.cfg.Table)
	}
	if w.cfg.MaxPayload != store.ModelLimit.Payload {
		t.Fatalf("maxPayload = %d, want %d", w.cfg.MaxPayload, store.ModelLimit.Payload)
	}
	if w.notifier != nil {
		t.Fatal("默认不应有 notifier")
	}
	if w.logger == nil || w.notifyLog == nil {
		t.Fatal("默认 logger/limiter 不应为 nil")
	}

	for _, table := range []string{"", "Orders_outbox", "orders", "_outbox"} {
		if _, err := newTestWriter(table); err == nil {
			t.Errorf("newTestWriter(%q) 应报错", table)
		}
	}
}

// TestNewWriterNilConfig 验证 nil 配置直接报错。
func TestNewWriterNilConfig(t *testing.T) {
	if _, err := NewWriter(nil); err == nil {
		t.Fatal("nil cfg 应报错")
	}
}

// TestWriterOptions 验证普通配置走 Config，依赖注入走 option。
func TestWriterOptions(t *testing.T) {
	n := &captureNotifier{}
	w, err := NewWriter(&Config{
		Table:      "orders_outbox",
		MaxPayload: 1024,
	}, WithNotifier(n))
	if err != nil {
		t.Fatal(err)
	}
	if w.cfg.MaxPayload != 1024 {
		t.Fatalf("maxPayload = %d", w.cfg.MaxPayload)
	}
	if w.notifier != n {
		t.Fatal("WithNotifier 未生效")
	}
}

// TestConfigDefaultsAndValidation 验证默认值与非法配置。
func TestConfigDefaultsAndValidation(t *testing.T) {
	cfg := Config{Table: "orders_outbox"}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.MaxPayload != store.ModelLimit.Payload {
		t.Fatalf("MaxPayload = %d, want %d", cfg.MaxPayload, store.ModelLimit.Payload)
	}
	if cfg.NotifyLogInterval != 10*time.Second {
		t.Fatalf("NotifyLogInterval = %s", cfg.NotifyLogInterval)
	}

	for _, cfg := range []Config{
		{Table: "orders_outbox", MaxPayload: -1},
		{Table: "orders_outbox", MaxPayload: store.ModelLimit.Payload + 1},
		{Table: "orders_outbox", NotifyLogInterval: -1},
		{Table: "bad"},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("非法配置应报错: %+v", cfg)
		}
	}
}

// fakeTx 返回只用于触发校验、不会真正执行 SQL 的句柄。
func fakeTx() *gorm.DB {
	// 仅用于让 Insert 在消息校验阶段提前返回；任何真正的 Create 都会在 nil *sql.Tx 上 panic。
	var tx *sql.Tx
	return &gorm.DB{Statement: &gorm.Statement{ConnPool: tx}}
}

// TestWriterInsertEmptyMessages 验证空消息直接返回 nil，不访问数据库。
func TestWriterInsertEmptyMessages(t *testing.T) {
	w, err := newTestWriter("orders_outbox")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Insert(context.Background(), fakeTx()); err != nil {
		t.Fatalf("空消息应直接返回 nil: %v", err)
	}
}

// TestWriterInsertNilMessage 验证 nil Message 在写库前报错。
func TestWriterInsertNilMessage(t *testing.T) {
	w, err := newTestWriter("orders_outbox")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Insert(context.Background(), fakeTx(), nil); err == nil {
		t.Fatal("nil Message 应报错")
	}
}

// TestWriterInsertValidatesAllBeforeWrite 验证批量 Insert 先校验全部消息，任一非法时不碰数据库。
func TestWriterInsertValidatesAllBeforeWrite(t *testing.T) {
	w, err := NewWriter(&Config{Table: "orders_outbox"})
	if err != nil {
		t.Fatal(err)
	}
	valid := message.NewMessage([]byte("x"), message.WithRoute("r"))
	// fakeTx 的 ConnPool 为 nil，一旦执行 SQL 会 panic；非法批次必须在写库前返回。
	if err := w.Insert(context.Background(), fakeTx(), valid, nil); err == nil {
		t.Fatal("包含 nil Message 的批次应报错")
	}
}

// TestWriterMessageValidation 验证 route、payload、headers 的校验和边界。
func TestWriterMessageValidation(t *testing.T) {
	w, err := NewWriter(&Config{Table: "orders_outbox", MaxPayload: 4})
	if err != nil {
		t.Fatal(err)
	}
	maxWriter, err := NewWriter(&Config{Table: "orders_outbox"})
	if err != nil {
		t.Fatal(err)
	}
	if err := maxWriter.validate(message.NewMessage(make([]byte, store.ModelLimit.Payload), message.WithRoute("r"))); err != nil {
		t.Fatalf("默认上限边界不应报错: %v", err)
	}
	if err := maxWriter.validate(message.NewMessage(make([]byte, store.ModelLimit.Payload+1), message.WithRoute("r"))); err == nil {
		t.Fatal("超过默认上限应报错")
	}
	cases := []struct {
		name string
		msg  *message.Message
	}{
		{"route empty", message.NewMessage([]byte("x"))},
		{"route too long", message.NewMessage([]byte("x"), message.WithRoute(strings.Repeat("r", 129)))},
		{"payload empty", message.NewMessage(nil, message.WithRoute("r"))},
		{"payload too big", message.NewMessage([]byte("12345"), message.WithRoute("r"))},
		{"headers too big", message.NewMessage([]byte("x"), message.WithRoute("r"), message.WithHeader("k", strings.Repeat("v", store.ModelLimit.Headers)))},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := w.validate(c.msg); err == nil {
				t.Fatalf("validate(%+v) 应报错", c.msg)
			}
			// Insert 也必须在真正写库前返回同一个校验错误。
			if err := w.Insert(context.Background(), fakeTx(), c.msg); err == nil {
				t.Fatalf("Insert(%s) 应报错", c.name)
			}
		})
	}

	// 边界值本身应通过校验。
	ok := []*message.Message{
		message.NewMessage([]byte("1234"), message.WithRoute("r")),
		message.NewMessage([]byte("x"), message.WithRoute(strings.Repeat("r", store.ModelLimit.Route))),
	}
	for _, msg := range ok {
		if err := w.validate(msg); err != nil {
			t.Errorf("边界消息不应报错: %+v: %v", msg, err)
		}
	}
}

// TestWriterPayloadAtBlobLimit 是集成测试：真实 MySQL 上验证 BLOB 上限内可以落库。
func TestWriterPayloadAtBlobLimit(t *testing.T) {
	db, table := setupTable(t)
	w, err := newTestWriter(table)
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, store.ModelLimit.Payload)
	for i := range payload {
		payload[i] = 'x'
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		return w.Insert(context.Background(), tx, message.NewMessage(payload, message.WithRoute("r")))
	})
	if err != nil {
		t.Fatalf("插入 %d 字节 payload 失败: %v", len(payload), err)
	}
	if n := countRows(t, db, table, "1 = 1"); n != 1 {
		t.Fatalf("落库行数 = %d, want 1", n)
	}
}

// TestWriterNotify 验证通知使用独立超时并去掉父 ctx 的取消。
func TestWriterNotify(t *testing.T) {
	n := &captureNotifier{}
	w, err := newTestWriter("orders_outbox", WithNotifier(n))
	if err != nil {
		t.Fatal(err)
	}
	parent, cancel := context.WithCancel(context.Background())
	cancel() // 父 ctx 已取消；Notify 应使用 WithoutCancel 和 100ms 超时

	w.Notify(parent)

	if n.calls != 1 || n.table != "orders_outbox" {
		t.Fatalf("Notify 调用 = %d, table = %q", n.calls, n.table)
	}
	if n.errAtCall != nil {
		t.Fatalf("Notify 应脱掉父 ctx 的取消: %v", n.errAtCall)
	}
	if !n.hasDeadline {
		t.Fatal("Notify 应设置超时")
	}
	if remaining := time.Until(n.deadline); remaining <= 0 || remaining > 120*time.Millisecond {
		t.Fatalf("超时剩余 = %v, want ~100ms", remaining)
	}
}

// TestWriterNotifyNilNotifier 验证未配置 notifier 时 Notify 是空操作。
func TestWriterNotifyNilNotifier(t *testing.T) {
	w, err := newTestWriter("orders_outbox")
	if err != nil {
		t.Fatal(err)
	}
	w.Notify(context.Background()) // 不应 panic
}

// TestWriterNotifyFailureIsSilent 验证通知失败不影响调用方。
func TestWriterNotifyFailureIsSilent(t *testing.T) {
	n := &captureNotifier{err: errTestNotifier}
	w, err := newTestWriter("orders_outbox", WithNotifier(n))
	if err != nil {
		t.Fatal(err)
	}
	w.Notify(context.Background()) // 失败只记日志，不 panic、不影响调用方
	if n.calls != 1 {
		t.Fatalf("calls = %d", n.calls)
	}
}

// captureLogger 记录 Warn 日志，用于断言通知失败日志的限流。
type captureLogger struct{ warns []string }

func (l *captureLogger) Debug(string, ...any) {}
func (l *captureLogger) Info(string, ...any)  {}
func (l *captureLogger) Error(string, ...any) {}
func (l *captureLogger) Warn(msg string, _ ...any) {
	l.warns = append(l.warns, msg)
}

// TestWriterNotifyLogRateLimit 验证通知失败日志按 NotifyLogInterval 限流。
func TestWriterNotifyLogRateLimit(t *testing.T) {
	n := &captureNotifier{err: errTestNotifier}
	w, err := NewWriter(&Config{Table: "orders_outbox", NotifyLogInterval: time.Hour}, WithNotifier(n))
	if err != nil {
		t.Fatal(err)
	}
	logger := &captureLogger{}
	w.logger = logger

	w.Notify(context.Background())
	w.Notify(context.Background())

	if n.calls != 2 {
		t.Fatalf("Notify 调用 = %d, want 2", n.calls)
	}
	if len(logger.warns) != 1 {
		t.Fatalf("失败日志条数 = %d, want 1（按 NotifyLogInterval 限流）", len(logger.warns))
	}
}

// TestWriterInsert 是集成测试：真实 MySQL 上验证事务提交/回滚、校验失败不落行，以及 scheduled_at 由 DB 默认值生成。
func TestWriterInsert(t *testing.T) {
	db, table := setupTable(t)
	w, err := newTestWriter(table)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if err := db.Transaction(func(tx *gorm.DB) error {
		return w.Insert(ctx, tx, message.NewMessage([]byte("x"), message.WithRoute("r")))
	}); err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, db, table, "1 = 1"); n != 1 {
		t.Fatalf("提交后行数 = %d", n)
	}

	wantErr := fmt.Errorf("rollback")
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := w.Insert(ctx, tx, message.NewMessage([]byte("y"), message.WithRoute("r"))); err != nil {
			return err
		}
		return wantErr
	})
	if err != wantErr {
		t.Fatalf("err = %v", err)
	}
	if n := countRows(t, db, table, "1 = 1"); n != 1 {
		t.Fatalf("回滚后行数 = %d", n)
	}

	// 校验失败不落行。
	for _, msg := range []*message.Message{
		message.NewMessage(nil, message.WithRoute("r")),
		message.NewMessage([]byte("x")),
		message.NewMessage([]byte("x"), message.WithRoute(strings.Repeat("r", 129))),
	} {
		err := db.Transaction(func(tx *gorm.DB) error { return w.Insert(ctx, tx, msg) })
		if err == nil {
			t.Fatalf("非法消息应报错: %+v", msg)
		}
	}

	// 显式事务并在提交后 Notify。
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return w.Insert(ctx, tx, message.NewMessage([]byte("z"), message.WithRoute("r")))
	}); err != nil {
		t.Fatal(err)
	}
	w.Notify(ctx)
	if n := countRows(t, db, table, "1 = 1"); n != 2 {
		t.Fatalf("显式事务后行数 = %d", n)
	}

	// Writer 省略 scheduled_at，必须由数据库默认值生成接近 NOW(3) 的时间。
	var ageSeconds int64
	sql := "SELECT TIMESTAMPDIFF(SECOND, " + store.ModelColumn.ScheduledAt + ", NOW(3)) FROM " +
		table + " ORDER BY " + store.ModelColumn.ID + " LIMIT 1"
	if err := db.Raw(sql).Scan(&ageSeconds).Error; err != nil {
		t.Fatal(err)
	}
	if ageSeconds < 0 || ageSeconds > 5 {
		t.Fatalf("scheduled_at 距 DB 当前时间 = %ds, want 0..5", ageSeconds)
	}
}

// TestWriterInsertMultiple 是集成测试：同一事务批量插入多条，提交后全部落库且字段对应。
func TestWriterInsertMultiple(t *testing.T) {
	db, table := setupTable(t)
	w, err := newTestWriter(table)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	err = db.Transaction(func(tx *gorm.DB) error {
		return w.Insert(ctx, tx,
			message.NewMessage([]byte("a"), message.WithRoute("r1"), message.WithHeader("k", "v")),
			message.NewMessage([]byte("b"), message.WithRoute("r2")),
		)
	})
	if err != nil {
		t.Fatal(err)
	}
	if n := countRows(t, db, table, "1 = 1"); n != 2 {
		t.Fatalf("行数 = %d, want 2", n)
	}
	var rows []struct {
		Route string
		Body  string
	}
	if err := db.Table(table).Select("route, payload AS body").Order("id").Scan(&rows).Error; err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 || rows[0].Route != "r1" || rows[0].Body != "a" || rows[1].Route != "r2" || rows[1].Body != "b" {
		t.Fatalf("rows = %+v", rows)
	}
}

// TestWriterMigrate 是集成测试：Writer 按自己的 Table 建表。
func TestWriterMigrate(t *testing.T) {
	db := testdb.Open(t)
	table := "w_migrate_ensure_outbox"
	_ = db.Migrator().DropTable(table)
	t.Cleanup(func() { _ = db.Migrator().DropTable(table) })

	w, err := newTestWriter(table)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := w.Migrate(ctx, db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := w.Migrate(ctx, db); err != nil {
		t.Fatalf("重复 Migrate: %v", err)
	}
}

// TestWriterRequeue 是集成测试：死信可被重放，带租约的死信被拒绝，非死信 0 行生效，ctx 取消时返回错误且均不通知。
func TestWriterRequeue(t *testing.T) {
	db, table := setupTable(t)
	notifier := &captureNotifier{}
	w, err := newTestWriter(table, WithNotifier(notifier))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	dead := store.Model{Route: "r", Payload: []byte("dead"), ScheduledAt: time.Now()}
	leased := store.Model{Route: "r", Payload: []byte("leased"), ScheduledAt: time.Now()}
	if err := db.Table(table).Create(&[]store.Model{dead, leased}).Error; err != nil {
		t.Fatalf("插入测试行: %v", err)
	}
	var ids []int64
	if err := db.Table(table).Pluck("id", &ids).Error; err != nil {
		t.Fatalf("读取 id: %v", err)
	}
	// 两行都置为死信，只给第二行留一个未过期的租约。
	if err := db.Table(table).Where("id IN ?", ids).Updates(map[string]any{
		"dead_at":      time.Now(),
		"scheduled_at": time.Now().AddDate(100, 0, 0),
	}).Error; err != nil {
		t.Fatalf("置死信: %v", err)
	}
	if err := db.Table(table).Where("id = ?", ids[1]).Update("locked_until", time.Now().Add(time.Minute)).Error; err != nil {
		t.Fatalf("打租约: %v", err)
	}

	n, err := w.Requeue(ctx, db, ids...)
	if err != nil {
		t.Fatalf("Requeue: %v", err)
	}
	if n != 1 {
		t.Fatalf("重放行数 = %d, 期望 1（带租约的死信应被拒绝）", n)
	}
	if c := countRows(t, db, table, "id = ? AND dead_at IS NULL AND attempts = 0", ids[0]); c != 1 {
		t.Fatalf("死信未重放: %d", c)
	}
	if c := countRows(t, db, table, "id = ? AND dead_at IS NOT NULL", ids[1]); c != 1 {
		t.Fatalf("带租约的死信不应被改动: %d", c)
	}
	if notifier.calls != 1 {
		t.Fatalf("重放后应触发 Notify, calls = %d", notifier.calls)
	}

	// 普通待投递行不是死信：0 行生效，且不应触发 Notify。
	pending := store.Model{Route: "r", Payload: []byte("pending"), ScheduledAt: time.Now()}
	if err := db.Table(table).Create(&pending).Error; err != nil {
		t.Fatalf("插入待投递行: %v", err)
	}
	if n, err := w.Requeue(ctx, db, pending.ID); err != nil || n != 0 {
		t.Fatalf("非死信 Requeue = %d, %v，期望 0 行且无错误", n, err)
	}
	if notifier.calls != 1 {
		t.Fatalf("0 行重放不应触发 Notify, calls = %d", notifier.calls)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.Requeue(canceled, db, ids...); err == nil {
		t.Fatal("ctx 取消时 Requeue 应返回错误")
	}
	if notifier.calls != 1 {
		t.Fatalf("失败的重放不应触发 Notify, calls = %d", notifier.calls)
	}
}

// BenchmarkWriterInsert 需要 OUTBOX_TEST_DSN；测量单条 Insert 的 SQL 开销。
func BenchmarkWriterInsert(b *testing.B) {
	db := testdb.Open(b)
	table := "bench_add_outbox"
	_ = db.Migrator().DropTable(table)
	w, err := newTestWriter(table)
	if err != nil {
		b.Fatal(err)
	}
	if err := w.Migrate(context.Background(), db); err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Migrator().DropTable(table) }()

	ctx := context.Background()
	tx := db.Begin()
	if tx.Error != nil {
		b.Fatal(tx.Error)
	}
	defer tx.Rollback()

	msg := message.NewMessage([]byte(`{"order_id":1}`), message.WithRoute("order.created"))
	b.ResetTimer()
	for range b.N {
		if err := w.Insert(ctx, tx, msg); err != nil {
			b.Fatal(err)
		}
	}
}

// ExampleNewWriter 展示创建 Writer 和设置 payload 上限。
func ExampleNewWriter() {
	w, err := NewWriter(&Config{Table: "orders_outbox", MaxPayload: 1024})
	fmt.Println(w != nil, err)
	// Output: true <nil>
}
