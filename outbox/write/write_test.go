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
	outboxlog "github.com/chimixiong/gorm-outbox/outbox/log"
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

// newTestWriter 用给定表名构造 Writer。
func newTestWriter(table string) (*Writer, error) {
	return NewWriter(&Config{Table: table})
}

// TestNewWriter 验证默认字段、默认 logger 和非法表名拒绝。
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
	if w.logger == nil {
		t.Fatal("默认 logger 不应为 nil")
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

// TestNewWriterConfig 验证普通配置走 Config。
func TestNewWriterConfig(t *testing.T) {
	w, err := NewWriter(&Config{
		Table:      "orders_outbox",
		MaxPayload: 1024,
	})
	if err != nil {
		t.Fatal(err)
	}
	if w.cfg.MaxPayload != 1024 {
		t.Fatalf("maxPayload = %d", w.cfg.MaxPayload)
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

	for _, cfg := range []Config{
		{Table: "orders_outbox", MaxPayload: -1},
		{Table: "orders_outbox", MaxPayload: store.ModelLimit.Payload + 1},
		{Table: "bad"},
	} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("非法配置应报错: %+v", cfg)
		}
	}
}

// errFakeCommitter 是 fakeCommitter 上任何 SQL 调用的返回错误。
var errFakeCommitter = errors.New("fakeCommitter: 不执行 SQL")

// fakeCommitter 是只用于单元测试的伪事务句柄：实现 gorm.ConnPool 与 gorm.TxCommitter，
// 让提前返回的路径能通过 Insert 的事务检查。fakeTx 没有 Dialector，真正建 SQL 会失败，
// 所以它只适用于“不该碰到数据库”的用例。
type fakeCommitter struct{}

func (fakeCommitter) Commit() error   { return errFakeCommitter }
func (fakeCommitter) Rollback() error { return errFakeCommitter }

func (fakeCommitter) PrepareContext(context.Context, string) (*sql.Stmt, error) {
	return nil, errFakeCommitter
}

func (fakeCommitter) ExecContext(context.Context, string, ...any) (sql.Result, error) {
	return nil, errFakeCommitter
}

func (fakeCommitter) QueryContext(context.Context, string, ...any) (*sql.Rows, error) {
	return nil, errFakeCommitter
}

func (fakeCommitter) QueryRowContext(context.Context, string, ...any) *sql.Row { return nil }

// fakeTx 返回只用于触发校验、不会真正执行 SQL 的事务句柄。
func fakeTx() *gorm.DB {
	return &gorm.DB{Config: &gorm.Config{}, Statement: &gorm.Statement{ConnPool: fakeCommitter{}}}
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

// TestWriterInsertRejectsPlainDB 验证公开 API 拒绝普通 db：非空批次与空批次一样报错。
func TestWriterInsertRejectsPlainDB(t *testing.T) {
	w, err := newTestWriter("orders_outbox")
	if err != nil {
		t.Fatal(err)
	}
	plainDB := &gorm.DB{Config: &gorm.Config{}, Statement: &gorm.Statement{ConnPool: &sql.DB{}}}
	msg := message.NewMessage([]byte("x"), message.WithRoute("r"))
	if err := w.Insert(context.Background(), plainDB, msg); err == nil {
		t.Fatal("普通 db 应报错")
	}
	if err := w.Insert(context.Background(), plainDB); err == nil {
		t.Fatal("普通 db + 空批次也应报错")
	}
}

// TestWriterInsertEmptyBatchNilTx 验证空批次与普通批次都不能绕过 nil 事务句柄校验。
func TestWriterInsertEmptyBatchNilTx(t *testing.T) {
	w, err := newTestWriter("orders_outbox")
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Insert(context.Background(), nil); err == nil {
		t.Fatal("空批次 + nil tx 应报错")
	}
	// 非空批次也必须先撞上 tx 校验，错误信息由 store.Insert 一处给出。
	msg := message.NewMessage([]byte("x"), message.WithRoute("r"))
	if err := w.Insert(context.Background(), nil, msg); err == nil || !strings.Contains(err.Error(), "tx 不能为 nil") {
		t.Fatalf("非空批次 + nil tx 应报 tx 错误: %v", err)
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
	// fakeTx 没有 Dialector，非法批次必须在建 SQL 之前返回。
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

// captureLogger 记录 Warn/Info 日志，用于断言启动日志。
type captureLogger struct {
	warns []string
	infos []string
}

func (l *captureLogger) Debug(string, ...any) {}
func (l *captureLogger) Info(msg string, _ ...any) {
	l.infos = append(l.infos, msg)
}
func (l *captureLogger) Error(string, ...any) {}
func (l *captureLogger) Warn(msg string, _ ...any) {
	l.warns = append(l.warns, msg)
}

// TestNewWriterLogsStartup 验证 NewWriter 打印 table，供运维对比 Writer 与 Drainer 的启动日志。
func TestNewWriterLogsStartup(t *testing.T) {
	old := outboxlog.DefaultLogger()
	defer outboxlog.SetLogger(old)

	logger := &captureLogger{}
	outboxlog.SetLogger(logger)
	if _, err := newTestWriter("orders_outbox"); err != nil {
		t.Fatal(err)
	}
	if len(logger.infos) != 1 || !strings.Contains(logger.infos[0], "写入器就绪") {
		t.Fatalf("启动日志 = %v", logger.infos)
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

	// 显式事务提交后行落库。
	if err := db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return w.Insert(ctx, tx, message.NewMessage([]byte("z"), message.WithRoute("r")))
	}); err != nil {
		t.Fatal(err)
	}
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

// TestWriterRequeue 是集成测试：死信可被重放，带租约的死信被拒绝，非死信 0 行生效，ctx 取消时返回错误。
func TestWriterRequeue(t *testing.T) {
	db, table := setupTable(t)
	w, err := newTestWriter(table)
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

	// 普通待投递行不是死信：0 行生效。
	pending := store.Model{Route: "r", Payload: []byte("pending"), ScheduledAt: time.Now()}
	if err := db.Table(table).Create(&pending).Error; err != nil {
		t.Fatalf("插入待投递行: %v", err)
	}
	if n, err := w.Requeue(ctx, db, pending.ID); err != nil || n != 0 {
		t.Fatalf("非死信 Requeue = %d, %v，期望 0 行且无错误", n, err)
	}

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := w.Requeue(canceled, db, ids...); err == nil {
		t.Fatal("ctx 取消时 Requeue 应返回错误")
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
