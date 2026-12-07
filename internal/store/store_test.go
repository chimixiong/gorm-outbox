package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/chimixiong/gorm-outbox/internal/testdb"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"gorm.io/gorm"
)

// 本文件是 Store 的单元测试与真实 MySQL 集成测试。
// 集成测试需要 OUTBOX_TEST_DSN，未设置时由 testdb.Open 跳过。

// BenchmarkStoreClaim 测量一次 Claim 的 SQL 开销（SKIP LOCKED 与批量租约写回）。
func BenchmarkStoreClaim(b *testing.B) {
	db := testdb.Open(b)
	table := "bench_claim_outbox"
	_ = db.Migrator().DropTable(table)
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		b.Fatal(err)
	}
	if err := s.Migrate(context.Background(), db); err != nil {
		b.Fatal(err)
	}
	defer func() { _ = db.Migrator().DropTable(table) }()

	ctx := context.Background()
	const batch = 200
	rows := make([]Model, batch)
	for i := range rows {
		rows[i] = Model{Route: "order.created", Payload: []byte("x"), ScheduledAt: time.Now()}
	}

	b.ResetTimer()
	for range b.N {
		b.StopTimer()
		_ = db.Table(table).Create(&rows).Error
		b.StartTimer()
		msgs, err := s.Claim(ctx, db, &ClaimQuery{Route: "order.created", Limit: batch, Lease: time.Minute})
		if err != nil {
			b.Fatal(err)
		}
		if len(msgs) != batch {
			b.Fatalf("claimed %d", len(msgs))
		}
		b.StopTimer()
		ids := make([]int64, len(msgs))
		for i := range msgs {
			ids[i] = msgs[i].ID
		}
		_ = db.Table(table).Where("id IN ?", ids).Delete(&Model{}).Error
		b.StartTimer()
	}
}

// testTable 按测试名生成合法的 outbox 表名。
func testTable(t *testing.T) string {
	t.Helper()
	var b strings.Builder
	for _, r := range strings.ToLower(t.Name()) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	s := b.String()
	if len(s) > 40 {
		s = s[:40]
	}
	return "t_" + s + "_outbox"
}

// setupTable 建表并在测试结束后删除。
func setupTable(t *testing.T) (*gorm.DB, string) {
	t.Helper()
	db := testdb.Open(t)
	table := testTable(t)
	if err := db.Migrator().DropTable(table); err != nil {
		t.Fatalf("drop table: %v", err)
	}
	if err := mustStore(t, table).Migrate(context.Background(), db); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	t.Cleanup(func() { _ = db.Migrator().DropTable(table) })
	return db, table
}

// insertMessages 插入测试行，并把接近当前时间的 scheduled_at 设为已到期。
func insertMessages(t *testing.T, db *gorm.DB, table string, rows ...Model) []int64 {
	t.Helper()
	var dbTime time.Time
	if err := db.Raw("SELECT NOW(3)").Scan(&dbTime).Error; err != nil {
		t.Fatalf("读取数据库时间: %v", err)
	}
	appNow := time.Now()
	for i := range rows {
		// 测试机与数据库时钟可能有毫秒级偏差。未指定或接近当前时间的行按数据库时钟
		// 设为已到期，避免 Claim 因 scheduled_at 比 NOW(3) 晚一点点而偶发跳过。
		if rows[i].ScheduledAt.IsZero() || absDuration(rows[i].ScheduledAt.Sub(appNow)) < 5*time.Second {
			rows[i].ScheduledAt = dbTime.Add(-time.Second)
		}
	}
	if err := db.Table(table).Create(&rows).Error; err != nil {
		t.Fatalf("insert: %v", err)
	}
	ids := make([]int64, len(rows))
	for i := range rows {
		ids[i] = rows[i].ID
	}
	return ids
}

// dbNow 读取数据库时钟，用于断言数据库写入的时间列，避免与容器时钟漂移耦合。
func dbNow(t *testing.T, db *gorm.DB) time.Time {
	t.Helper()
	var now time.Time
	if err := db.Raw("SELECT NOW(3)").Scan(&now).Error; err != nil {
		t.Fatalf("读取数据库时间: %v", err)
	}
	return now
}

// absDuration 返回时长绝对值。
func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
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

// TestStoreNilDB 验证所有接收 *gorm.DB 的方法都在 nil 句柄上返回错误，而不是解引用 panic。
// 这是纯单测：nil 检查发生在任何数据库访问之前，不需要 DSN。
func TestStoreNilDB(t *testing.T) {
	s, err := NewStore(&Config{Table: "orders_outbox"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if err := s.Insert(ctx, nil, []Model{{Route: "r", Payload: []byte("x")}}); err == nil {
		t.Error("Insert(nil tx) 应报错")
	}
	if _, err := s.Claim(ctx, nil, &ClaimQuery{Route: "r", Limit: 1, Lease: time.Second}); err == nil {
		t.Error("Claim(nil db) 应报错")
	}
	if _, err := s.Delete(ctx, nil, []int64{1}); err == nil {
		t.Error("Delete(nil db) 应报错")
	}
	if err := s.RetryLater(ctx, nil, 0, 1, time.Second, nil); err == nil {
		t.Error("RetryLater(nil db) 应报错")
	}
	if _, err := s.DeadLetter(ctx, nil, 0, 1, nil); err == nil {
		t.Error("DeadLetter(nil db) 应报错")
	}
	if _, err := s.Requeue(ctx, nil, []int64{1}); err == nil {
		t.Error("Requeue(nil db) 应报错")
	}
	if err := s.Migrate(ctx, nil); err == nil {
		t.Error("Migrate(nil db) 应报错")
	}
}

// TestClaim 是集成测试：真实 MySQL 上验证 Claim 的到期、route、死信、租约边界与 attempts 加 1。
func TestClaim(t *testing.T) {
	db, table := setupTable(t)
	now := time.Now()
	past := now.Add(-time.Minute)
	future := now.Add(time.Hour)
	ids := insertMessages(t, db, table,
		Model{Route: "r", Payload: []byte("1"), ScheduledAt: past},
		Model{Route: "other", Payload: []byte("2"), ScheduledAt: past},
		Model{Route: "r", Payload: []byte("3"), ScheduledAt: future},
		Model{Route: "r", Payload: []byte("4"), ScheduledAt: past, DeadAt: &past},
		Model{Route: "r", Payload: []byte("5"), ScheduledAt: past, LockedUntil: &future},
		Model{Route: "r", Payload: []byte("6"), ScheduledAt: past, LockedUntil: &past, Attempts: 4},
	)

	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 10, Lease: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	// Claim 不保证顺序：只断言集合与各自的 attempts，不绑定索引返回顺序。
	if len(msgs) != 2 {
		t.Fatalf("claimed %d 条, want 2", len(msgs))
	}
	attemptsByID := make(map[int64]int32, len(msgs))
	for _, m := range msgs {
		attemptsByID[m.ID] = m.Attempts
	}
	if attemptsByID[ids[0]] != 1 || attemptsByID[ids[5]] != 5 {
		t.Fatalf("claimed attempts = %v, want id %d:1 id %d:5", attemptsByID, ids[0], ids[5])
	}

	// 数据库里 attempts / locked_until 已更新。
	var attempts int32
	var locked *time.Time
	if err := db.Table(table).Select("attempts, locked_until").Where("id = ?", ids[0]).Row().Scan(&attempts, &locked); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || locked == nil || !locked.After(dbNow(t, db)) {
		t.Fatalf("db attempts=%d locked=%v", attempts, locked)
	}

	// 租约恢复：把租约改到过去，可再次领到。
	if err := db.Table(table).Where("id = ?", ids[0]).Update("locked_until", past).Error; err != nil {
		t.Fatal(err)
	}
	msgs, err = s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 10, Lease: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].ID != ids[0] || msgs[0].Attempts != 2 {
		t.Fatalf("租约恢复后 claimed = %+v", msgs)
	}

	// Route 留空表示扫描本表所有 route：这是 store 的内部能力，Drainer 永远传 Config.Route。
	// 此时只剩 other 路由的一条到期消息。
	msgs, err = s.Claim(context.Background(), db, &ClaimQuery{Limit: 10, Lease: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	if len(msgs) != 1 || msgs[0].ID != ids[1] {
		t.Fatalf("空 route claimed = %+v, want id=%d", msgs, ids[1])
	}
}

// TestClaimRouteFollowsCollation 验证 route 按列 collation 比较，而不是字节相等：
// 大小写是否敏感、尾随空格是否忽略都由列的 collation 决定，库不做规范化。
// 断言随实际 collation 调整，避免把测试绑死在某个默认字符集上。
func TestClaimRouteFollowsCollation(t *testing.T) {
	db, table := setupTable(t)
	s := mustStore(t, table)
	ctx := context.Background()
	const route = "order.created"
	insertMessages(t, db, table, Model{Route: route, Payload: []byte("x")})

	var coll string
	if err := db.Raw("SELECT COLLATION(route) FROM " + table + " LIMIT 1").Scan(&coll).Error; err != nil {
		t.Fatalf("读取列 collation: %v", err)
	}
	var pad string
	if err := db.Raw("SELECT PAD_ATTRIBUTE FROM information_schema.COLLATIONS WHERE COLLATION_NAME = ?", coll).Scan(&pad).Error; err != nil {
		t.Fatalf("读取 PAD_ATTRIBUTE: %v", err)
	}
	caseSensitive := strings.HasSuffix(coll, "_bin") || strings.HasSuffix(coll, "_cs")
	padSensitive := pad != "PAD SPACE"

	claim := func(wantRoute string) int {
		t.Helper()
		msgs, err := s.Claim(ctx, db, &ClaimQuery{Route: wantRoute, Limit: 10, Lease: time.Minute})
		if err != nil {
			t.Fatalf("Claim(%q): %v", wantRoute, err)
		}
		return len(msgs)
	}

	if got := claim("Order.Created"); (got == 0) != caseSensitive {
		t.Fatalf("collation %s: 大小写变体领取 %d 条，大小写敏感应为 %v", coll, got, caseSensitive)
	}
	// 释放上一轮可能打上的租约，让尾随空格用例看到同一行。用 Exec 避免 GORM 顺手写 updated_at。
	if err := db.Exec("UPDATE " + table + " SET locked_until = NULL, attempts = 0").Error; err != nil {
		t.Fatal(err)
	}
	if got := claim(route + " "); (got == 0) != padSensitive {
		t.Fatalf("collation %s (%s): 尾随空格领取 %d 条，尾随空格敏感应为 %v", coll, pad, got, padSensitive)
	}
}

// TestClaimConcurrent 是集成测试：真实 MySQL 上验证 FOR UPDATE SKIP LOCKED 不重复领取。
func TestClaimConcurrent(t *testing.T) {
	db, table := setupTable(t)
	var rows []Model
	for i := range 20 {
		rows = append(rows, Model{Route: "r", Payload: []byte(fmt.Sprint(i)), ScheduledAt: time.Now()})
	}
	insertMessages(t, db, table, rows...)
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	results := make([][]*message.Message, 2)
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			msgs, err := s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 10, Lease: time.Minute})
			if err != nil {
				t.Errorf("claim: %v", err)
				return
			}
			results[i] = msgs
		}(i)
	}
	wg.Wait()
	seen := map[int64]bool{}
	for _, msgs := range results {
		for _, m := range msgs {
			if seen[m.ID] {
				t.Fatalf("重复领取 id=%d", m.ID)
			}
			seen[m.ID] = true
		}
	}
	if len(seen) != 20 {
		t.Fatalf("领取总数 = %d, want 20", len(seen))
	}
}

// TestRetryLaterAndFencing 是集成测试：真实 MySQL 上验证数据库时钟退避与 attempts 栅栏。
func TestRetryLaterAndFencing(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table, Model{Route: "r", Payload: []byte("x"), ScheduledAt: time.Now()})
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 1, Lease: time.Minute})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("claim: %v %v", msgs, err)
	}

	// 模拟租约被抢占：attempts 再加 1，旧句柄写回必须 0 行生效。
	if err := db.Table(table).Where("id = ?", ids[0]).UpdateColumn("attempts", gorm.Expr("attempts + 1")).Error; err != nil {
		t.Fatal(err)
	}
	if err := s.RetryLater(context.Background(), db, msgs[0].Attempts, ids[0], 500*time.Millisecond, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	var locked *time.Time
	var scheduled time.Time
	if err := db.Table(table).Select("locked_until, scheduled_at").Where("id = ?", ids[0]).Row().Scan(&locked, &scheduled); err != nil {
		t.Fatal(err)
	}
	if locked == nil {
		t.Fatal("栅栏失效：旧写回清掉了租约")
	}

	// 正确的 attempts 写回：清租约并退避 500ms，使用数据库时钟。
	if err := s.RetryLater(context.Background(), db, 2, ids[0], 500*time.Millisecond, errors.New("boom")); err != nil {
		t.Fatal(err)
	}
	var micros int64
	if err := db.Raw("SELECT TIMESTAMPDIFF(MICROSECOND, NOW(3), scheduled_at) FROM "+table+" WHERE id = ?", ids[0]).Scan(&micros).Error; err != nil {
		t.Fatal(err)
	}
	if micros < 300_000 || micros > 3_000_000 {
		t.Fatalf("退避延迟 = %d 微秒", micros)
	}
	if err := db.Table(table).Select("locked_until").Where("id = ?", ids[0]).Row().Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if locked != nil {
		t.Fatal("成功写回应清掉租约")
	}
}

// TestDeadLetterAndRequeue 是集成测试：真实 MySQL 上验证死信 scheduled_at 推远与 Requeue 只作用于空闲死信行。
func TestDeadLetterAndRequeue(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table, Model{Route: "r", Payload: []byte("x"), ScheduledAt: time.Now()})
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	msgs, err := s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 1, Lease: time.Minute})
	if err != nil || len(msgs) != 1 {
		t.Fatalf("claim: %v %v", msgs, err)
	}
	if _, err := s.DeadLetter(context.Background(), db, msgs[0].Attempts, ids[0], errors.New("permanent")); err != nil {
		t.Fatal(err)
	}

	var deadAt *time.Time
	var scheduled time.Time
	if err := db.Table(table).Select("dead_at, scheduled_at").Where("id = ?", ids[0]).Row().Scan(&deadAt, &scheduled); err != nil {
		t.Fatal(err)
	}
	if deadAt == nil {
		t.Fatal("dead_at 未设置")
	}
	if !scheduled.After(dbNow(t, db).AddDate(50, 0, 0)) {
		t.Fatalf("死信 scheduled_at = %v, want 远未来", scheduled)
	}

	msgs, err = s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 10, Lease: time.Minute})
	if err != nil || len(msgs) != 0 {
		t.Fatalf("死信不应被领取: %v %v", msgs, err)
	}

	// 栅栏：错误 attempts 不生效。
	if n, err := s.DeadLetter(context.Background(), db, 0, ids[0], errors.New("x")); err != nil || n != 0 {
		t.Fatalf("错误 attempts 的 DeadLetter = %d, %v", n, err)
	}

	// 死信正常应为 locked_until IS NULL；人为加租约时 Requeue 必须拒绝。
	future := time.Now().Add(time.Minute)
	if err := db.Table(table).Where("id = ?", ids[0]).Update(ModelColumn.LockedUntil, future).Error; err != nil {
		t.Fatal(err)
	}
	if n, err := s.Requeue(context.Background(), db, ids); err != nil || n != 0 {
		t.Fatalf("带租约的死信不应被重放: n=%d err=%v", n, err)
	}
	if err := db.Table(table).Where("id = ?", ids[0]).Update(ModelColumn.LockedUntil, nil).Error; err != nil {
		t.Fatal(err)
	}

	n, err := s.Requeue(context.Background(), db, ids)
	if err != nil || n != 1 {
		t.Fatalf("Requeue = %d, %v", n, err)
	}
	var deadAt2 *time.Time
	var attempts int32
	if err := db.Table(table).Select("dead_at, attempts").Where("id = ?", ids[0]).Row().Scan(&deadAt2, &attempts); err != nil {
		t.Fatal(err)
	}
	if deadAt2 != nil || attempts != 0 {
		t.Fatalf("requeue 后 dead=%v attempts=%d", deadAt2, attempts)
	}
	// Requeue 写入 NOW(3) 后，受毫秒取整影响可能要到下一个毫秒才到期；短暂等待后重试。
	deadline := time.Now().Add(time.Second)
	for {
		msgs, err = s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 10, Lease: time.Minute})
		if err != nil {
			t.Fatalf("requeue 后 Claim: %v", err)
		}
		if len(msgs) == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("requeue 后应可领取，实际 %d 条", len(msgs))
		}
		time.Sleep(time.Millisecond)
	}
}

// TestInsertRequiresTransaction 验证 Insert 只接受进行中的事务句柄。PrepareStmt 句柄在这里
// 只验证类型判定，真实落库由 TestInsertWithPreparedStmtTransaction 覆盖。
func TestInsertRequiresTransaction(t *testing.T) {
	s, err := NewStore(&Config{Table: "t_outbox"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// db.Begin() 失败时 GORM 把 nil *sql.Tx / Tx 为 nil 的 *PreparedStmtTX 留在 ConnPool 里，
	// 类型断言能过；这类句柄必须拒绝，否则后续 Create 会 panic。
	var nilSQLTx *sql.Tx
	cases := []struct {
		name string
		db   *gorm.DB
		pass bool
		want error
	}{
		{name: "nil tx", db: nil},
		{name: "无 Statement", db: &gorm.DB{}},
		{name: "普通 db", db: &gorm.DB{Statement: &gorm.Statement{ConnPool: &sql.DB{}}}},
		{name: "typed-nil *sql.Tx", db: &gorm.DB{Statement: &gorm.Statement{ConnPool: nilSQLTx}}},
		{name: "typed-nil *PreparedStmtTX", db: &gorm.DB{Statement: &gorm.Statement{ConnPool: (*gorm.PreparedStmtTX)(nil)}}},
		{
			name: "Begin 失败的事务句柄",
			db:   &gorm.DB{Error: context.Canceled, Statement: &gorm.Statement{ConnPool: new(sql.Tx)}},
			want: context.Canceled,
		},
		{name: "*sql.Tx", db: &gorm.DB{Statement: &gorm.Statement{ConnPool: new(sql.Tx)}}, pass: true},
		{name: "PreparedStmt 事务", db: &gorm.DB{Statement: &gorm.Statement{ConnPool: &gorm.PreparedStmtTX{}}}, pass: true},
	}
	for _, c := range cases {
		err := s.Insert(ctx, c.db, nil)
		if (err == nil) != c.pass {
			t.Errorf("%s: err = %v, want pass = %v", c.name, err, c.pass)
			continue
		}
		if c.want != nil && !errors.Is(err, c.want) {
			t.Errorf("%s: err = %v, want 包裹 %v", c.name, err, c.want)
		}
		if c.want == nil && !c.pass && (err == nil || !strings.Contains(err.Error(), "outbox: ")) {
			t.Errorf("%s: err = %v, 缺少 outbox: 前缀", c.name, err)
		}
	}
}

// TestStoreArgumentValidation 验证入参边界：非法 ClaimQuery、空 ID 删除/重放与空 Insert。
func TestStoreArgumentValidation(t *testing.T) {
	db, _ := setupTable(t)
	s, err := NewStore(&Config{Table: testTable(t)})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if _, err := s.Claim(ctx, db, nil); err == nil {
		t.Fatal("nil ClaimQuery 应报错")
	}
	for _, q := range []*ClaimQuery{
		{Route: "r", Limit: 0, Lease: time.Second},
		{Route: "r", Limit: 1, Lease: 0},
	} {
		if _, err := s.Claim(ctx, db, q); err == nil {
			t.Fatalf("非法 ClaimQuery 应报错: %+v", q)
		}
	}
	if msgs, err := s.Claim(ctx, db, &ClaimQuery{Route: "no-such-route", Limit: 1, Lease: time.Second}); err != nil || len(msgs) != 0 {
		t.Fatalf("未知 route Claim = %v, %v", msgs, err)
	}

	if n, err := s.Delete(ctx, db, nil); err != nil || n != 0 {
		t.Fatalf("Delete(nil) = %d, %v", n, err)
	}
	if n, err := s.Requeue(ctx, db, nil); err != nil || n != 0 {
		t.Fatalf("Requeue(nil) = %d, %v", n, err)
	}
	if err := db.Transaction(func(tx *gorm.DB) error { return s.Insert(ctx, tx, nil) }); err != nil {
		t.Fatalf("Insert(nil) = %v", err)
	}
}

// TestInsertRows 验证 Insert 写入绑定表，且 scheduled_at 由数据库默认值生成（不写零值）。
func TestInsertRows(t *testing.T) {
	db, table := setupTable(t)
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if err := db.Transaction(func(tx *gorm.DB) error {
		return s.Insert(ctx, tx, []Model{
			{Route: "r", Payload: []byte("a")},
			{Route: "r", Payload: []byte("b")},
		})
	}); err != nil {
		t.Fatalf("Insert: %v", err)
	}

	var rows []struct {
		Route       string
		Payload     []byte
		ScheduledAt time.Time
	}
	if err := db.Table(table).Select("route, payload, scheduled_at").Order("id").Scan(&rows).Error; err != nil {
		t.Fatalf("读取落库结果: %v", err)
	}
	if len(rows) != 2 || rows[0].Route != "r" || string(rows[1].Payload) != "b" {
		t.Fatalf("Insert 落库内容不符: %+v", rows)
	}
	for _, row := range rows {
		if row.ScheduledAt.IsZero() || time.Since(row.ScheduledAt) > time.Minute {
			t.Fatalf("scheduled_at 应由 DB 默认值 CURRENT_TIMESTAMP(3) 生成, 实际 %v", row.ScheduledAt)
		}
	}
}

// TestInsertWithPreparedStmtTransaction 是集成测试：开启 PrepareStmt 后 db.Transaction 传入的
// 句柄是 *gorm.PreparedStmtTX，Insert 必须接受并真正落库（文档承诺支持）。
func TestInsertWithPreparedStmtTransaction(t *testing.T) {
	db, table := setupTable(t)
	s := mustStore(t, table)
	ctx := context.Background()

	stmtDB := db.Session(&gorm.Session{PrepareStmt: true})
	var pool any
	err := stmtDB.Transaction(func(tx *gorm.DB) error {
		pool = tx.Statement.ConnPool
		return s.Insert(ctx, tx, []Model{{Route: "r", Payload: []byte("p")}})
	})
	if err != nil {
		t.Fatalf("PrepareStmt 事务 Insert: %v", err)
	}
	if _, ok := pool.(*gorm.PreparedStmtTX); !ok {
		t.Fatalf("PrepareStmt 事务的 ConnPool = %T, 期望 *gorm.PreparedStmtTX", pool)
	}

	var cnt int64
	if err := db.Table(table).Where("payload = ?", []byte("p")).Count(&cnt).Error; err != nil {
		t.Fatalf("读取落库结果: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("PrepareStmt 事务落库行数 = %d, want 1", cnt)
	}
}

// TestRequeueRejectsNonDead 验证 Requeue 只处理死信，不触碰普通待投递行。
func TestRequeueRejectsNonDead(t *testing.T) {
	db, table := setupTable(t)
	future := time.Now().Add(time.Minute)
	ids := insertMessages(t, db, table, Model{
		Route: "r", Payload: []byte("live"), ScheduledAt: time.Now(),
		Attempts: 3, LockedUntil: &future,
	})
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.Requeue(context.Background(), db, ids)
	if err != nil || n != 0 {
		t.Fatalf("Requeue 普通行 = %d, %v", n, err)
	}
	var attempts int32
	var locked *time.Time
	if err := db.Table(table).Select("attempts, locked_until").Where("id = ?", ids[0]).Row().Scan(&attempts, &locked); err != nil {
		t.Fatal(err)
	}
	if attempts != 3 || locked == nil {
		t.Fatalf("普通行被 Requeue 改动: attempts=%d locked=%v", attempts, locked)
	}
}

// TestDeleteOnlyGivenIDs 验证 Delete 只删除指定 ID，不误删其他消息。
func TestDeleteOnlyGivenIDs(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table,
		Model{Route: "r", Payload: []byte("a"), ScheduledAt: time.Now()},
		Model{Route: "r", Payload: []byte("b"), ScheduledAt: time.Now()},
	)
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	n, err := s.Delete(context.Background(), db, []int64{ids[0]})
	if err != nil || n != 1 {
		t.Fatalf("Delete = %d, %v", n, err)
	}
	if c := countRows(t, db, table, "id = ?", ids[0]); c != 0 {
		t.Fatalf("指定行未删除: %d", c)
	}
	if c := countRows(t, db, table, "id = ?", ids[1]); c != 1 {
		t.Fatalf("非指定行被误删: %d", c)
	}
}

// TestSingleRowWritebacks 验证 RetryLater 和 DeadLetter 只修改指定 ID，不影响同表其他消息。
func TestSingleRowWritebacks(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table,
		Model{Route: "r", Payload: []byte("a")},
		Model{Route: "r", Payload: []byte("b")},
	)
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	if err := s.RetryLater(ctx, db, 0, ids[0], time.Minute, errors.New("retry-a")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeadLetter(ctx, db, 0, ids[1], errors.New("dead-b")); err != nil {
		t.Fatal(err)
	}

	var scheduledA, scheduledB time.Time
	var deadA, deadB *time.Time
	var errA, errB *string
	if err := db.Table(table).Select("scheduled_at, dead_at, last_error").Where("id = ?", ids[0]).
		Row().Scan(&scheduledA, &deadA, &errA); err != nil {
		t.Fatal(err)
	}
	if err := db.Table(table).Select("scheduled_at, dead_at, last_error").Where("id = ?", ids[1]).
		Row().Scan(&scheduledB, &deadB, &errB); err != nil {
		t.Fatal(err)
	}
	if !scheduledA.After(dbNow(t, db)) || errA == nil || *errA != "retry-a" || deadA != nil {
		t.Fatalf("消息 A 写回错误: scheduled=%v dead=%v err=%v", scheduledA, deadA, errA)
	}
	if deadB == nil || errB == nil || *errB != "dead-b" || !scheduledB.After(dbNow(t, db).AddDate(50, 0, 0)) {
		t.Fatalf("消息 B 写回错误: scheduled=%v dead=%v err=%v", scheduledB, deadB, errB)
	}
}

// TestErrText 验证 last_error 截断、字符边界和 UTF-8 完整性。
func TestErrText(t *testing.T) {
	if got := errText(nil); got != "" {
		t.Fatalf("nil = %q, want empty", got)
	}

	short := "connection reset by peer"
	if got := errText(errors.New(short)); got != short {
		t.Fatalf("短错误被改写: %q", got)
	}

	exact := strings.Repeat("a", ModelLimit.LastError)
	if got := errText(errors.New(exact)); got != exact {
		t.Fatalf("%d 字符不应截断: len=%d", ModelLimit.LastError, len(got))
	}

	long := strings.Repeat("b", ModelLimit.LastError+1)
	got := errText(errors.New(long))
	if got != strings.Repeat("b", ModelLimit.LastError) {
		t.Fatalf("%d 字符应截断到 %d: len=%d", ModelLimit.LastError+1, ModelLimit.LastError, len(got))
	}

	multibyte := strings.Repeat("错", ModelLimit.LastError+88)
	got = errText(errors.New(multibyte))
	if utf8.RuneCountInString(got) != ModelLimit.LastError {
		t.Fatalf("多字节截断后字符数 = %d, want %d", utf8.RuneCountInString(got), ModelLimit.LastError)
	}
	if !utf8.ValidString(got) {
		t.Fatal("截断后不是合法 UTF-8")
	}
	if got != strings.Repeat("错", ModelLimit.LastError) {
		t.Fatal("多字节截断内容不正确")
	}
}

// TestWritebacksTruncateLastError 是集成测试：超长错误由 SQL 层自己截断，调用方不必处理。
func TestWritebacksTruncateLastError(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table,
		Model{Route: "r", Payload: []byte("a")},
		Model{Route: "r", Payload: []byte("b")},
	)
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	longErr := errors.New(strings.Repeat("错", ModelLimit.LastError+50))
	if err := s.RetryLater(ctx, db, 0, ids[0], time.Minute, longErr); err != nil {
		t.Fatal(err)
	}
	if _, err := s.DeadLetter(ctx, db, 0, ids[1], longErr); err != nil {
		t.Fatal(err)
	}

	for _, id := range ids {
		var lastErr string
		if err := db.Table(table).Select("last_error").Where("id = ?", id).Row().Scan(&lastErr); err != nil {
			t.Fatal(err)
		}
		if n := utf8.RuneCountInString(lastErr); n != ModelLimit.LastError {
			t.Fatalf("id=%d last_error 字符数 = %d, want %d", id, n, ModelLimit.LastError)
		}
	}
}

// TestQuoteIdent 验证反引号转义，避免标识符拼接出错。
func TestQuoteIdent(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"orders_outbox", "`orders_outbox`"},
		{"a", "`a`"},
		{"", "``"},
		{"a`b", "`a``b`"},
		{"a``b", "`a````b`"},
	}
	for _, c := range cases {
		if got := quoteIdent(c.in); got != c.want {
			t.Errorf("quoteIdent(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

// TestShiftTimeSQL 验证数据库时钟推进 SQL 的占位符形式。
func TestShiftTimeSQL(t *testing.T) {
	const want = "DATE_ADD(NOW(3), INTERVAL ? MICROSECOND)"
	if shiftTimeSQL != want {
		t.Fatalf("shiftTimeSQL = %q, want %q", shiftTimeSQL, want)
	}
}

// TestDurationMicros 验证极短间隔至少转成 1 微秒，避免变成立即重试。
func TestDurationMicros(t *testing.T) {
	cases := []struct {
		in   time.Duration
		want int64
	}{
		{0, 1},
		{-time.Second, 1},
		{time.Nanosecond, 1},
		{1500 * time.Microsecond, 1500},
		{time.Second, 1_000_000},
	}
	for _, c := range cases {
		if got := durationMicros(c.in); got != c.want {
			t.Errorf("durationMicros(%s) = %d, want %d", c.in, got, c.want)
		}
	}
}

// TestStoreCanceledContext 是集成测试：ctx 取消时各 SQL 原语返回错误，不静默成功。
func TestStoreCanceledContext(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table, Model{Route: "r", Payload: []byte("a")})
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	// Begin 用未取消的 ctx，让错误真正来自 Insert 而不是事务开启。
	tx := db.Begin()
	if tx.Error != nil {
		t.Fatalf("Begin: %v", tx.Error)
	}
	defer func() { _ = tx.Rollback() }()

	if err := s.Insert(ctx, tx, []Model{{Route: "r", Payload: []byte("b")}}); err == nil {
		t.Error("Insert 应返回 ctx 错误")
	}
	if _, err := s.Claim(ctx, db, &ClaimQuery{Route: "r", Limit: 1, Lease: time.Minute}); err == nil {
		t.Error("Claim 应返回 ctx 错误")
	}
	if _, err := s.Delete(ctx, db, ids); err == nil {
		t.Error("Delete 应返回 ctx 错误")
	}
	if err := s.RetryLater(ctx, db, 0, ids[0], time.Minute, errors.New("x")); err == nil {
		t.Error("RetryLater 应返回 ctx 错误")
	}
	if _, err := s.DeadLetter(ctx, db, 0, ids[0], errors.New("x")); err == nil {
		t.Error("DeadLetter 应返回 ctx 错误")
	}
	if _, err := s.Requeue(ctx, db, ids); err == nil {
		t.Error("Requeue 应返回 ctx 错误")
	}
}

// TestClaimInvalidHeaders 是集成测试：headers 结构被外部改坏时 Claim 直接报错，不静默跳过。
func TestClaimInvalidHeaders(t *testing.T) {
	db, table := setupTable(t)
	// 合法 JSON、但不是 []message.Header 的结构，GORM serializer 反序列化会失败。
	if err := db.Exec("INSERT INTO "+table+" (route, payload, headers, scheduled_at) VALUES (?, ?, ?, NOW(3))",
		"r", []byte("x"), `{"bad":true}`).Error; err != nil {
		t.Fatalf("插入坏 headers: %v", err)
	}
	s, err := NewStore(&Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Claim(context.Background(), db, &ClaimQuery{Route: "r", Limit: 1, Lease: time.Minute}); err == nil {
		t.Fatal("坏 headers 应让 Claim 返回错误")
	}
}
