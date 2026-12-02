package drain

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	obstore "github.com/chimixiong/gorm-outbox/internal/store"
	"github.com/chimixiong/gorm-outbox/internal/testdb"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/notify"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// fakeStore 是可注入结果的 storeAPI 实现。
type fakeStore struct {
	mu     sync.Mutex
	msgs   []*message.Message
	claims int
	err    error

	deleted      []int64
	retries      []fakeRetry
	dead         []fakeDead
	deadErr      error
	deleteErr    error
	retryErr     error
	retryErrID   int64
	deadErrID    int64
	deadNoRows   bool
	lastClaim    *obstore.ClaimQuery
	deleteCtxErr error
}

// fakeRetry 记录一次 RetryLater 的参数，便于断言逐条写回。
type fakeRetry struct {
	attempts int32
	ids      []int64
	delay    time.Duration
	cause    error
}

// fakeDead 记录一次 DeadLetter 的参数，便于断言逐条写回。
type fakeDead struct {
	attempts int32
	ids      []int64
}

func (f *fakeStore) claimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claims
}

func (f *fakeStore) Claim(_ context.Context, _ *gorm.DB, q *obstore.ClaimQuery) ([]*message.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.claims++
	f.lastClaim = q
	if f.err != nil {
		return nil, f.err
	}
	out := make([]*message.Message, len(f.msgs))
	copy(out, f.msgs)
	return out, nil
}

func (f *fakeStore) Delete(ctx context.Context, _ *gorm.DB, ids []int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleteCtxErr = ctx.Err()
	if f.deleteErr != nil {
		return 0, errors.New("delete failed")
	}
	f.deleted = append(f.deleted, ids...)
	return int64(len(ids)), nil
}

func (f *fakeStore) RetryLater(_ context.Context, _ *gorm.DB, attempts int32, id int64, delay time.Duration, cause error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.retryErr != nil || (f.retryErrID != 0 && id == f.retryErrID) {
		return errors.New("retry failed")
	}
	f.retries = append(f.retries, fakeRetry{attempts, []int64{id}, delay, cause})
	return nil
}

func (f *fakeStore) DeadLetter(_ context.Context, _ *gorm.DB, attempts int32, id int64, _ error) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deadErr != nil || (f.deadErrID != 0 && id == f.deadErrID) {
		return 0, errors.New("dead failed")
	}
	f.dead = append(f.dead, fakeDead{attempts, []int64{id}})
	if f.deadNoRows {
		return 0, nil
	}
	return 1, nil
}

// drainerCfg 返回一份缩短等待时间的测试配置。
func drainerCfg(table string) *Config {
	return &Config{
		Table:            table,
		Route:            "r",
		Workers:          1,
		BatchSize:        10,
		IdleInterval:     10 * time.Millisecond,
		ErrorInterval:    10 * time.Millisecond,
		Lease:            2 * time.Second,
		PublishTimeout:   time.Second,
		WritebackTimeout: 500 * time.Millisecond,
		MaxAttempts:      3,
		BackoffBase:      time.Second,
		BackoffMax:       time.Minute,
	}
}

// setupTable 按测试名建一张独立 outbox 表，测试结束后删除。
func setupTable(t *testing.T) (*gorm.DB, string) {
	t.Helper()
	db := testdb.Open(t)
	var b strings.Builder
	for _, ch := range strings.ToLower(t.Name()) {
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			b.WriteRune(ch)
		} else {
			b.WriteByte('_')
		}
	}
	name := b.String()
	if len(name) > 40 {
		name = name[:40]
	}
	table := "r_" + name + "_outbox"
	_ = db.Migrator().DropTable(table)
	migrateTable(t, db, table)
	t.Cleanup(func() { _ = db.Migrator().DropTable(table) })
	return db, table
}

// insertMessages 插入测试行，并把接近当前时间的 scheduled_at 设为已到期。
func insertMessages(t *testing.T, db *gorm.DB, table string, rows ...obstore.Model) []int64 {
	t.Helper()
	var dbNow time.Time
	if err := db.Raw("SELECT NOW(3)").Scan(&dbNow).Error; err != nil {
		t.Fatalf("读取数据库时间: %v", err)
	}
	appNow := time.Now()
	for i := range rows {
		if rows[i].ScheduledAt.IsZero() || absDuration(rows[i].ScheduledAt.Sub(appNow)) < 5*time.Second {
			rows[i].ScheduledAt = dbNow.Add(-time.Second)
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

// absDuration 返回时长绝对值。
func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// migrateTable 用 Store 的 Migrate 建表：测试只关心表存在，不关心迁移细节。
func migrateTable(t *testing.T, db *gorm.DB, table string) {
	t.Helper()
	s, err := obstore.NewStore(&obstore.Config{Table: table})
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

// drainerDialector 是只提供方言名的空方言，用于构造期测试。
type drainerDialector struct{ name string }

func (d drainerDialector) Name() string                                 { return d.name }
func (drainerDialector) Initialize(*gorm.DB) error                      { return nil }
func (drainerDialector) Migrator(*gorm.DB) gorm.Migrator                { return nil }
func (drainerDialector) DataTypeOf(*schema.Field) string                { return "" }
func (drainerDialector) DefaultValueOf(*schema.Field) clause.Expression { return nil }
func (drainerDialector) BindVarTo(clause.Writer, *gorm.Statement, any)  {}
func (drainerDialector) QuoteTo(clause.Writer, string)                  {}
func (drainerDialector) Explain(sql string, vars ...any) string         { return sql }

// recordingLogger 记录日志调用，用于断言日志级别与消息。
type recordingLogger struct{ calls []string }

func (d *recordingLogger) Debug(msg string, args ...any) { d.calls = append(d.calls, "debug:"+msg) }
func (d *recordingLogger) Info(msg string, args ...any)  { d.calls = append(d.calls, "info:"+msg) }
func (d *recordingLogger) Warn(msg string, args ...any)  { d.calls = append(d.calls, "warn:"+msg) }
func (d *recordingLogger) Error(msg string, args ...any) { d.calls = append(d.calls, "error:"+msg) }

// drainerTestDB 返回带 mysql 方言名的空连接，用于构造期校验测试。
func drainerTestDB() *gorm.DB {
	return &gorm.DB{Config: &gorm.Config{Dialector: drainerDialector{name: "mysql"}}}
}

// TestNewDrainerValidation 验证 cfg、db、publisher 缺失或配置非法时构造失败。
func TestNewDrainerValidation(t *testing.T) {
	pub := publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil })
	if _, err := NewDrainer(nil, drainerTestDB(), pub); err == nil {
		t.Fatal("nil cfg 应报错")
	}
	if _, err := NewDrainer(drainerCfg("orders_outbox"), nil, pub); err == nil {
		t.Fatal("nil db 应报错")
	}
	if _, err := NewDrainer(drainerCfg("orders_outbox"), drainerTestDB(), nil); err == nil {
		t.Fatal("nil publisher 应报错")
	}
	bad := drainerCfg("orders_outbox")
	bad.Route = ""
	if _, err := NewDrainer(bad, drainerTestDB(), pub); err == nil {
		t.Fatal("route 为空应报错")
	}
	// newDrainer 是测试缝：nil cfg 与 nil store 都属于调用方错误，也要明确报错。
	if _, err := newDrainer(nil, drainerTestDB(), &fakeStore{}, pub); err == nil {
		t.Fatal("nil cfg 应报错")
	}
	if _, err := newDrainer(drainerCfg("orders_outbox"), drainerTestDB(), nil, pub); err == nil {
		t.Fatal("nil storeAPI 应报错")
	}
	if _, err := newDrainer(drainerCfg("bad_table"), drainerTestDB(), &fakeStore{}, pub); err == nil {
		t.Fatal("非法表名应报错")
	}
	if _, err := NewDrainer(drainerCfg("bad_table"), drainerTestDB(), pub); err == nil {
		t.Fatal("非法表名应报错")
	}
}

// TestDrainerAllSuccess 是集成测试：真实 MySQL 行和假 publish.Publisher，验证成功即删。
func TestDrainerAllSuccess(t *testing.T) {
	db, table := setupTable(t)
	insertMessages(t, db, table,
		obstore.Model{Route: "r", Payload: []byte("1"), ScheduledAt: time.Now()},
		obstore.Model{Route: "r", Payload: []byte("2"), ScheduledAt: time.Now()})

	var mu sync.Mutex
	var sent int
	pub := publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
		mu.Lock()
		sent += len(msgs)
		mu.Unlock()
		return make([]error, len(msgs))
	})
	d, err := NewDrainer(drainerCfg(table), db, pub)
	if err != nil {
		t.Fatal(err)
	}
	n, err := d.RunOnce(context.Background())
	if err != nil || n != 2 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
	if sent != 2 {
		t.Fatalf("sent=%d", sent)
	}
	if c := countRows(t, db, table, "1 = 1"); c != 0 {
		t.Fatalf("成功行未删除: %d", c)
	}
}

// TestDrainerWritebackDetachedFromCancel 验证 Run 被取消后，在途批次的写回仍使用独立预算。
func TestDrainerWritebackDetachedFromCancel(t *testing.T) {
	store := &fakeStore{msgs: []*message.Message{{ID: 1, Route: "r", Attempts: 1, Payload: []byte("x")}}}
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{nil}
	}))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := d.dispatchOnce(ctx, 0, "r"); err != nil {
		t.Fatal(err)
	}
	if store.deleteCtxErr != nil {
		t.Fatalf("写回 ctx 被取消: %v", store.deleteCtxErr)
	}
}

// TestDrainerPartialFailure 是集成测试：真实 MySQL 上验证成功行删除、失败行退避。
func TestDrainerPartialFailure(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table,
		obstore.Model{Route: "r", Payload: []byte("ok"), ScheduledAt: time.Now()},
		obstore.Model{Route: "r", Payload: []byte("fail"), ScheduledAt: time.Now()})

	pub := publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
		errs := make([]error, len(msgs))
		for i := range msgs {
			if msgs[i].ID == ids[1] {
				errs[i] = errors.New("downstream down")
			}
		}
		return errs
	})
	d, err := NewDrainer(drainerCfg(table), db, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c := countRows(t, db, table, "id = ?", ids[0]); c != 0 {
		t.Fatal("成功行应删除")
	}
	var attempts int32
	var scheduled time.Time
	var lastErr *string
	if err := db.Table(table).Select("attempts, scheduled_at, last_error").Where("id = ?", ids[1]).Row().Scan(&attempts, &scheduled, &lastErr); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || !scheduled.After(time.Now()) || lastErr == nil || *lastErr == "" {
		t.Fatalf("失败行 attempts=%d scheduled=%v lastErr=%v", attempts, scheduled, lastErr)
	}
}

// TestDrainerPermanentAndMaxAttempts 是集成测试：真实 MySQL 上验证永久失败和达到重试上限都进入死信。
func TestDrainerPermanentAndMaxAttempts(t *testing.T) {
	db, table := setupTable(t)
	ids := insertMessages(t, db, table,
		obstore.Model{Route: "r", Payload: []byte("perm"), ScheduledAt: time.Now()},
		obstore.Model{Route: "r", Payload: []byte("max"), ScheduledAt: time.Now(), Attempts: 2})

	pub := publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
		errs := make([]error, len(msgs))
		for i := range msgs {
			if msgs[i].ID == ids[0] {
				errs[i] = publish.Permanent(errors.New("bad record"))
			} else {
				errs[i] = errors.New("temporary")
			}
		}
		return errs
	})
	d, err := NewDrainer(drainerCfg(table), db, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if c := countRows(t, db, table, "dead_at IS NOT NULL"); c != 2 {
		t.Fatalf("死信数 = %d, want 2", c)
	}
}

// TestDrainerPublishTimeout 是集成测试：真实 MySQL 上验证 publish.Publisher 响应 ctx 超时后按可重试失败退避。
func TestDrainerPublishTimeout(t *testing.T) {
	db, table := setupTable(t)
	insertMessages(t, db, table, obstore.Model{Route: "r", Payload: []byte("slow"), ScheduledAt: time.Now()})
	cfg := drainerCfg(table)
	cfg.PublishTimeout = 50 * time.Millisecond
	cfg.Lease = time.Second
	pub := publish.PublishFunc(func(ctx context.Context, msgs []*message.Message) []error {
		<-ctx.Done()
		errs := make([]error, len(msgs))
		for i := range errs {
			errs[i] = ctx.Err()
		}
		return errs
	})
	d, err := NewDrainer(cfg, db, pub)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	if _, err := d.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) > time.Second {
		t.Fatalf("超时未生效: %s", time.Since(start))
	}
	var locked *time.Time
	if err := db.Table(table).Select("locked_until").Row().Scan(&locked); err != nil {
		t.Fatal(err)
	}
	if locked != nil {
		t.Fatal("超时失败后应清租约")
	}
}

// TestDrainerWake 是集成测试：真实 MySQL 和 MemoryNotifySubscriber，验证唤醒早于 IdleInterval。
func TestDrainerWake(t *testing.T) {
	db, table := setupTable(t)
	notifier := notify.NewMemoryNotifySubscriber()
	published := make(chan struct{}, 1)
	pub := publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
		select {
		case published <- struct{}{}:
		default:
		}
		return make([]error, len(msgs))
	})
	cfg := drainerCfg(table)
	cfg.IdleInterval = 10 * time.Second
	d, err := NewDrainer(cfg, db, pub, WithSubscriber(notifier))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	time.Sleep(100 * time.Millisecond)

	insertMessages(t, db, table, obstore.Model{Route: "r", Payload: []byte("wake"), ScheduledAt: time.Now()})
	_ = notifier.Notify(context.Background(), table)
	select {
	case <-published:
	case <-time.After(2 * time.Second):
		t.Fatal("唤醒未生效（仍在 10s 轮询间隔内）")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run 未及时退出")
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestDrainerCtxCancel 是集成测试：真实 MySQL 上验证 Run 随 ctx 取消返回。
func TestDrainerCtxCancel(t *testing.T) {
	db, table := setupTable(t)
	cfg := drainerCfg(table)
	cfg.IdleInterval = 10 * time.Second
	d, err := NewDrainer(cfg, db, publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("ctx 取消后 Run 未返回")
	}
}

// TestDrainerFullBatchFailureBackoff 验证满批但全失败时按 MinRetryInterval 退避，避免空转。
func TestDrainerFullBatchFailureBackoff(t *testing.T) {
	store := &fakeStore{msgs: []*message.Message{{ID: 1, Route: "r", Attempts: 1, Payload: []byte("x")}}}
	calls := 0
	pub := publish.PublishFunc(func(context.Context, []*message.Message) []error {
		calls++
		return []error{errors.New("fast fail")}
	})
	cfg := drainerCfg("orders_outbox")
	cfg.BatchSize = 1
	cfg.MinRetryInterval = 50 * time.Millisecond
	cfg.Workers = 1
	d, err := newDrainer(cfg, nil, store, pub)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 320*time.Millisecond)
	defer cancel()
	_ = d.Run(ctx)
	if calls > 9 {
		t.Fatalf("满批快速失败连打: %d 次", calls)
	}
	if calls < 3 {
		t.Fatalf("调用次数过少: %d", calls)
	}
}

// TestDrainerClaimErrorDoesNotExit 验证领取持续失败时 Run 仍运行并持续重试。
func TestDrainerClaimErrorDoesNotExit(t *testing.T) {
	store := &fakeStore{err: errors.New("db down")}
	cfg := drainerCfg("orders_outbox")
	cfg.ErrorInterval = 10 * time.Millisecond
	d, err := newDrainer(cfg, nil, store, publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_ = d.Run(ctx)
	if store.claims < 2 {
		t.Fatalf("claims = %d", store.claims)
	}
}

// TestDrainerDeadLetterStoreFailureNoAlert 验证死信写库失败不会记录死信。
func TestDrainerDeadLetterStoreFailureNoAlert(t *testing.T) {
	store := &fakeStore{
		msgs:    []*message.Message{{ID: 1, Route: "r", Attempts: 1}},
		deadErr: errors.New("db write failed"),
	}
	pub := publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{publish.Permanent(errors.New("bad"))}
	})
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.dead) != 0 {
		t.Fatalf("dead = %+v, want empty", store.dead)
	}
}

// TestDrainerRunTwice 验证 Run 只能启动一次，第二次立即报错。
func TestDrainerRunTwice(t *testing.T) {
	store := &fakeStore{}
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { _ = d.Run(ctx) }()
	time.Sleep(20 * time.Millisecond)
	if err := d.Run(context.Background()); err == nil {
		t.Fatal("第二次 Run 应报错")
	}
	cancel()
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestFakeStoreRunOnceEmpty 验证 RunOnce 无消息时返回 0。
func TestFakeStoreRunOnceEmpty(t *testing.T) {
	store := &fakeStore{}
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	n, err := d.RunOnce(context.Background())
	if err != nil || n != 0 {
		t.Fatalf("RunOnce = %d, %v", n, err)
	}
}

// TestRunOnceUsesConfigRoute 验证 RunOnce 使用 Config.Route。
func TestRunOnceUsesConfigRoute(t *testing.T) {
	store := &fakeStore{}
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if store.lastClaim == nil || store.lastClaim.Route != "r" {
		t.Fatalf("Claim route = %+v, want r", store.lastClaim)
	}
}

// TestRunOnceRouteUsesOverride 验证 RunOnceRoute 会把 route 覆盖值传给 Claim，空值表示所有 route。
func TestRunOnceRouteUsesOverride(t *testing.T) {
	store := &fakeStore{}
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.RunOnceRoute(context.Background(), ""); err != nil {
		t.Fatal(err)
	}
	if store.lastClaim == nil || store.lastClaim.Route != "" {
		t.Fatalf("Claim route = %+v, want empty", store.lastClaim)
	}
	if _, err := d.RunOnceRoute(context.Background(), "other"); err != nil {
		t.Fatal(err)
	}
	if store.lastClaim == nil || store.lastClaim.Route != "other" {
		t.Fatalf("Claim route = %+v, want other", store.lastClaim)
	}
}

// TestFanoutAndNonBlocking 验证 fanout 向每个 worker 投递且满通道不阻塞。
func TestFanoutAndNonBlocking(t *testing.T) {
	d := &Drainer{wakeChs: []chan struct{}{
		make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1),
	}}
	// 预先填满第 3 个通道：fanout 不能阻塞。
	d.wakeChs[2] <- struct{}{}
	d.wg.Add(1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	src := make(chan struct{}, 1)
	go d.fanout(ctx, src)
	src <- struct{}{}
	for i := range 2 {
		select {
		case <-d.wakeChs[i]:
		case <-time.After(time.Second):
			t.Fatalf("worker %d 未收到唤醒", i)
		}
	}
	// 再发一次，仍然不阻塞（通道已满）。
	src <- struct{}{}
	time.Sleep(20 * time.Millisecond)
	cancel()
	d.wg.Wait()
}

// TestDrainerDeleteAndRetryStoreErrors 验证写回删除和退避失败时只记错误日志，不中断本轮。
func TestDrainerDeleteAndRetryStoreErrors(t *testing.T) {
	cases := []struct {
		name  string
		setup func(*fakeStore)
		pub   publish.Publisher
	}{
		{
			name:  "delete error",
			setup: func(f *fakeStore) { f.deleteErr = errors.New("delete failed") },
			pub:   publish.PublishFunc(func(context.Context, []*message.Message) []error { return []error{nil} }),
		},
		{
			name:  "retry error",
			setup: func(f *fakeStore) { f.retryErr = errors.New("retry failed") },
			pub: publish.PublishFunc(func(context.Context, []*message.Message) []error {
				return []error{errors.New("publish failed")}
			}),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{msgs: []*message.Message{{ID: 1, Route: "r", Attempts: 1}}}
			tc.setup(store)
			d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, tc.pub)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := d.RunOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestDrainerPublisherContractViolations 验证 publish.Publisher panic 或返回长度不符时，整批都按可重试失败处理。
func TestDrainerPublisherContractViolations(t *testing.T) {
	cases := []struct {
		name string
		pub  publish.Publisher
	}{
		{
			name: "panic",
			pub: publish.PublishFunc(func(context.Context, []*message.Message) []error {
				panic("boom")
			}),
		},
		{
			name: "wrong length",
			pub:  publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{msgs: []*message.Message{
				{ID: 1, Route: "r", Attempts: 1},
				{ID: 2, Route: "r", Attempts: 1},
			}}
			d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, tc.pub)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := d.RunOnce(context.Background()); err != nil {
				t.Fatal(err)
			}
			if len(store.deleted) != 0 {
				t.Fatalf("失败消息不应删除: %v", store.deleted)
			}
			if len(store.retries) != 2 {
				t.Fatalf("应逐条写回两次退避: %+v", store.retries)
			}
			for i, retry := range store.retries {
				if len(retry.ids) != 1 || retry.ids[0] != int64(i+1) {
					t.Fatalf("第 %d 次退避应按单条写回: %+v", i, retry)
				}
			}
		})
	}
}

// TestDrainerCloseBeforeRun 验证 Close 在 Run 之前调用是安全的空操作。
func TestDrainerCloseBeforeRun(t *testing.T) {
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, &fakeStore{},
		publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("Close before Run = %v", err)
	}
}

// TestDrainerPublisherContractFailures 是集成测试：真实 MySQL 上验证 publish.Publisher panic/长度不符会退避而不是删行。
func TestDrainerPublisherContractFailures(t *testing.T) {
	cases := []struct {
		name string
		pub  publish.Publisher
	}{
		{name: "panic", pub: publish.PublishFunc(func(context.Context, []*message.Message) []error { panic("boom") })},
		{name: "wrong length", pub: publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil })},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, table := setupTable(t)
			ids := insertMessages(t, db, table, obstore.Model{Route: "r", Payload: []byte("x"), ScheduledAt: time.Now()})
			d, err := NewDrainer(drainerCfg(table), db, tc.pub)
			if err != nil {
				t.Fatal(err)
			}
			if n, err := d.RunOnce(context.Background()); err != nil || n != 1 {
				t.Fatalf("RunOnce = %d, %v", n, err)
			}
			if c := countRows(t, db, table, "id = ?", ids[0]); c != 1 {
				t.Fatalf("失败消息不应删除，行数 = %d", c)
			}
			var attempts int32
			var scheduled time.Time
			var lastErr *string
			var locked *time.Time
			if err := db.Table(table).Select("attempts, scheduled_at, last_error, locked_until").
				Where("id = ?", ids[0]).Row().Scan(&attempts, &scheduled, &lastErr, &locked); err != nil {
				t.Fatal(err)
			}
			if attempts != 1 || !scheduled.After(time.Now()) || locked != nil || lastErr == nil || *lastErr == "" {
				t.Fatalf("attempts=%d scheduled=%v locked=%v lastErr=%v", attempts, scheduled, locked, lastErr)
			}
		})
	}
}

// TestDrainerPerMessageCauses 验证单条写回时，每条消息保留自己的 last_error，而不是组内首条错误。
func TestDrainerPerMessageCauses(t *testing.T) {
	store := &fakeStore{msgs: []*message.Message{
		{ID: 1, Route: "r", Attempts: 1},
		{ID: 2, Route: "r", Attempts: 1},
	}}
	pub := publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{errors.New("first"), errors.New("second")}
	})
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, pub)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.RunOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(store.retries) != 2 {
		t.Fatalf("retries = %+v", store.retries)
	}
	if got := store.retries[0].cause; got == nil || got.Error() != "first" {
		t.Fatalf("id=1 cause = %v", got)
	}
	if got := store.retries[1].cause; got == nil || got.Error() != "second" {
		t.Fatalf("id=2 cause = %v", got)
	}
}

// TestDrainerSingleRowFailuresAreIsolated 验证退避和死信的单条写回失败不会阻断其他消息。
func TestDrainerSingleRowFailuresAreIsolated(t *testing.T) {
	t.Run("retry", func(t *testing.T) {
		store := &fakeStore{
			msgs:       []*message.Message{{ID: 1, Route: "r", Attempts: 1}, {ID: 2, Route: "r", Attempts: 1}},
			retryErrID: 1,
		}
		pub := publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
			return []error{errors.New("e1"), errors.New("e2")}
		})
		d, err := newDrainer(drainerCfg("orders_outbox"), nil, store, pub)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(store.retries) != 1 || store.retries[0].ids[0] != 2 {
			t.Fatalf("retries = %+v", store.retries)
		}
	})

	t.Run("dead", func(t *testing.T) {
		store := &fakeStore{
			msgs:      []*message.Message{{ID: 1, Route: "r", Attempts: 1}, {ID: 2, Route: "r", Attempts: 1}},
			deadErrID: 1,
		}
		cfg := drainerCfg("orders_outbox")
		cfg.MaxAttempts = 1
		pub := publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
			return []error{publish.Permanent(errors.New("e1")), publish.Permanent(errors.New("e2"))}
		})
		d, err := newDrainer(cfg, nil, store, pub)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.RunOnce(context.Background()); err != nil {
			t.Fatal(err)
		}
		if len(store.dead) != 1 || store.dead[0].ids[0] != 2 {
			t.Fatalf("dead = %+v", store.dead)
		}
	})
}

// TestDrainerSubscriberWakesWorker 验证 WithSubscriber 接线后，通知能把睡在 IdleInterval 里的 worker 叫醒。
func TestDrainerSubscriberWakesWorker(t *testing.T) {
	store := &fakeStore{}
	mem := notify.NewMemoryNotifySubscriber()
	cfg := drainerCfg("orders_outbox")
	cfg.Workers = 1
	cfg.IdleInterval = time.Hour
	d, err := newDrainer(cfg, nil, store,
		publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }),
		WithSubscriber(mem))
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	<-d.ready

	// 第一轮领取后 worker 会睡 1 小时；此时唤醒应立刻触发第二次领取。
	waitForClaims(t, store, 1)
	if err := mem.Notify(context.Background(), cfg.Table); err != nil {
		t.Fatal(err)
	}
	waitForClaims(t, store, 2)

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run 未及时退出")
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// TestDrainerCloseCanceledContext 验证 Close 的等待受调用方 ctx 约束。
func TestDrainerCloseCanceledContext(t *testing.T) {
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, &fakeStore{},
		publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- d.Run(ctx) }()
	<-d.ready

	closeCtx, closeCancel := context.WithCancel(context.Background())
	closeCancel()
	if err := d.Close(closeCtx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Close(canceled ctx) = %v, want context.Canceled", err)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run 未及时退出")
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("Close 应幂等成功: %v", err)
	}
}

// TestDrainerSleepOrWake 验证有/无订阅通道时定时器、ctx 与唤醒通道的三条路径。
func TestDrainerSleepOrWake(t *testing.T) {
	for _, d := range []*Drainer{
		{},
		{wakeChs: []chan struct{}{make(chan struct{}, 1)}},
	} {
		if !d.sleepOrWake(context.Background(), time.Millisecond, 0) {
			t.Fatal("定时器到期应返回 true")
		}
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if d.sleepOrWake(ctx, time.Hour, 0) {
			t.Fatal("ctx 取消应返回 false")
		}
	}

	d := &Drainer{wakeChs: []chan struct{}{make(chan struct{}, 1)}}
	d.wakeChs[0] <- struct{}{}
	if !d.sleepOrWake(context.Background(), time.Hour, 0) {
		t.Fatal("唤醒通道有信号时应立即返回 true")
	}
}

// TestDrainerFanoutStopsOnClosedSource 验证唤醒源关闭时 fanout 退出，不泄漏 goroutine。
func TestDrainerFanoutStopsOnClosedSource(t *testing.T) {
	d := &Drainer{wakeChs: []chan struct{}{make(chan struct{}, 1)}}
	src := make(chan struct{})
	d.wg.Add(1)
	go d.fanout(context.Background(), src)
	close(src)

	finished := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("源通道关闭后 fanout 未退出")
	}
}

// waitForClaims 等待 fakeStore 的 Claim 次数达到 want，超时则失败。
func waitForClaims(t *testing.T, store *fakeStore, want int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for store.claimCount() < want {
		if time.Now().After(deadline) {
			t.Fatalf("Claim 次数 = %d, want >= %d", store.claimCount(), want)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestDrainerCloseStopsRun 验证 Close 主动停机时 Run 返回 context.Canceled。
func TestDrainerCloseStopsRun(t *testing.T) {
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, &fakeStore{},
		publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- d.Run(context.Background()) }()
	<-d.ready

	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("Close = %v", err)
	}
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Run = %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close 后 Run 未返回")
	}
}

// TestDrainerCanceledContext 验证父 ctx 已取消时 Run 立即返回 ctx.Err()。
func TestDrainerCanceledContext(t *testing.T) {
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, &fakeStore{},
		publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.Run(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run(canceled ctx) = %v, want context.Canceled", err)
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatalf("Close = %v", err)
	}
}

// TestDrainerFullBatchSuccessNoSleep 验证满批且全成功时立即进入下一轮，不等待 IdleInterval。
func TestDrainerFullBatchSuccessNoSleep(t *testing.T) {
	store := &fakeStore{msgs: []*message.Message{{ID: 1, Route: "r", Attempts: 1}}}
	cfg := drainerCfg("orders_outbox")
	cfg.BatchSize = 1
	cfg.Workers = 1
	cfg.IdleInterval = time.Hour
	d, err := newDrainer(cfg, nil, store,
		publish.PublishFunc(func(context.Context, []*message.Message) []error { return []error{nil} }))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	_ = d.Run(ctx)
	if got := store.claimCount(); got < 2 {
		t.Fatalf("Claim 次数 = %d, 满批成功后应立即再领取", got)
	}
}
