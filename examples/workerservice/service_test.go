package workerservice

import (
	"context"
	"testing"
	"time"

	"github.com/chimixiong/gorm-outbox/internal/testdb"
	"github.com/chimixiong/gorm-outbox/outbox/drain"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"github.com/chimixiong/gorm-outbox/outbox/write"
	"gorm.io/gorm"
)

// newTestDrainer 建表、写入一条消息并返回 Drainer 与首次投递信号。
func newTestDrainer(t *testing.T, table string) (*drain.Drainer, <-chan struct{}) {
	t.Helper()
	db := testdb.Open(t)
	_ = db.Migrator().DropTable(table)
	t.Cleanup(func() { _ = db.Migrator().DropTable(table) })

	w, err := write.NewWriter(&write.Config{Table: table})
	if err != nil {
		t.Fatal(err)
	}
	if err := w.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if err := db.Transaction(func(tx *gorm.DB) error {
		return w.Insert(context.Background(), tx, message.NewMessage([]byte("x"),
			message.WithRoute("r")))
	}); err != nil {
		t.Fatal(err)
	}

	published := make(chan struct{}, 1)
	d, err := drain.NewDrainer(&drain.Config{
		Table:        table,
		Route:        "r",
		IdleInterval: time.Hour,
	}, db, publish.PublishFunc(func(_ context.Context, msgs []*message.Message) []error {
		select {
		case published <- struct{}{}:
		default:
		}
		return make([]error, len(msgs))
	}))
	if err != nil {
		t.Fatal(err)
	}
	return d, published
}

// TestRunShutsDownOnContextCancel 是集成测试：投递过消息后取消 ctx，Run 用独立 ctx 收尾并返回 nil。
func TestRunShutsDownOnContextCancel(t *testing.T) {
	d, published := newTestDrainer(t, "t_workerservice_cancel_outbox")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, d, time.Second) }()

	select {
	case <-published:
	case <-time.After(2 * time.Second):
		t.Fatal("Drainer 未开始投递")
	}
	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run 未及时返回")
	}
}

// TestRunReturnsDrainerError 是集成测试：Drainer.Run 返回错误时 Run 原样返回，不吞错。
func TestRunReturnsDrainerError(t *testing.T) {
	d, published := newTestDrainer(t, "t_workerservice_error_outbox")
	runCtx, stop := context.WithCancel(context.Background())
	first := make(chan struct{}, 1)
	go func() {
		_ = d.Run(runCtx)
		first <- struct{}{}
	}()

	select {
	case <-published:
	case <-time.After(2 * time.Second):
		t.Fatal("Drainer 未开始投递")
	}
	// 同一个 Drainer 再 Run 一次会立即返回错误，Run 应把它传出来。
	if err := Run(context.Background(), d, time.Second); err == nil {
		t.Fatal("Run 应返回 Drainer 的错误")
	}

	stop()
	select {
	case <-first:
	case <-time.After(2 * time.Second):
		t.Fatal("首次 Run 未退出")
	}
	if err := d.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}
