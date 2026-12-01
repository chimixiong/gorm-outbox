package drain

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
)

// TestBackoffDeterministic 验证指数退避在固定抖动下的序列和封顶。
func TestBackoffDeterministic(t *testing.T) {
	identity := func(d time.Duration) time.Duration { return d }
	cases := []struct {
		attempts int32
		want     time.Duration
	}{
		{0, time.Second},
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{5, 16 * time.Second},
		{6, 30 * time.Second},
		{100, 30 * time.Second},
		{1 << 30, 30 * time.Second},
	}
	for _, c := range cases {
		got := backoff(time.Second, 30*time.Second, c.attempts, identity)
		if got != c.want {
			t.Errorf("backoff(attempts=%d) = %s, want %s", c.attempts, got, c.want)
		}
	}
}

// TestBackoffJitterRange 验证 equal jitter 落在 d/2 到 d 区间。
func TestBackoffJitterRange(t *testing.T) {
	base := 8 * time.Second
	for i := 0; i < 100; i++ {
		got := backoff(time.Second, time.Minute, 4, nil) // 8s
		if got < base/2 || got >= base {
			t.Fatalf("jitter 越界: %s", got)
		}
	}
}

// TestPlanSettleClassificationAndOrder 验证成功、重试、死信分类，并保持输入消息顺序。
func TestPlanSettleClassificationAndOrder(t *testing.T) {
	permanent := errors.New("bad record")
	msgs := []*message.Message{
		{ID: 1, Attempts: 1},
		{ID: 2, Attempts: 2},
		{ID: 3, Attempts: 1},
		{ID: 4, Attempts: 4},
		{ID: 5, Attempts: 3},
		{ID: 6, Attempts: 3},
	}
	errs := []error{
		nil,
		errors.New("temporary"),
		errors.New("temporary"),
		publish.Permanent(permanent),
		nil,
		errors.New("temporary"),
	}
	opts := &planOpts{
		MaxAttempts: 3,
		Base:        time.Second,
		Max:         time.Minute,
		Jitter:      func(d time.Duration) time.Duration { return d },
	}
	plan := planSettle(msgs, errs, opts)

	if len(plan.done) != 2 || plan.done[0] != 1 || plan.done[1] != 5 {
		t.Fatalf("done = %v", plan.done)
	}
	if len(plan.retries) != 2 {
		t.Fatalf("retries = %d, want 2: %+v", len(plan.retries), plan.retries)
	}
	// 保持输入顺序：id 2（attempts 2，delay 2s）、id 3（attempts 1，delay 1s）。
	if plan.retries[0].msg.ID != 2 || plan.retries[0].msg.Attempts != 2 || plan.retries[0].delay != 2*time.Second {
		t.Fatalf("retry[0] = %+v", plan.retries[0])
	}
	if plan.retries[1].msg.ID != 3 || plan.retries[1].msg.Attempts != 1 || plan.retries[1].delay != time.Second {
		t.Fatalf("retry[1] = %+v", plan.retries[1])
	}
	// 死信同样保持输入顺序：id 4（Permanent）、id 6（达上限）。
	if len(plan.dead) != 2 {
		t.Fatalf("dead = %d, want 2", len(plan.dead))
	}
	if plan.dead[0].msg.ID != 4 || plan.dead[0].msg.Attempts != 4 {
		t.Fatalf("dead[0] = %+v", plan.dead[0])
	}
	if plan.dead[1].msg.ID != 6 || plan.dead[1].msg.Attempts != 3 {
		t.Fatalf("dead[1] = %+v", plan.dead[1])
	}
	if !publish.IsPermanent(plan.dead[0].err) {
		t.Fatalf("dead cause 未保留 Permanent: %v", plan.dead[0].err)
	}
}

// TestPlanSettleSameAttemptsRetainsEachError 验证同一 attempts 的每条消息保留自己的错误和退避。
func TestPlanSettleSameAttemptsRetainsEachError(t *testing.T) {
	msgs := []*message.Message{{ID: 1, Attempts: 2}, {ID: 2, Attempts: 2}, {ID: 3, Attempts: 2}}
	errs := []error{errors.New("a"), errors.New("b"), errors.New("c")}
	opts := &planOpts{MaxAttempts: 10, Base: time.Second, Max: time.Minute,
		Jitter: func(d time.Duration) time.Duration { return d }}
	plan := planSettle(msgs, errs, opts)
	if len(plan.retries) != 3 {
		t.Fatalf("retries = %d, want 3", len(plan.retries))
	}
	wantErrs := []string{"a", "b", "c"}
	for i, a := range plan.retries {
		if a.msg.ID != int64(i+1) || a.msg.Attempts != 2 || a.delay != 2*time.Second {
			t.Fatalf("retry[%d] = %+v", i, a)
		}
		if a.err.Error() != wantErrs[i] {
			t.Fatalf("retry[%d] err = %v", i, a.err)
		}
	}
}

// TestPlanSettleMissingResults 验证 publish.Publisher 少返回结果时，缺失项按可重试失败处理，不丢消息。
func TestPlanSettleMissingResults(t *testing.T) {
	msgs := []*message.Message{{ID: 1, Attempts: 1}, {ID: 2, Attempts: 1}}
	plan := planSettle(msgs, []error{nil}, &planOpts{
		MaxAttempts: 3, Base: time.Second, Max: time.Minute,
		Jitter: func(d time.Duration) time.Duration { return d },
	})
	if len(plan.done) != 1 || plan.done[0] != 1 {
		t.Fatalf("done = %v", plan.done)
	}
	if len(plan.retries) != 1 || plan.retries[0].msg.ID != 2 {
		t.Fatalf("缺失结果未按失败处理: %+v", plan.retries)
	}
	if !strings.Contains(plan.retries[0].err.Error(), "缺少第 1 条") {
		t.Fatalf("cause = %v", plan.retries[0].err)
	}
}

// TestSafePublishPanicAndLength 验证 panic 转逐条错误、部分结果对齐、缺失项补错、多余结果忽略。
func TestSafePublishPanicAndLength(t *testing.T) {
	msgs := []*message.Message{{ID: 1}, {ID: 2}}
	errs := safePublish(context.Background(), publish.PublishFunc(func(context.Context, []*message.Message) []error {
		panic("boom")
	}), msgs)
	if len(errs) != 2 || errs[0] == nil || errs[1] == nil {
		t.Fatalf("panic: %v", errs)
	}

	errs = safePublish(context.Background(), publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{errors.New("only one")}
	}), msgs)
	if len(errs) != 2 || errs[0] == nil || errs[1] == nil {
		t.Fatalf("length mismatch (short): %v", errs)
	}

	errs = safePublish(context.Background(), publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{nil}
	}), msgs)
	if len(errs) != 2 || errs[0] != nil || errs[1] == nil {
		t.Fatalf("length mismatch (short, aligned): %v", errs)
	}

	errs = safePublish(context.Background(), publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{nil, errors.New("x"), errors.New("extra")}
	}), msgs)
	if len(errs) != 2 || errs[0] != nil || errs[1] == nil {
		t.Fatalf("length mismatch (long, aligned): %v", errs)
	}

	errs = safePublish(context.Background(), publish.PublishFunc(func(context.Context, []*message.Message) []error {
		return []error{nil, errors.New("x")}
	}), msgs)
	if errs[0] != nil || errs[1] == nil {
		t.Fatalf("normal: %v", errs)
	}
}

// TestJitterSmallDurations 验证抖动在极小 duration 下仍不越界，避免除零或负值。
func TestJitterSmallDurations(t *testing.T) {
	for _, d := range []time.Duration{0, time.Nanosecond} {
		if got := jitter(d); got != d {
			t.Errorf("jitter(%s) = %s, want unchanged", d, got)
		}
	}
	for i := 0; i < 100; i++ {
		if got := jitter(2 * time.Nanosecond); got < time.Nanosecond || got >= 2*time.Nanosecond {
			t.Fatalf("jitter(2ns) 越界: %s", got)
		}
	}
}

// TestPublishFailureLogLimit 验证单轮失败日志只展示前 5 条，并额外记一条汇总。
func TestPublishFailureLogLimit(t *testing.T) {
	const total = 7
	msgs := make([]*message.Message, total)
	for i := range msgs {
		msgs[i] = &message.Message{ID: int64(i + 1), Route: "r", Attempts: 1}
	}
	d, err := newDrainer(drainerCfg("orders_outbox"), nil, &fakeStore{},
		publish.PublishFunc(func(context.Context, []*message.Message) []error {
			errs := make([]error, len(msgs))
			for i := range errs {
				errs[i] = errors.New("downstream failed")
			}
			return errs
		}))
	if err != nil {
		t.Fatal(err)
	}
	logger := &recordingLogger{}
	d.logger = logger

	d.publish(context.Background(), msgs)

	var perMessage, summary int
	for _, call := range logger.calls {
		switch call {
		case "warn:outbox: 消息投递失败":
			perMessage++
		case "warn:outbox: 本轮投递失败较多，仅展示前 5 条":
			summary++
		}
	}
	if perMessage != 5 || summary != 1 {
		t.Fatalf("失败日志条数 = %d 条明细 + %d 条汇总，日志: %v", perMessage, summary, logger.calls)
	}
}

// TestApplyPlanDeadLetterNoRowsNoAlert 验证死信 UPDATE 未命中时只跳过，不记录死信告警。
func TestApplyPlanDeadLetterNoRowsNoAlert(t *testing.T) {
	cases := []struct {
		name    string
		noRows  bool
		wantLog bool
	}{
		{name: "no rows", noRows: true, wantLog: false},
		{name: "updated", noRows: false, wantLog: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeStore{deadNoRows: tc.noRows}
			d, err := newDrainer(drainerCfg("orders_outbox"), nil, store,
				publish.PublishFunc(func(context.Context, []*message.Message) []error { return nil }))
			if err != nil {
				t.Fatal(err)
			}
			logger := &recordingLogger{}
			d.logger = logger
			d.applyPlan(context.Background(), &settlePlan{
				dead: []settleAction{{msg: &message.Message{ID: 1, Attempts: 1}, err: errors.New("bad")}},
			}, 0)

			if len(store.dead) != 1 {
				t.Fatalf("DeadLetter 调用次数 = %d", len(store.dead))
			}
			var logged bool
			for _, call := range logger.calls {
				if call == "error:outbox: 消息进入死信" {
					logged = true
				}
			}
			if logged != tc.wantLog {
				t.Fatalf("死信日志 = %v, want %v, logs: %v", logged, tc.wantLog, logger.calls)
			}
		})
	}
}
