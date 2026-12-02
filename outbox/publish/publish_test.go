package publish

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/chimixiong/gorm-outbox/outbox/message"
)

var _ Publisher = PublishFunc(nil)

// ctxKey 是测试用的 context 键。
type ctxKey struct{}

// TestPublishFunc 验证函数适配器透传 ctx 和消息切片。
func TestPublishFunc(t *testing.T) {
	type payload struct{ n int }
	ctx := context.WithValue(context.Background(), ctxKey{}, payload{7})
	msgs := []*message.Message{{ID: 1}, {ID: 2}}

	var gotCtx context.Context
	var gotMsgs []*message.Message
	p := PublishFunc(func(c context.Context, m []*message.Message) []error {
		gotCtx, gotMsgs = c, m
		return []error{nil, errors.New("boom")}
	})

	errs := p.Publish(ctx, msgs)
	if gotCtx != ctx {
		t.Fatal("Publish 未透传 ctx")
	}
	if len(gotMsgs) != 2 || gotMsgs[0] != msgs[0] || gotMsgs[1] != msgs[1] {
		t.Fatal("Publish 未透传消息切片")
	}
	if len(errs) != 2 || errs[0] != nil || errs[1] == nil {
		t.Fatalf("errs = %v", errs)
	}
}

// TestPublishEachResults 验证逐条调用顺序、成功、普通错误与 panic 的逐条归因。
func TestPublishEachResults(t *testing.T) {
	ctx := context.WithValue(context.Background(), ctxKey{}, "v")
	msgs := []*message.Message{{ID: 1}, {ID: 2}, {ID: 3}, {ID: 4}, {ID: 5}}
	boom := errors.New("boom")

	var seen []int64
	errs := PublishEach(ctx, msgs, func(c context.Context, m *message.Message) error {
		if c != ctx {
			t.Errorf("消息 %d 未收到原 ctx", m.ID)
		}
		seen = append(seen, m.ID)
		switch m.ID {
		case 2:
			panic("panic-2")
		case 3:
			return boom
		case 5:
			panic(errors.New("custom panic"))
		default:
			return nil
		}
	})

	if len(errs) != len(msgs) {
		t.Fatalf("len(errs) = %d, want %d", len(errs), len(msgs))
	}
	if errs[0] != nil || errs[3] != nil {
		t.Fatalf("成功项不应带错误: %v", errs)
	}
	if errs[1] == nil || !strings.Contains(errs[1].Error(), "publisher panic") {
		t.Fatalf("panic 未转成错误: %v", errs[1])
	}
	if errs[2] != boom {
		t.Fatalf("普通错误应原样返回: %v", errs[2])
	}
	if errs[4] == nil || !strings.Contains(errs[4].Error(), "custom panic") {
		t.Fatalf("error 值 panic 未转成错误: %v", errs[4])
	}
	wantSeen := []int64{1, 2, 3, 4, 5}
	for i := range wantSeen {
		if seen[i] != wantSeen[i] {
			t.Fatalf("调用顺序 = %v, want %v", seen, wantSeen)
		}
	}
}

// TestPublishEachEmpty 验证空消息不调用 fn，返回空错误切片。
func TestPublishEachEmpty(t *testing.T) {
	errs := PublishEach(context.Background(), nil, func(context.Context, *message.Message) error {
		t.Fatal("空切片不应调用 fn")
		return nil
	})
	if len(errs) != 0 {
		t.Fatalf("errs = %v", errs)
	}
}

// TestPublishEachStopsOnDoneContext 验证 ctx 已结束时不再调用 fn，剩余项全部返回 ctx.Err()。
func TestPublishEachStopsOnDoneContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	msgs := []*message.Message{{ID: 1}, {ID: 2}, {ID: 3}}
	calls := 0
	errs := PublishEach(ctx, msgs, func(context.Context, *message.Message) error {
		calls++
		return nil
	})
	if calls != 0 {
		t.Fatalf("fn 调用次数 = %d, want 0", calls)
	}
	if len(errs) != len(msgs) {
		t.Fatalf("len(errs) = %d, want %d", len(errs), len(msgs))
	}
	for i := range errs {
		if !errors.Is(errs[i], context.Canceled) {
			t.Errorf("errs[%d] = %v, want context.Canceled", i, errs[i])
		}
	}
}

// TestPublishEachChecksBetweenItems 验证 fn 中途取消 ctx 后，后续条目不再调用。
func TestPublishEachChecksBetweenItems(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	msgs := []*message.Message{{ID: 1}, {ID: 2}, {ID: 3}}
	var seen []int64
	errs := PublishEach(ctx, msgs, func(_ context.Context, m *message.Message) error {
		seen = append(seen, m.ID)
		if m.ID == 2 {
			cancel()
		}
		return nil
	})
	if len(seen) != 2 || seen[0] != 1 || seen[1] != 2 {
		t.Fatalf("fn 收到 %v, want [1 2]", seen)
	}
	if errs[0] != nil || errs[1] != nil {
		t.Fatalf("已调用条目应成功: %v", errs)
	}
	if !errors.Is(errs[2], context.Canceled) {
		t.Fatalf("errs[2] = %v, want context.Canceled", errs[2])
	}
}

// customError 是可被 errors.Is 识别的自定义错误。
type customError struct{ msg string }

func (e *customError) Error() string { return e.msg }

// TestPermanent 验证永久错误标记与 errors.Is/As 穿透。
func TestPermanent(t *testing.T) {
	if IsPermanent(nil) {
		t.Fatal("IsPermanent(nil) = true")
	}
	if got := Permanent(nil); got != nil {
		t.Fatalf("Permanent(nil) = %v", got)
	}

	root := &customError{msg: "root"}
	err := Permanent(root)
	if !IsPermanent(err) {
		t.Fatal("IsPermanent = false")
	}
	if !errors.Is(err, root) {
		t.Fatal("errors.Is 丢失根因")
	}
	var target *customError
	if !errors.As(err, &target) || target != root {
		t.Fatalf("errors.As 未取到根因: %v", target)
	}
	if got := err.Error(); got != "outbox: permanent: root" {
		t.Fatalf("Error() = %q", got)
	}

	// 普通错误不是永久失败。
	if IsPermanent(root) {
		t.Fatal("普通错误不应被判定为永久失败")
	}
	// 被 fmt.Errorf 再包一层仍可识别。
	wrapped := fmt.Errorf("outer: %w", err)
	if !IsPermanent(wrapped) {
		t.Fatal("IsPermanent 应穿透额外包装")
	}
	if !errors.Is(wrapped, root) {
		t.Fatal("errors.Is 应穿透额外包装")
	}
	// 重复包装仍是永久失败。
	twice := Permanent(err)
	if !IsPermanent(twice) || !errors.Is(twice, root) {
		t.Fatal("重复 Permanent 应保留根因")
	}
}

// ExamplePermanent 展示永久失败标记与根因判断。
func ExamplePermanent() {
	root := errors.New("record too large")
	err := Permanent(root)
	fmt.Println(IsPermanent(err), errors.Is(err, root))
	// Output: true true
}

// ExamplePublishEach 展示逐条投递时如何区分永久失败。
func ExamplePublishEach() {
	msgs := []*message.Message{{ID: 1, Route: "a"}, {ID: 2, Route: "b"}}
	errs := PublishEach(context.Background(), msgs, func(_ context.Context, msg *message.Message) error {
		if msg.Route == "b" {
			return Permanent(errors.New("bad route"))
		}
		return nil
	})
	fmt.Println(errs[0] == nil, IsPermanent(errs[1]))
	// Output: true true
}
