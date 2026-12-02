package handlerpublisher

import (
	"context"
	"testing"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
)

// TestPublish 验证 route 分发、成功、永久失败和缺失 handler 的逐条结果。
func TestPublish(t *testing.T) {
	var got []int64
	p := New(map[string]Handler{
		"a": func(_ context.Context, m *message.Message) error {
			got = append(got, m.ID)
			return nil
		},
		"b": func(context.Context, *message.Message) error {
			return publish.Permanent(context.DeadlineExceeded)
		},
	})
	errs := p.Publish(context.Background(), []*message.Message{
		{ID: 1, Route: "a"},
		{ID: 2, Route: "b"},
		{ID: 3, Route: "missing"},
	})
	if errs[0] != nil || !publish.IsPermanent(errs[1]) || !publish.IsPermanent(errs[2]) {
		t.Fatalf("errs = %v", errs)
	}
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("got = %v", got)
	}
}

// TestNewCopiesHandlerMap 验证构造后修改调用方 map 不影响 Publisher。
func TestNewCopiesHandlerMap(t *testing.T) {
	handlers := map[string]Handler{
		"a": func(context.Context, *message.Message) error { return nil },
	}
	p := New(handlers)
	delete(handlers, "a")
	handlers["b"] = func(context.Context, *message.Message) error { return nil }

	errs := p.Publish(context.Background(), []*message.Message{
		{ID: 1, Route: "a"},
		{ID: 2, Route: "b"},
	})
	if errs[0] != nil {
		t.Fatalf("拷贝后 a 仍应可用: %v", errs[0])
	}
	if !publish.IsPermanent(errs[1]) {
		t.Fatalf("构造后新增的 b 不应被注册: %v", errs[1])
	}
}

// TestPublishTemporaryAndPanic 验证普通 error 可重试，handler panic 被转成单条错误且不影响同批其他消息。
func TestPublishTemporaryAndPanic(t *testing.T) {
	boom := context.DeadlineExceeded
	p := New(map[string]Handler{
		"tmp":  func(context.Context, *message.Message) error { return boom },
		"boom": func(context.Context, *message.Message) error { panic("handler panic") },
		"ok":   func(context.Context, *message.Message) error { return nil },
	})
	errs := p.Publish(context.Background(), []*message.Message{
		{ID: 1, Route: "tmp"},
		{ID: 2, Route: "boom"},
		{ID: 3, Route: "ok"},
	})
	if errs[0] != boom {
		t.Fatalf("普通错误应原样返回: %v", errs[0])
	}
	if errs[1] == nil || publish.IsPermanent(errs[1]) {
		t.Fatalf("panic 应为可重试错误: %v", errs[1])
	}
	if errs[2] != nil {
		t.Fatalf("成功消息不应有错误: %v", errs[2])
	}
}
