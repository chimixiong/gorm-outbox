package otelprop

import (
	"context"
	"testing"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"go.opentelemetry.io/otel/trace"
)

// TestTraceRoundTrip 验证 traceparent 与 tracestate 的写入与恢复，无有效 span 时不写头。
func TestTraceRoundTrip(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	ts, err := trace.ParseTraceState("rojo=00f067aa0ba902b7,congo=t61rcWkgMzE")
	if err != nil {
		t.Fatal(err)
	}
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
		TraceState: ts,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	msg := message.NewMessage([]byte("x"), message.WithRoute("r"), WithTrace(ctx))
	var tp, gotTS string
	for _, h := range msg.Headers {
		switch h.Key {
		case "traceparent":
			tp = h.Value
		case "tracestate":
			gotTS = h.Value
		}
	}
	if want := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"; tp != want {
		t.Fatalf("traceparent = %q, want %q", tp, want)
	}
	if gotTS != ts.String() {
		t.Fatalf("tracestate = %q, want %q", gotTS, ts.String())
	}

	got := trace.SpanContextFromContext(ContextWithHeaders(context.Background(), msg.Headers))
	if !got.IsValid() || got.TraceID() != traceID || got.SpanID() != spanID || !got.IsSampled() {
		t.Fatalf("恢复的 span = %v", got)
	}
	if got.TraceState().String() != ts.String() {
		t.Fatalf("恢复的 tracestate = %q, want %q", got.TraceState().String(), ts.String())
	}

	// 没有有效 span 时不写头。
	m2 := message.NewMessage([]byte("x"), WithTrace(context.Background()))
	if len(m2.Headers) != 0 {
		t.Fatalf("不应写头: %+v", m2.Headers)
	}
}

// TestEachAndInvalidHeaders 验证 Each 复用上下文恢复逻辑，非法或大小写不同的 traceparent 被正确处理。
func TestEachAndInvalidHeaders(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	valid := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	msg := &message.Message{Headers: []message.Header{
		{Key: "other", Value: "ignored"},
		{Key: "TrAcEpArEnT", Value: valid},
	}}
	got := trace.SpanContextFromContext(Each(context.Background(), msg))
	if got.TraceID() != traceID || got.SpanID() != spanID || !got.IsSampled() {
		t.Fatalf("Each 恢复失败: %v", got)
	}

	unsampled := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"
	sc := trace.SpanContextFromContext(ContextWithHeaders(context.Background(),
		[]message.Header{{Key: "traceparent", Value: unsampled}}))
	if !sc.IsValid() || sc.IsSampled() {
		t.Fatalf("flags=00 应恢复为未采样: %v", sc)
	}

	for _, bad := range []string{
		"",
		"00-too-short",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"0g-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-xyz-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-xyz-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-zz",
		// W3C 要求 trace id 与 span id 非零。
		"00-00000000000000000000000000000000-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
	} {
		ctx := ContextWithHeaders(context.Background(), []message.Header{{Key: "traceparent", Value: bad}})
		if trace.SpanContextFromContext(ctx).IsValid() {
			t.Errorf("非法 traceparent 不应恢复 span: %q", bad)
		}
	}
}

// TestTraceparentForwardCompatibility 验证非 00 version 与保留 flag 位按 W3C 前向兼容规则处理。
func TestTraceparentForwardCompatibility(t *testing.T) {
	prefix := "4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7"
	for _, tc := range []struct {
		version string
		flags   string
		extra   string
		sampled bool
	}{
		{version: "01", flags: "01", sampled: true},
		{version: "01", flags: "00", sampled: false},
		{version: "01", flags: "02", sampled: false},
		{version: "01", flags: "03", sampled: true},
		{version: "01", flags: "01", extra: "-future", sampled: true},
	} {
		tp := tc.version + "-" + prefix + "-" + tc.flags + tc.extra
		sc := trace.SpanContextFromContext(ContextWithHeaders(context.Background(),
			[]message.Header{{Key: "traceparent", Value: tp}}))
		if !sc.IsValid() {
			t.Fatalf("合法 traceparent 未恢复 span: %q", tp)
		}
		if sc.IsSampled() != tc.sampled {
			t.Fatalf("%q sampled = %v, want %v", tp, sc.IsSampled(), tc.sampled)
		}
	}
}

// TestTracestateInvalidIgnored 验证非法 tracestate 被忽略，traceparent 仍能恢复。
func TestTracestateInvalidIgnored(t *testing.T) {
	valid := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sc := trace.SpanContextFromContext(ContextWithHeaders(context.Background(), []message.Header{
		{Key: "tracestate", Value: "not-a-tracestate"},
		{Key: "traceparent", Value: valid},
	}))
	if !sc.IsValid() {
		t.Fatal("非法 tracestate 不应阻止 traceparent 恢复")
	}
	if sc.TraceState().Len() != 0 {
		t.Fatalf("非法 tracestate 不应被采用: %q", sc.TraceState().String())
	}
}

// FuzzParseTraceparent 验证任意输入都不会 panic；解析成功时 trace/span ID 必须有效。
func FuzzParseTraceparent(f *testing.F) {
	for _, seed := range []string{
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00-future",
		"ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-00000000000000000000000000000000-0000000000000000-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0",
		"",
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, v string) {
		sc, ok := parseTraceparent(v)
		if !ok {
			return
		}
		if !sc.TraceID().IsValid() || !sc.SpanID().IsValid() {
			t.Fatalf("解析成功但 ID 无效: %q -> %v", v, sc)
		}
	})
}

// TestTraceNilInputs 验证 nil ctx / nil message / nil headers 不会 panic。
func TestTraceNilInputs(t *testing.T) {
	m := message.NewMessage([]byte("x"), WithTrace(nil)) //nolint:staticcheck // 明确验证 nil ctx
	if len(m.Headers) != 0 {
		t.Fatalf("WithTrace(nil) 不应写头: %+v", m.Headers)
	}

	if got := Each(nil, nil); got == nil { //nolint:staticcheck // 明确验证 nil ctx 与 nil message
		t.Fatal("Each(nil, nil) 应返回非 nil context")
	}
	if got := Each(context.Background(), nil); got == nil {
		t.Fatal("Each(ctx, nil) 应返回非 nil context")
	}

	valid := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	sc := trace.SpanContextFromContext(ContextWithHeaders(nil, //nolint:staticcheck // 明确验证 nil ctx
		[]message.Header{{Key: "traceparent", Value: valid}}))
	if !sc.IsValid() {
		t.Fatal("ContextWithHeaders(nil, headers) 应恢复 span")
	}
}
