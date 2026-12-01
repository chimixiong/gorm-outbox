package otelprop

import (
	"context"
	"testing"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"go.opentelemetry.io/otel/trace"
)

// TestTraceRoundTrip 验证 traceparent 写入与恢复，无有效 span 时不写头。
func TestTraceRoundTrip(t *testing.T) {
	traceID, _ := trace.TraceIDFromHex("4bf92f3577b34da6a3ce929d0e0e4736")
	spanID, _ := trace.SpanIDFromHex("00f067aa0ba902b7")
	sc := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), sc)

	msg := message.NewMessage([]byte("x"), message.WithRoute("r"), WithTrace(ctx))
	var tp string
	for _, h := range msg.Headers {
		if h.Key == "traceparent" {
			tp = h.Value
		}
	}
	if want := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"; tp != want {
		t.Fatalf("traceparent = %q, want %q", tp, want)
	}

	got := trace.SpanContextFromContext(ContextWithHeaders(context.Background(), msg.Headers))
	if !got.IsValid() || got.TraceID() != traceID || got.SpanID() != spanID || !got.IsSampled() {
		t.Fatalf("恢复的 span = %v", got)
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
		"01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		"00-xyz-00f067aa0ba902b7-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-xyz-01",
		"00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-02",
	} {
		ctx := ContextWithHeaders(context.Background(), []message.Header{{Key: "traceparent", Value: bad}})
		if trace.SpanContextFromContext(ctx).IsValid() {
			t.Errorf("非法 traceparent 不应恢复 span: %q", bad)
		}
	}
}
