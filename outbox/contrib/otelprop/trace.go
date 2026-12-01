// Package otelprop 把 OpenTelemetry 的 trace 上下文跨 outbox 传播。
//
// 核心包不依赖 otel；只有使用本子包的服务需要引入 otel。
package otelprop

import (
	"context"
	"fmt"
	"strings"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"go.opentelemetry.io/otel/trace"
)

// WithTrace 把当前 span 的 traceparent 写进消息头。没有有效 span 时不写任何头。
func WithTrace(ctx context.Context) message.MessageOption {
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.IsValid() {
		return func(*message.Message) {}
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	tp := fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags)
	return message.WithHeader("traceparent", tp)
}

// ContextWithHeaders 用消息头恢复父上下文。
func ContextWithHeaders(ctx context.Context, headers []message.Header) context.Context {
	for _, h := range headers {
		if !strings.EqualFold(h.Key, "traceparent") {
			continue
		}
		sc, ok := parseTraceparent(h.Value)
		if ok {
			return trace.ContextWithSpanContext(ctx, sc)
		}
	}
	return ctx
}

// Each 用一条消息的 headers 派生 ctx，可直接在 Publisher 内部使用。
func Each(ctx context.Context, msg *message.Message) context.Context {
	return ContextWithHeaders(ctx, msg.Headers)
}

// parseTraceparent 解析 W3C traceparent（形如 00-traceID-spanID-flags），格式不符则返回 false。
func parseTraceparent(v string) (trace.SpanContext, bool) {
	parts := strings.Split(v, "-")
	if len(parts) != 4 || parts[0] != "00" {
		return trace.SpanContext{}, false
	}
	traceID, err := trace.TraceIDFromHex(parts[1])
	if err != nil {
		return trace.SpanContext{}, false
	}
	spanID, err := trace.SpanIDFromHex(parts[2])
	if err != nil {
		return trace.SpanContext{}, false
	}
	if parts[3] != "00" && parts[3] != "01" {
		return trace.SpanContext{}, false
	}
	flags := trace.FlagsSampled
	if parts[3] == "00" {
		flags = 0
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: flags,
		Remote:     true,
	}), true
}
