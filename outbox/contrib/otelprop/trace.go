// Package otelprop 把 OpenTelemetry 的 trace 上下文（traceparent 与 tracestate）跨 outbox 传播。
//
// 核心包不依赖 otel；只有使用本子包的服务需要引入 otel。
package otelprop

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/chimixiong/gorm-outbox/outbox/message"
	"go.opentelemetry.io/otel/trace"
)

// WithTrace 把当前 span 的 traceparent 与 tracestate（非空时）写进消息头。没有有效 span 时不写任何头。
func WithTrace(ctx context.Context) message.MessageOption {
	if ctx == nil {
		return func(*message.Message) {}
	}
	sc := trace.SpanFromContext(ctx).SpanContext()
	if !sc.IsValid() {
		return func(*message.Message) {}
	}
	flags := "00"
	if sc.IsSampled() {
		flags = "01"
	}
	tp := fmt.Sprintf("00-%s-%s-%s", sc.TraceID().String(), sc.SpanID().String(), flags)
	ts := sc.TraceState().String()
	if ts == "" {
		return message.WithHeader("traceparent", tp)
	}
	return func(m *message.Message) {
		message.WithHeader("traceparent", tp)(m)
		message.WithHeader("tracestate", ts)(m)
	}
}

// ContextWithHeaders 用消息头恢复父上下文，支持 traceparent 与 tracestate；ctx 为 nil 时使用 context.Background。
// 多个 traceparent 时取第一个能解析的；tracestate 非法时忽略，不影响 traceparent。
func ContextWithHeaders(ctx context.Context, headers []message.Header) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		sc     trace.SpanContext
		have   bool
		ts     trace.TraceState
		haveTS bool
	)
	for _, h := range headers {
		switch {
		case !have && strings.EqualFold(h.Key, "traceparent"):
			if parsed, ok := parseTraceparent(h.Value); ok {
				sc, have = parsed, true
			}
		case !haveTS && strings.EqualFold(h.Key, "tracestate"):
			if parsed, err := trace.ParseTraceState(h.Value); err == nil {
				ts, haveTS = parsed, true
			}
		}
	}
	if !have {
		return ctx
	}
	if haveTS {
		sc = sc.WithTraceState(ts)
	}
	return trace.ContextWithSpanContext(ctx, sc)
}

// Each 用一条消息的 headers 派生 ctx，可直接在 Publisher 内部使用。
// ctx 为 nil 时使用 context.Background；msg 为 nil 时返回该 ctx。
func Each(ctx context.Context, msg *message.Message) context.Context {
	if msg == nil {
		if ctx == nil {
			return context.Background()
		}
		return ctx
	}
	return ContextWithHeaders(ctx, msg.Headers)
}

// parseTraceparent 解析 W3C traceparent（形如 00-traceID-spanID-flags）。
//
// 按 W3C Trace Context 的前向兼容要求：version 为两个十六进制字符且不能是 ff；
// version 00 必须恰好 4 段，更高 version 允许追加字段（忽略）；
// flags 只取最低位作为 sampled，保留位忽略。
func parseTraceparent(v string) (trace.SpanContext, bool) {
	parts := strings.Split(v, "-")
	if len(parts) < 4 || len(parts[0]) != 2 {
		return trace.SpanContext{}, false
	}
	version, err := strconv.ParseUint(parts[0], 16, 8)
	if err != nil || version == 0xff {
		return trace.SpanContext{}, false
	}
	if version == 0 && len(parts) != 4 {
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
	if len(parts[3]) != 2 {
		return trace.SpanContext{}, false
	}
	rawFlags, err := strconv.ParseUint(parts[3], 16, 8)
	if err != nil {
		return trace.SpanContext{}, false
	}
	flags := trace.FlagsSampled
	if rawFlags&1 == 0 {
		flags = 0
	}
	return trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     spanID,
		TraceFlags: flags,
		Remote:     true,
	}), true
}
