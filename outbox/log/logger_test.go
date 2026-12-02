package log

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
)

// recordingLogger 记录各级别日志调用，用于断言默认日志落点。
type recordingLogger struct {
	calls []string
}

func (r *recordingLogger) Debug(msg string, args ...any) { r.calls = append(r.calls, "debug:"+msg) }
func (r *recordingLogger) Info(msg string, args ...any)  { r.calls = append(r.calls, "info:"+msg) }
func (r *recordingLogger) Warn(msg string, args ...any)  { r.calls = append(r.calls, "warn:"+msg) }
func (r *recordingLogger) Error(msg string, args ...any) { r.calls = append(r.calls, "error:"+msg) }

// TestDefaultLoggerUsesSlog 验证未设置全局 Logger 时所有级别都落到 slog.Default。
func TestDefaultLoggerUsesSlog(t *testing.T) {
	old := DefaultLogger()
	defer SetLogger(old)
	SetLogger(nil)

	var buf bytes.Buffer
	oldSlog := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	defer slog.SetDefault(oldSlog)

	l := DefaultLogger()
	if l == nil {
		t.Fatal("DefaultLogger() 不应返回 nil")
	}
	if _, ok := l.(slogLogger); !ok {
		t.Fatalf("默认 logger = %T, want slogLogger", l)
	}
	l.Debug("debug-msg", "k", "v")
	l.Info("info-msg", "n", 1)
	l.Warn("warn-msg")
	l.Error("error-msg")

	out := buf.String()
	for _, want := range []string{
		"level=DEBUG msg=debug-msg k=v",
		"level=INFO msg=info-msg n=1",
		"level=WARN msg=warn-msg",
		"level=ERROR msg=error-msg",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("日志缺少 %q，实际输出:\n%s", want, out)
		}
	}
}

// TestSetLoggerGlobal 验证 SetLogger 替换默认实现，nil 可恢复 slog。
func TestSetLoggerGlobal(t *testing.T) {
	old := DefaultLogger()
	defer SetLogger(old)

	custom := &recordingLogger{}
	SetLogger(custom)
	if got := DefaultLogger(); got != custom {
		t.Fatal("SetLogger 后 defaultLogger 应返回自定义实现")
	}
	custom.Debug("d")
	custom.Info("i")
	custom.Warn("w")
	custom.Error("e")
	want := []string{"debug:d", "info:i", "warn:w", "error:e"}
	for i := range want {
		if custom.calls[i] != want[i] {
			t.Fatalf("calls = %v, want %v", custom.calls, want)
		}
	}

	SetLogger(nil)
	if _, ok := DefaultLogger().(slogLogger); !ok {
		t.Fatalf("SetLogger(nil) 应恢复 slog，got %T", DefaultLogger())
	}
}
