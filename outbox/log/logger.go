// Package log 是库内部日志的最小抽象，另含高频日志的限流工具。
package log

import (
	"log/slog"
	"sync"
)

// Logger 是库需要的最小日志能力。默认实现直接转给 log/slog。
//
// 约定：
//   - 库内部对部分高频日志做限流（见 Limiter）；
//   - args 使用 slog 的键值对风格，即 "key", value 交替，便于宿主直接转接。
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
}

type slogLogger struct{}

func (slogLogger) Debug(msg string, args ...any) { slog.Debug(msg, args...) }
func (slogLogger) Info(msg string, args ...any)  { slog.Info(msg, args...) }
func (slogLogger) Warn(msg string, args ...any)  { slog.Warn(msg, args...) }
func (slogLogger) Error(msg string, args ...any) { slog.Error(msg, args...) }

var (
	loggerMu sync.RWMutex
	logger   Logger
)

// SetLogger 设置库的全局默认 Logger；传 nil 恢复为 log/slog。
//
// Writer 和 Drainer 在构造时取当前全局默认的快照；之后调用 SetLogger 不影响已构造实例。
func SetLogger(l Logger) {
	loggerMu.Lock()
	logger = l
	loggerMu.Unlock()
}

// DefaultLogger 返回当前全局默认 Logger；未设置时返回 slog。
func DefaultLogger() Logger {
	loggerMu.RLock()
	defer loggerMu.RUnlock()
	if logger == nil {
		return slogLogger{}
	}
	return logger
}
