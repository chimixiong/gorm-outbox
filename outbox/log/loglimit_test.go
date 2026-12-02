package log

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestLimiterWindow 验证时间窗放行、抑制不重置窗口。
func TestLimiterWindow(t *testing.T) {
	l := NewLimiter(10 * time.Second)
	t0 := time.Unix(1_700_000_000, 0)

	if !l.Allow(t0) {
		t.Fatal("窗口起点应允许")
	}
	if l.Allow(t0.Add(9 * time.Second)) {
		t.Fatal("窗口内应被抑制")
	}
	// 被抑制的调用不能重置窗口起点。
	if l.Allow(t0.Add(10*time.Second - time.Nanosecond)) {
		t.Fatal("未到窗口边界不应放行")
	}
	if !l.Allow(t0.Add(10 * time.Second)) {
		t.Fatal("窗口边界应放行（now.Sub(last) == window）")
	}
	if l.Allow(t0.Add(19 * time.Second)) {
		t.Fatal("新窗口内应被抑制")
	}
	if !l.Allow(t0.Add(20 * time.Second)) {
		t.Fatal("第二个窗口边界应放行")
	}
}

// TestLimiterNonPositiveWindow 验证窗口不大于 0 时不限流。
func TestLimiterNonPositiveWindow(t *testing.T) {
	for _, window := range []time.Duration{0, -time.Second} {
		l := NewLimiter(window)
		now := time.Unix(1_700_000_000, 0)
		for i := range 3 {
			if !l.Allow(now) {
				t.Fatalf("window=%s 第 %d 次应放行", window, i)
			}
		}
	}
}

// TestLimiterClockRollback 验证时钟回拨时保持抑制，不误放行。
func TestLimiterClockRollback(t *testing.T) {
	l := NewLimiter(10 * time.Second)
	now := time.Unix(1_700_000_000, 0)
	if !l.Allow(now) {
		t.Fatal("窗口起点应放行")
	}
	if l.Allow(now.Add(-time.Second)) {
		t.Fatal("时钟回拨时应抑制")
	}
	if l.Allow(now) {
		t.Fatal("回拨后回到原时刻仍在窗口内")
	}
}

// TestLimiterInstancesAreIndependent 验证不同限流器实例互不影响。
func TestLimiterInstancesAreIndependent(t *testing.T) {
	a := NewLimiter(time.Minute)
	b := NewLimiter(time.Minute)
	now := time.Unix(1_700_000_000, 0)

	if !a.Allow(now) || !b.Allow(now) {
		t.Fatal("不同 limiter 实例应各自允许一次")
	}
	if a.Allow(now.Add(time.Second)) || b.Allow(now.Add(time.Second)) {
		t.Fatal("各实例的第二次调用都应被抑制")
	}
}

// TestLimiterConcurrentOnlyOneAllowed 验证并发下同一窗口只放行一次。
func TestLimiterConcurrentOnlyOneAllowed(t *testing.T) {
	l := NewLimiter(time.Minute)
	now := time.Unix(1_700_000_000, 0)

	const goroutines = 64
	var allowed atomic.Int32
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range goroutines {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if l.Allow(now) {
				allowed.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if got := allowed.Load(); got != 1 {
		t.Fatalf("同一窗口放行次数 = %d, want 1", got)
	}
}
