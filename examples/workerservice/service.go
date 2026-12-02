// Package workerservice 展示如何把 drain.Drainer 接到常见进程生命周期上。
package workerservice

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/drain"
)

// Run 阻塞运行 Drainer，直到 ctx 取消或 Drainer 返回。
// 停机时用独立 ctx 等待在途轮次结束；未写回结果的行会在租约过期后被重投。
// 调用方取消 ctx 属于正常停机，返回 nil；等待在途轮次超时会返回 Close 的错误。
func Run(ctx context.Context, d *drain.Drainer, shutdownTimeout time.Duration) error {
	errCh := make(chan error, 1)
	go func() { errCh <- d.Run(ctx) }()

	select {
	case err := <-errCh:
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil // 调用方取消导致的退出：正常停机
		}
		return err
	case <-ctx.Done():
		closeCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()
		if err := d.Close(closeCtx); err != nil {
			return fmt.Errorf("关闭投递器失败（在途写回可能未完成）: %w", err)
		}
		return nil
	}
}
