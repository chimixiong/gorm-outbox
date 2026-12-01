package drain

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/chimixiong/gorm-outbox/internal/store"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
)

// settlePlan 是一轮的写回计划：纯数据，不含任何 DB 调用。
type settlePlan struct {
	// done 投递成功、待删除的消息 ID。
	done []int64
	// retries 可重试失败，保持输入消息顺序。
	retries []settleAction
	// dead 永久失败或达到重试上限，保持输入消息顺序。
	dead []settleAction
}

// settleAction 是一条消息的写回动作。
type settleAction struct {
	// msg 待写回的消息。
	msg *message.Message
	// err 该条消息的投递错误。
	err error
	// delay 重试退避时长，死信动作不使用。
	delay time.Duration
}

// planSettle 把逐条结果翻译成写回计划。无副作用：不碰数据库、不记日志、不看时钟。
//
// 除抖动外确定：每条重试消息的 delay 来自 backoff()，带 equal jitter。单测断言区间；
// 需要完全可复现时给 planOpts.Jitter 传固定函数。
//
// 每条消息保留自己的错误和 attempts，写回阶段逐条执行。
// 输出保持输入消息顺序：测试可断言、日志可复现。
func planSettle(msgs []*message.Message, errs []error, opts *planOpts) *settlePlan {
	plan := &settlePlan{}
	for i, m := range msgs {
		err := resultAt(errs, i)
		switch {
		case err == nil:
			plan.done = append(plan.done, m.ID)
		case publish.IsPermanent(err) || m.Attempts >= opts.MaxAttempts:
			plan.dead = append(plan.dead, settleAction{
				msg: m,
				err: err,
			})
		default:
			plan.retries = append(plan.retries, settleAction{
				msg:   m,
				err:   err,
				delay: backoff(opts.Base, opts.Max, m.Attempts, opts.Jitter),
			})
		}
	}

	return plan
}

// resultAt 返回第 i 条消息的投递结果；Publisher 少返回的部分按可重试失败处理。
func resultAt(errs []error, i int) error {
	if i < len(errs) {
		return errs[i]
	}
	return fmt.Errorf("outbox: 缺少第 %d 条消息的投递结果", i)
}

// backoff 指数退避加 equal jitter：base、2 倍 base、4 倍 base 等，封顶 max，
// 实际等待在 delay/2 到 delay 之间，含 delay/2，不含 delay；jitterFn 为 nil 时使用默认抖动。
func backoff(base, max time.Duration, attempts int32, jitterFn func(time.Duration) time.Duration) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	d := base
	for i := int32(1); i < attempts; i++ {
		if d >= max || d > max/2 {
			d = max
			break
		}
		d *= 2
	}
	if d > max {
		d = max
	}
	if jitterFn != nil {
		return jitterFn(d)
	}
	return jitter(d)
}

// jitter 把 d 抖动到 d/2 到 d 之间（含 d/2，不含 d），即 equal jitter。使用 math/rand/v2，无需种子且并发安全。
func jitter(d time.Duration) time.Duration {
	half := d / 2
	if half <= 0 {
		return d
	}
	return half + rand.N(half)
}

// safePublish 是 Publisher 的唯一调用点，保证两件事：
//   - Publisher panic 不会炸掉 Drainer（转成本批每条一个错误）；
//   - 返回结果按索引对齐：已有结果保留，缺失项补可重试错误，多余结果忽略。
func safePublish(ctx context.Context, p publish.Publisher, msgs []*message.Message) []error {
	errs := make([]error, len(msgs))

	func() {
		defer func() {
			if rec := recover(); rec != nil {
				for i := range errs {
					errs[i] = fmt.Errorf("outbox: publisher panic: %v", rec)
				}
			}
		}()

		got := p.Publish(ctx, msgs)
		n := copy(errs, got)
		for i := n; i < len(msgs); i++ {
			errs[i] = fmt.Errorf("outbox: publisher 返回 %d 个错误, 期望 %d 个", len(got), len(msgs))
		}
	}()

	return errs
}

// publish 调一次 Publisher，并对结果做三项防御：长度校验、panic 兜底、每轮最多 5 条失败日志。
func (d *Drainer) publish(ctx context.Context, msgs []*message.Message) []error {
	pctx, cancel := context.WithTimeout(ctx, d.cfg.PublishTimeout)
	defer cancel()

	errs := safePublish(pctx, d.publisher, msgs)

	failed := 0
	for i := range msgs {
		if errs[i] == nil {
			continue
		}
		if failed < 5 {
			d.logPublishFailure(msgs[i], errs[i])
		}
		failed++
	}
	if failed > 5 {
		d.logger.Warn("outbox: 本轮投递失败较多，仅展示前 5 条", "table", d.cfg.Table, "failed", failed, "total", len(msgs))
	}
	return errs
}

// dispatchOnce 跑一轮，返回 (领取条数, 投递成功条数)。
// 两个数分开返回是给 loop 用的：满批且全成功才允许零间隔连跑。
// route 为空表示本表所有 route。
func (d *Drainer) dispatchOnce(ctx context.Context, workerID int, route string) (claimed, sent int, err error) {
	msgs, err := d.st.Claim(ctx, d.db, &store.ClaimQuery{
		Route: route,
		Limit: d.cfg.BatchSize,
		Lease: d.cfg.Lease,
	})
	if err != nil {
		return 0, 0, fmt.Errorf("领取待投递消息失败: %w", err)
	}
	if len(msgs) == 0 {
		return 0, 0, nil
	}

	errs := d.publish(ctx, msgs)
	// 写回是收尾工作：使用脱离 Run 取消的独立预算，避免停机时在途结果全部写回失败。
	wctx, wcancel := context.WithTimeout(context.WithoutCancel(ctx), d.cfg.WritebackTimeout)
	d.applyPlan(wctx, planSettle(msgs, errs, d.cfg.planOpts()), workerID)
	wcancel()

	for _, err := range errs {
		if err == nil {
			sent++
		}
	}
	return len(msgs), sent, nil
}

// applyPlan 执行计划。Delete 按批执行；RetryLater 和 DeadLetter 按消息单条执行，
// 单条失败不影响其他消息。写回失败不会回滚已完成的投递，也不会在当前轮重试写回，
// 后续依靠租约过期后的再次领取来恢复。
//
// 成功即删不加栅栏；进死信只在写库成功后才打日志。
func (d *Drainer) applyPlan(ctx context.Context, plan *settlePlan, workerID int) {
	if len(plan.done) > 0 {
		// Delete 失败：消息已经投递成功，但无法确认哪些行已删除；未删除的行会在租约
		// 到期后再次被领取，因此可能产生重复投递。本次不重试删除。
		if n, err := d.st.Delete(ctx, d.db, plan.done); err != nil {
			d.logStoreError(ctx, workerID, fmt.Errorf("删除已投递消息失败, ids: %v, affected: %d: %w", plan.done, n, err))
		}
	}

	for _, a := range plan.retries {
		// RetryLater 失败：无法确认退避时间是否写入。attempts 已在 Claim 时自增，租约
		// 仍在；若退避未写入，该条消息要等租约过期后才能再次领取。
		if err := d.st.RetryLater(ctx, d.db, a.msg.Attempts, a.msg.ID, a.delay, a.err); err != nil {
			d.logStoreError(ctx, workerID, fmt.Errorf("写回重试时间失败, id: %d: %w", a.msg.ID, err))
		}
	}

	for _, a := range plan.dead {
		// DeadLetter 失败：无法确认 dead_at 是否置位。若未置位，
		// 该条消息仍在待投递集合，租约到期后会再次领取并尝试投递，直到成功或写死信成功。
		n, err := d.st.DeadLetter(ctx, d.db, a.msg.Attempts, a.msg.ID, a.err)
		if err != nil {
			d.logStoreError(ctx, workerID, fmt.Errorf("标记死信失败, id: %d: %w", a.msg.ID, err))
			continue
		}
		if n == 0 {
			// attempts 栅栏未命中或行已不存在：没有发生死信状态迁移，不告警。
			continue
		}

		// 死信必须一条不漏：不受日志限流影响。
		d.logger.Error("outbox: 消息进入死信", "table", d.cfg.Table, "count", 1, "id", a.msg.ID, "cause", a.err)
	}
}
