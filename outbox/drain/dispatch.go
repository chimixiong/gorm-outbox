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

// planSettle 把逐条结果翻译成写回计划，无副作用：不碰数据库、不记日志、不看时钟。
// 每条消息保留自己的错误与 attempts，输出保持输入顺序，便于断言与复现。
// 除抖动外确定：delay 来自 backoff() 的 equal jitter；需要完全可复现时给 Jitter 传固定函数。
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

// jitter 把 d 抖动到 [d/2, d)（d 小于 2 时原样返回），即 equal jitter。
// 使用 math/rand/v2，无需种子且并发安全。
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
			errs[i] = fmt.Errorf("outbox: publisher 返回 %d 个错误，期望 %d 个", len(got), len(msgs))
		}
	}()

	return errs
}

// publish 调一次 Publisher，并做长度校验、panic 兜底和失败日志限流。
func (d *Drainer) publish(ctx context.Context, msgs []*message.Message) []error {
	pctx, cancel := context.WithTimeout(ctx, d.cfg.PublishTimeout)
	defer cancel()

	errs := safePublish(pctx, d.publisher, msgs)
	for i := range msgs {
		if errs[i] == nil {
			continue
		}
		d.logPublishFailure(msgs[i], errs[i])
	}
	return errs
}

// dispatchOnce 跑一轮，返回领取条数与投递成功条数，领取范围固定为 Config.Route。
// 两个数分开返回是给 loop 用的：满批且全成功才允许零间隔连跑。
func (d *Drainer) dispatchOnce(ctx context.Context, workerID int) (claimed, sent int, err error) {
	msgs, err := d.st.Claim(ctx, d.db, &store.ClaimQuery{
		Route: d.cfg.Route,
		Limit: d.cfg.BatchSize,
		Lease: d.cfg.Lease,
	})
	if err != nil {
		return 0, 0, fmt.Errorf("outbox: 领取待投递消息失败: %w", err)
	}
	if len(msgs) == 0 {
		return 0, 0, nil
	}

	errs := d.publish(ctx, msgs)
	// 写回是收尾工作：使用脱离 Run 取消的独立预算，避免停机时在途结果全部写回失败。
	wctx, wcancel := context.WithTimeout(context.WithoutCancel(ctx), d.cfg.WritebackTimeout)
	defer wcancel()
	d.applyPlan(wctx, planSettle(msgs, errs, d.cfg.planOpts()), workerID)

	for _, err := range errs {
		if err == nil {
			sent++
		}
	}
	return len(msgs), sent, nil
}

// applyPlan 执行写回计划：Delete 按批，RetryLater 与 DeadLetter 逐条，单条失败不影响其他消息。
// 写回失败不回滚已完成的投递，也不在当前轮重试，依靠租约过期后重新领取恢复。
//
// 逐条写回是刻意的，不要合并成批量 UPDATE：
//   - 每条消息的栅栏值（Claim 时的 attempts）、退避时长（随自己的 attempts 指数增长）
//     和 last_error 都不同，批量写只能整批一个值；
//   - 栅栏要求 attempts 相等才生效，合并写会让"部分命中"变得不可归因，
//     单条 0 行生效就无法区分是栅栏落空还是行已被删除；
//   - 一条坏行会让整批 UPDATE 失败，重新引入"一条卡住一批"的停摆面。
//
// 代价是 N 条失败行对应 N 次 UPDATE，串行时总耗时约为单次往返的 N 倍。满批失败时这可能是
// WritebackTimeout 的量级，超时后半批写不回去、要靠租约过期重投。调参时把
// BatchSize / BackoffBase / WritebackTimeout 一起看：退避短的部署更容易持续产出满批失败。
//
// 成功即删不加栅栏；进死信只在写库成功后才打日志。
func (d *Drainer) applyPlan(ctx context.Context, plan *settlePlan, workerID int) {
	if len(plan.done) > 0 {
		// Delete 失败：消息已经投递成功，但无法确认哪些行已删除；未删除的行会在租约
		// 到期后再次被领取，因此可能产生重复投递。本次不重试删除。
		if n, err := d.st.Delete(ctx, d.db, plan.done); err != nil {
			d.logStoreError(workerID, fmt.Errorf("outbox: 删除已投递消息失败，ids: %v，affected: %d: %w", plan.done, n, err))
		}
	}

	for _, a := range plan.retries {
		// RetryLater 失败：无法确认退避时间是否写入。attempts 已在 Claim 时自增，租约
		// 仍在；若退避未写入，该条消息要等租约过期后才能再次领取。
		if err := d.st.RetryLater(ctx, d.db, a.msg.Attempts, a.msg.ID, a.delay, a.err); err != nil {
			d.logStoreError(workerID, fmt.Errorf("outbox: 写回重试时间失败，id: %d: %w", a.msg.ID, err))
		}
	}

	for _, a := range plan.dead {
		// DeadLetter 失败：无法确认 dead_at 是否置位。若未置位，
		// 该条消息仍在待投递集合，租约到期后会再次领取并尝试投递，直到成功或写死信成功。
		n, err := d.st.DeadLetter(ctx, d.db, a.msg.Attempts, a.msg.ID, a.err)
		if err != nil {
			d.logStoreError(workerID, fmt.Errorf("outbox: 标记死信失败，id: %d: %w", a.msg.ID, err))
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
