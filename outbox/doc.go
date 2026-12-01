// Package outbox 是 gorm-outbox 的模块文档入口，本身不导出 API。
//
// 事务性 Outbox：把业务写入与消息投递放进同一个数据库事务，再由后台 drain
// 异步投递。语义契约：
//
//   - at-least-once：消息可能重复投递，消费端幂等是硬前提。
//   - 不保证任何投递顺序：包括单实例、Workers 为 1。需要顺序时用 Message.ID 做消费端重组。
//   - 组件不做去重。Message.ID 是提供给消费端去重/重组的字段。
//   - 唤醒（Notifier/Subscriber）只是加速器：通知丢失、重复、乱序都正常，关掉它系统仍然正确。
//   - 不保证 exactly-once、投递历史、ScheduledAt 的精确性（只保证不早于）。
//   - 成功即删；死信通过 dead_at 保留，需人工 Writer.Requeue 重放。
//
// 按职责拆包：
//
//	outbox/message  Message、Header、MessageOption
//	outbox/write    Config、Writer（建表、事务内写入、死信重放）
//	outbox/drain    Config、Drainer（领取、投递、写回）
//	outbox/publish  Publisher、Permanent
//	outbox/notify   Notifier、Subscriber
//	outbox/log      Logger、SetLogger
//
// SQL 层是 internal/store，不对外：Writer 与 Drainer 各自按 Config.Table 建一个
// Store 并持有它，调用方只需要提供 db。
//
// 最小用法：
//
//	w, err := write.NewWriter(&write.Config{Table: "orders_outbox"})
//	if err != nil {
//		return err
//	}
//	if err := w.Migrate(db); err != nil { // 建表；生产环境由发布任务单点执行
//		return err
//	}
//	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
//		return w.Insert(ctx, tx, message.NewMessage(payload, message.WithRoute("order.created")))
//	})
//	if err != nil {
//		return err
//	}
//	w.Notify(ctx) // 事务提交成功后再通知
//
//	d, err := drain.NewDrainer(&drain.Config{Table: "orders_outbox", Route: "order.created"}, db,
//		publish.PublishFunc(func(ctx context.Context, msgs []*message.Message) []error {
//			return make([]error, len(msgs))
//		}))
//	if err != nil {
//		return err
//	}
//	return d.Run(ctx)
package outbox
