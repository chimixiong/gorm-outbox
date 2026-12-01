// Package store 是 <name>_outbox 表的唯一 SQL 层：建表（Migrate）、写入（Insert）、
// 领取（Claim）、写回（Delete、RetryLater、DeadLetter、Requeue）。
//
// 只绑定 MySQL 8.0+：SQL 直接写 MySQL 语法（FOR UPDATE SKIP LOCKED、DATE_ADD、NOW(3)、
// CASE WHEN 聚合），Model 的列类型固定为 blob/json/datetime(3)。不做方言抽象；
// 换数据库是改代码，不是加一个实现。
//
// 本包不对外：Writer 与 Drainer 各自按 Config.Table 建一个 Store 并持有它，
// 用户通过 write.Writer 的 Migrate、Requeue 访问建表与重放能力。
// Store 不持有连接也不持有策略：db 由调用方每次传入，退避/死信规则在 drain。
package store
