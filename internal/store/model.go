package store

import (
	"errors"
	"reflect"
	"slices"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/message"
)

// init 保证 Model 与 ModelColumn 的字段集合一致：任一处加字段而漏了另一处，启动即 panic。
func init() {
	modelFields := fieldNames(Model{})
	columnFields := fieldNames(ModelColumn)
	if !slices.Equal(modelFields, columnFields) {
		panic(errors.New("outbox: Model 和 ModelColumn 字段不一致"))
	}
}

// Model 是 <name>_outbox 表的 GORM 模型（每个业务流一张表，结构完全相同）。
//
// 注意：这里的 tag 含 MySQL 物理类型（type:blob / type:json），本库只支持 MySQL。
//
// 表名不固定在模型上：建表与读写都用 db.Table(实际表名) 覆盖，由 NewStore 统一校验。
// TableName 返回 "outbox" 是故意的绊线：漏了 .Table() 会立刻报 table outbox doesn't exist，
// 而不是悄悄写到一张没人投递的表里。
type Model struct {
	// ID 是自增主键，单表内通常递增，但跨主切换或手工修复后不保证严格单调；
	// 消费端可用于去重或重组顺序。
	ID int64 `gorm:"not null;primarykey;autoIncrement;comment:消息 ID"`
	// Route 是目的地，Drainer 按它领取。
	Route string `gorm:"not null;size:128;index:idx_outbox_claim,priority:1;comment:目的地"`
	// Payload 是消息体。
	Payload []byte `gorm:"not null;type:blob;comment:消息体"`
	// Headers 是 JSON 消息头。
	Headers []message.Header `gorm:"type:json;serializer:json;comment:消息头"`
	// Attempts 是领取次数，Claim 时自增，作为写回栅栏。
	Attempts int32 `gorm:"not null;default:0;comment:已领取次数"`
	// ScheduledAt 是下次可投递时间。
	ScheduledAt time.Time `gorm:"not null;default:CURRENT_TIMESTAMP(3);index:idx_outbox_claim,priority:3;comment:可投递时间"`
	// LockedUntil 是领取租约到期时间，nil 表示空闲。
	LockedUntil *time.Time `gorm:"comment:领取租约到期，NULL=空闲"`
	// LastError 是最近一次投递失败原因。
	LastError *string `gorm:"size:512;comment:最近一次投递失败原因"`
	// DeadAt 是死信时间，nil 表示未死信。
	DeadAt *time.Time `gorm:"index:idx_outbox_claim,priority:2;comment:死信时间，NULL=未死信"`
	// CreatedAt 是行创建时间。
	CreatedAt time.Time
	// UpdatedAt 是行更新时间。
	UpdatedAt time.Time
}

// TableName 是故意设置的绊线，见类型注释。
func (Model) TableName() string { return "outbox" }

// ModelColumn 是 outbox 表的字段名，避免在 SQL 各处手写字符串。
var ModelColumn = struct {
	ID          string
	Route       string
	Payload     string
	Headers     string
	Attempts    string
	ScheduledAt string
	LockedUntil string
	LastError   string
	DeadAt      string
	CreatedAt   string
	UpdatedAt   string
}{
	ID:          "id",
	Route:       "route",
	Payload:     "payload",
	Headers:     "headers",
	Attempts:    "attempts",
	ScheduledAt: "scheduled_at",
	LockedUntil: "locked_until",
	LastError:   "last_error",
	DeadAt:      "dead_at",
	CreatedAt:   "created_at",
	UpdatedAt:   "updated_at",
}

// ModelLimit 是 outbox 表字段上限：TableName/Route/LastError 按字符，Payload/Headers 按字节。
// GORM tag 无法引用变量；相关校验和截断统一使用这里。
var ModelLimit = struct {
	TableName int
	Route     int
	Payload   int
	Headers   int
	LastError int
}{
	TableName: 64,
	Route:     128,
	Payload:   65535,   // MySQL BLOB 上限
	Headers:   8 << 10, // 8 KiB
	LastError: 512,
}

// fieldNames 返回结构体的字段名（模型与 ModelColumn 的字段顺序必须一一对应）。
func fieldNames(v any) []string {
	t := reflect.TypeOf(v)
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	names := make([]string, 0, t.NumField())
	for i := range t.NumField() {
		names = append(names, t.Field(i).Name)
	}
	return names
}
