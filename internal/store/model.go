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
// 表名不在模型上固定：建表与读写都通过 db.Table(实际表名) 覆盖，
// 由 Migrate / NewWriter / NewStore 保证（它们会先校验表名）。
//
// TableName 返回 "outbox" 是故意的绊线：万一某处漏了 .Table()，
// 会立刻报 table outbox doesn't exist，而不是悄悄写到一张没人投递的表里。
type Model struct {
	ID          int64            `gorm:"not null;primarykey;autoIncrement;comment:消息 ID"`
	Route       string           `gorm:"not null;size:128;index:idx_outbox_claim,priority:1;comment:目的地"`
	Payload     []byte           `gorm:"not null;type:blob;comment:消息体"`
	Headers     []message.Header `gorm:"type:json;serializer:json;comment:消息头"`
	Attempts    int32            `gorm:"not null;default:0;comment:已领取次数"`
	ScheduledAt time.Time        `gorm:"not null;default:CURRENT_TIMESTAMP(3);index:idx_outbox_claim,priority:3;comment:可投递时间"`
	LockedUntil *time.Time       `gorm:"comment:领取租约到期，NULL=空闲"`
	LastError   *string          `gorm:"size:512;comment:最近一次投递失败原因"`
	DeadAt      *time.Time       `gorm:"index:idx_outbox_claim,priority:2;comment:死信时间，NULL=未死信"`
	CreatedAt   time.Time
	UpdatedAt   time.Time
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
