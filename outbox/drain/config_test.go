package drain

import (
	"fmt"
	"strings"
	"testing"
	"time"

	obstore "github.com/chimixiong/gorm-outbox/internal/store"
)

// validConfig 返回一份可通过校验的最小配置。
func validConfig() Config {
	return Config{Table: "orders_outbox", Route: "order.created"}
}

// TestConfigDefaults 验证零值配置补齐默认值，并保证 Validate 可重复调用。
func TestConfigDefaults(t *testing.T) {
	c := validConfig()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}

	want := Config{
		Table:              "orders_outbox",
		Route:              "order.created",
		Workers:            2,
		BatchSize:          200,
		IdleInterval:       time.Second,
		ErrorInterval:      time.Second,
		MinRetryInterval:   25 * time.Millisecond,
		Lease:              60 * time.Second,
		PublishTimeout:     30 * time.Second,
		WritebackTimeout:   10 * time.Second,
		MaxAttempts:        30,
		BackoffBase:        time.Second,
		BackoffMax:         30 * time.Second,
		StoreLogInterval:   10 * time.Second,
		PublishLogInterval: 10 * time.Second,
	}
	if c != want {
		t.Fatalf("默认值不匹配:\n got %+v\nwant %+v", c, want)
	}

	// Validate 应幂等：第二次不能把已有值改掉。
	before := c
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c != before {
		t.Fatalf("第二次 Validate 改变了配置:\n got %+v\nwant %+v", c, before)
	}
}

// TestConfigExplicitValuesPreserved 验证显式配置不会被 Validate 覆盖。
func TestConfigExplicitValuesPreserved(t *testing.T) {
	c := Config{
		Table:              "orders_outbox",
		Route:              "order.created",
		Workers:            3,
		BatchSize:          50,
		IdleInterval:       2 * time.Second,
		ErrorInterval:      3 * time.Second,
		MinRetryInterval:   10 * time.Millisecond,
		Lease:              2 * time.Minute,
		PublishTimeout:     45 * time.Second,
		WritebackTimeout:   20 * time.Second,
		MaxAttempts:        7,
		BackoffBase:        2 * time.Second,
		BackoffMax:         time.Minute,
		StoreLogInterval:   5 * time.Second,
		PublishLogInterval: 2 * time.Second,
	}
	before := c
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	if c != before {
		t.Fatalf("显式配置被改写:\n got %+v\nwant %+v", c, before)
	}
}

// TestConfigValidationErrors 验证每个非法字段都会被 Validate 拒绝。
func TestConfigValidationErrors(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"table empty", func(c *Config) { c.Table = "" }},
		{"table uppercase", func(c *Config) { c.Table = "Orders_outbox" }},
		{"table no suffix", func(c *Config) { c.Table = "orders" }},
		{"table too long", func(c *Config) { c.Table = strings.Repeat("a", 58) + "_outbox" }},
		{"route empty", func(c *Config) { c.Route = "" }},
		{"route too long", func(c *Config) { c.Route = strings.Repeat("r", obstore.ModelLimit.Route+1) }},
		{"store log interval negative", func(c *Config) { c.StoreLogInterval = -time.Second }},
		{"publish log interval negative", func(c *Config) { c.PublishLogInterval = -time.Second }},
		{"workers negative", func(c *Config) { c.Workers = -1 }},
		{"workers above cap", func(c *Config) { c.Workers = 100 + 1 }},
		{"batch negative", func(c *Config) { c.BatchSize = -1 }},
		{"batch too big", func(c *Config) { c.BatchSize = 1001 }},
		{"idle negative", func(c *Config) { c.IdleInterval = -time.Second }},
		{"error interval negative", func(c *Config) { c.ErrorInterval = -time.Second }},
		{"min retry negative", func(c *Config) { c.MinRetryInterval = -time.Millisecond }},
		{"publish timeout negative", func(c *Config) { c.PublishTimeout = -time.Second }},
		{"writeback timeout negative", func(c *Config) { c.WritebackTimeout = -time.Second }},
		{"lease equals publish plus writeback", func(c *Config) {
			c.Lease = 40 * time.Second
			c.PublishTimeout = 30 * time.Second
			c.WritebackTimeout = 10 * time.Second
		}},
		{"lease below publish plus writeback", func(c *Config) {
			c.Lease = 35 * time.Second
			c.PublishTimeout = 30 * time.Second
			c.WritebackTimeout = 10 * time.Second
		}},
		{"lease less than publish", func(c *Config) { c.Lease = 10 * time.Second; c.PublishTimeout = 30 * time.Second }},
		{"max attempts negative", func(c *Config) { c.MaxAttempts = -1 }},
		{"max attempts above cap", func(c *Config) { c.MaxAttempts = 1001 }},
		{"backoff base negative", func(c *Config) { c.BackoffBase = -time.Second }},
		{"backoff base below millisecond", func(c *Config) { c.BackoffBase = 500 * time.Microsecond }},
		{"backoff max below base", func(c *Config) { c.BackoffBase = time.Second; c.BackoffMax = 500 * time.Millisecond }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(&c)
			if err := c.Validate(); err == nil {
				t.Fatalf("应报错: %+v", c)
			}
		})
	}
}

// TestConfigBoundaryValues 验证边界值可通过。
func TestConfigBoundaryValues(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*Config)
	}{
		{"table max length", func(c *Config) { c.Table = strings.Repeat("a", 57) + "_outbox" }},
		{"route max runes", func(c *Config) { c.Route = strings.Repeat("r", obstore.ModelLimit.Route) }},
		{"workers 1", func(c *Config) { c.Workers = 1 }},
		{"workers at cap", func(c *Config) { c.Workers = 100 }},
		{"batch 1", func(c *Config) { c.BatchSize = 1 }},
		{"batch 1000", func(c *Config) { c.BatchSize = 1000 }},
		{"max attempts 1", func(c *Config) { c.MaxAttempts = 1 }},
		{"max attempts at cap", func(c *Config) { c.MaxAttempts = 1000 }},
		{"backoff base at millisecond", func(c *Config) { c.BackoffBase = time.Millisecond; c.BackoffMax = time.Second }},
		{"backoff max equals base", func(c *Config) { c.BackoffBase = time.Second; c.BackoffMax = time.Second }},
		{"lease just above publish plus writeback", func(c *Config) {
			c.Lease = 40*time.Second + time.Nanosecond
			c.PublishTimeout = 30 * time.Second
			c.WritebackTimeout = 10 * time.Second
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := validConfig()
			tc.mutate(&c)
			if err := c.Validate(); err != nil {
				t.Fatalf("不应报错: %v", err)
			}
		})
	}
}

// TestConfigPlanOpts 验证 planOpts 原样传递重试与退避参数。
func TestConfigPlanOpts(t *testing.T) {
	c := validConfig()
	c.MaxAttempts = 7
	c.BackoffBase = 2 * time.Second
	c.BackoffMax = time.Minute
	opts := c.planOpts()
	if opts.MaxAttempts != 7 || opts.Base != 2*time.Second || opts.Max != time.Minute || opts.Jitter != nil {
		t.Fatalf("planOpts = %+v", opts)
	}
}

// ExampleConfig_Validate 展示最小配置调用 Validate 后的默认值。
func ExampleConfig_Validate() {
	cfg := Config{Table: "orders_outbox", Route: "order.created"}
	if err := cfg.Validate(); err != nil {
		fmt.Println("invalid:", err)
		return
	}
	fmt.Println(cfg.Workers, cfg.BatchSize, cfg.MaxAttempts)
	// Output: 2 200 30
}
