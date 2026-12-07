# RULES.md

本文件是硬性约束。与 `AGENTS.md`、仓库惯例或个人偏好冲突时，以本文件为准。
如果某条规则挡住了一个看似合理的需求，先说明冲突并征求确认，不要自行放宽或绕过。

## 一、语义与承诺

1. **不得悄悄改变投递语义**：at-least-once、无序、库内不去重、成功即删、只有轮询、
   `ScheduledAt` 只保证不早于、没有投递历史。这些都是对外承诺，变更必须经过确认并写进 CHANGELOG。
2. **不得暗示 exactly-once 或顺序保证**。代码、注释、README、示例、skill 里都不能出现
   "只投一次""按顺序投递"之类的表述；需要顺序只能用 `Message.ID` 在消费端重组。
3. **不得新增"用户指定延时投递"能力**。首投时间由数据库默认值决定，只有重试退避；
   这是当前设计边界，不是缺口。
4. **不得删除或弱化重复投递的防护说明**：租约 + `attempts` 栅栏只是降低重复窗口，
   不是去重机制；消费端幂等是使用前提。

## 二、SQL 与数据

5. **只支持 MySQL**。不要引入方言接口、`Dialector` 抽象或第二套 SQL；换数据库是改代码。
   不做 dialector 预检：非 MySQL 连接在真正执行 MySQL 专用语句时失败。
6. **SQL 只能出现在 `internal/store`**。`write`、`drain`、`examples`、`contrib` 不得直接
   拼 SQL 操作 outbox 表；不得导出 `Store`，也不得让调用方构造 `Store`。
7. **时间只信数据库时钟**：首投 `scheduled_at` 由 `CURRENT_TIMESTAMP(3)` 生成，退避用
   `NOW(3)` / `DATE_ADD`。禁止用应用时钟写首投时间或计算退避基准。
8. **写回必须带 `attempts` 栅栏**：`RetryLater`、`DeadLetter` 的 UPDATE 必须保留
   `attempts = ?` 条件；成功删除保持幂等、不加栅栏。删除栅栏会引入丢消息或幽灵写回。
9. **`Model` 与 `ModelColumn` 同步修改**。`init` 的字段一致性 panic 是故意的绊线，不要移除；
   加列时同步 `Migrate`、测试与文档。
10. **表名在每个公开入口校验**：`^[a-z][a-z0-9_]{0,63}$` 且以 `_outbox` 结尾。禁止把未校验的
    标识符拼进 SQL；新增入口必须复用同一校验。
11. **死信与重放按现有条件**：只有 `dead_at IS NOT NULL AND locked_until IS NULL` 才可 `Requeue`；
    重放重置 `attempts`。不要为了"能重放"放宽租约条件。
12. **不得用 `Claim` 做巡检/导出**。Test、脚本、运维文档都一样：Claim 会打租约、烧 `attempts`。
    只读检查用普通 SELECT。

## 三、写侧与投递侧

13. **`Writer.Insert` 必须由调用方传入真实事务句柄**。`Insert` 检查 `ConnPool` 是否实现
    `gorm.TxCommitter`，普通 db 直接报错；不得为方便自动 `Begin`。业务写入与 outbox 写入必须同事务提交/回滚。
14. **不要重新引入唤醒/推送机制**。当前投递只靠 `IdleInterval` 轮询；如需加回 Notifier/Subscriber，
    先说明延迟收益与运维成本并征求确认，同时更新语义表、CHANGELOG 与 skill。
15. **`Config.Validate` 是默认值与校验的唯一入口**。构造函数、SQL 层、示例都不得再补默认值或
    放宽校验；新增约束必须同时加单测。
16. **Drainer 的防御不能删**：结果切片长度校验、缺失补错、panic 兜底、`PublishTimeout`
    尽力而为、下游故障不退出 `Run`、写回失败不回滚投递。弱化任何一条都会破坏归因或可用性。
17. **Publisher 契约不可放宽**：返回值与输入等长、下标对应、逐条归因、永久失败必须
    `publish.Permanent`、透传 `Message.ID`。不要在 Publisher 内部实现无限重试来"替库兜底"。
18. **库代码不得 panic、不得 `log.Fatal`、不得吞错**。唯一允许的 panic 是 `Model`/`ModelColumn`
    不一致的启动期绊线。错误统一 `outbox: ` 前缀并用 `%w` 保留原因。

## 四、包边界与依赖

19. **核心包只依赖 GORM 和标准库**。`outbox/message|write|drain|publish|log` 不得
    引入 `go-redis`、`otel`、`prometheus`、Kafka 客户端等；这些只能出现在 `contrib` 或 `examples`。
    CI 的依赖检查必须保持通过，新增核心包时同步更新它的包列表。
20. **依赖方向保持单向**，不得为了复用让 `message`/`log` 反向依赖 `write`/`drain`/`store`。
    `internal/store` 不感知退避/死信策略，策略只在 `drain`。
21. **新增第三方依赖必须先证明标准库/GORM 做不到**，并说明是否只影响 `contrib`；不要为一个
    小工具引入大依赖。

## 五、测试与验证

22. **单测不得依赖数据库**；集成测试必须通过 `internal/testdb` 的环境变量门控，未设置时
    Skip，不能失败。
23. **不得删测试、Skip 测试或放宽断言来让流水线变绿**。行为变了就更新断言并说明新行为；
    修 bug 必须补能复现该 bug 的测试。
24. **测试要可复现**：退避断言用注入的 jitter/区间断言，不要依赖固定 sleep 和真实时钟抖动；
    并发用例必须用 `-race` 能通过。
25. **改公开行为后必须跑**：`gofmt -l .`、`go vet ./...`、相关包的 `go test`（有 DSN 时含
    `-race`）。只跑整个套件而不跑受影响包，不算验证。

## 六、文档同步

26. **公开 API、配置默认值、表结构、语义变更必须同步**：
    `README.md` 与 `README.zh-CN.md`、`CHANGELOG.md` 与 `CHANGELOG_zh-CN.md`、
    `config/writer.yaml` / `config/drainer.yaml`，以及 `outbox/skills/` 下受影响的 skill。
    两版文档内容必须对应，不能只改英文或只改中文。
27. **`outbox/skills/` 是给用户 AI 的使用说明，不是随笔**。API 改名、签名变化、默认值变化、
    新增/删除包时，必须同步 skill 与其中的代码示例；示例必须能通过编译/`go vet`。
28. **0.x 允许破坏性变更，但不能静默**：必须写 CHANGELOG 的迁移说明；不要让旧代码在新版本
    下悄悄改变行为而不报错。

## 七、仓库与操作安全

29. **不得提交真实密钥、密码、Token**。`deploy/.env` 里的本地 compose 测试值，
    不要扩散到示例/文档；生产配置走环境变量。
30. **破坏性操作先征求确认**：`git push --force`、`git reset --hard`、删除分支/标签、
    `docker compose down -v`、`DROP TABLE`、批量 UPDATE/DELETE 真实数据。测试库可以按
    `deploy/README.md` 重建，但删除数据卷必须明确同意。
31. **不要修改与本任务无关的代码**。发现既有问题（例如 CI 包列表过期）时报告，不要顺手重构；
    用户明确要求时再动。
32. **不要用 shim、假实现、TODO 或"后续再补"来交付**。要么完整迁移所有调用方并删除旧代码，
    要么明确说明未完成的部分和阻塞原因。
