# deploy

本目录只包含 gorm-outbox 的本地测试/开发依赖，不参与库构建。

## 服务

| 服务 | 端口 | 说明 |
| --- | --- | --- |
| `mysql` | `127.0.0.1:3306` | MySQL 8.4，库/用户由 `.env` 创建 |
| `redis-node1..6` | `127.0.0.1:7001..7006` | 3 主 3 从 Redis Cluster |
| `redis-cluster-init` | — | 一次性建集群；已就绪则跳过 |

Compose 项目名固定为 `gorm_outbox`，容器名固定为 `outbox-*`；数据使用命名卷，删除容器不会丢数据。

## 启动与停止

```bash
cp deploy/.env.example deploy/.env
docker compose -f deploy/docker-compose.yml up -d

# 状态 / 集群检查
docker compose -f deploy/docker-compose.yml ps
docker exec outbox-redis-node1 sh -c 'REDISCLI_AUTH="$REDIS_PASSWORD" redis-cli cluster info' 2>/dev/null || true

# 停止（保留数据）
docker compose -f deploy/docker-compose.yml down
# 停止并删除数据卷（不可恢复）
docker compose -f deploy/docker-compose.yml down -v
```

`redis-cluster-init` 是 `restart: no` 的一次性容器，`up` 时重复启动是正常的；脚本会先等已有集群恢复 `cluster_state:ok`，不会对非空节点重新建集群。

## 集成测试

```bash
# DSN 的 loc 必须与 MySQL 会话时区一致
export OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local'
export OUTBOX_TEST_REDIS_ADDR=127.0.0.1:7001
export OUTBOX_TEST_REDIS_PASSWORD=outbox_redis

go test -race ./...
```

## 时区约定（重要）

当前 Compose 的 MySQL 使用 `TZ=Asia/Shanghai`，因此：

- 宿主机也是 +08：`loc=Local` / `loc=Asia%2FShanghai` 均可；
- 宿主机不是 +08：用 `loc=Asia%2FShanghai`，不要用 `loc=Local`；
- 最稳妥：Compose、应用、DSN 全链路统一 UTC（MySQL `TZ=UTC` + `loc=UTC`）。

首投 `scheduled_at` 由数据库默认值 `CURRENT_TIMESTAMP(3)` 生成，不再依赖应用时钟；但读取 `scheduled_at` 时仍按 DSN 的 `loc` 解析，`loc` 与会话时区不一致会让巡检 SQL 的时长与日志时间偏移。因此部署时必须让 `loc` 与会话时区一致。

## 常见问题

- **3306 / 7001 已被占用**：先确认 `docker ps` 里是否有其他项目的 MySQL/Redis；本目录端口固定，不自动换端口。
- **集群 init 报非空节点**：说明容器重启时集群还没恢复 `cluster_state:ok`。当前脚本会先等待再判断；若手工在别处重建过集群，检查 `redis-node*/data/nodes.conf` 与命名卷是否匹配。
- **测试被 Skip**：`OUTBOX_TEST_DSN` 未设置；Redis 测试还要求 `OUTBOX_TEST_REDIS_ADDR`。
