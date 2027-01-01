# 订单消息与补发

订单和座位以 MySQL 为准。消费者只更新出票所需的订单副本 `order_projection`，重放消息不会再次扣款或占座。订单查询会核对订单号、用户、座位、版本和已支付状态，匹配后返回 `ticketReady: true`。

## 运行配置

- `KAFKA_ADDR` 指向单个可访问的 Kafka 引导地址，默认 `127.0.0.1:9092`。本地示例使用明文连接。
- `KAFKA_TOPIC` 默认 `ticketing.orders.v1`。进程启动时尝试创建 3 个分区、1 个副本的主题，已有主题沿用其配置。单副本用于本地演示。独立数据库应使用不同的主题，同一数据库的所有服务实例共享主题和消费组 `<主题名>.projection`。
- 需要 MySQL 8 的 InnoDB 和 `SKIP LOCKED`。时间统一为 UTC。示例保留发件箱和收件箱历史记录，没有自动归档。

## 故障时会发生什么

1. 创建预留、支付、取消、过期都在写订单和库存的同一事务中通过 `Append` 写入 `outbox`。事务回滚时消息一起撤销。
2. 转发器每批认领至多 128 条消息，提交数据库事务后才访问 Kafka。按订单号分区，等待所有同步副本确认。进程崩溃、发送失败或消费者未落库时，10 秒租约到期后可重新发送。租约长度不代表端到端恢复时间。
3. 消费者在同一事务中比对发件箱原始字节、按订单号和版本写入唯一的 `inbox` 记录、更新订单副本并清空 `next_attempt`。每条事件包含完整订单，版本 2 的最终状态先到时，迟到的版本 1 无法把订单退回预留状态。
4. 数据库提交后才提交 Kafka 偏移量。投影写入失败会回滚收件箱并重试当前消息。偏移量提交失败时，重复投递由收件箱去重。损坏或找不到对应发件箱记录的消息会跳过，未处理的原始记录仍可补发。

### 排查出票延迟

`published_at` 表示消息已获确认。查询仍在等消费者处理的订单可使用以下 SQL。

```sql
SELECT order_id, version, published_at, next_attempt
FROM outbox
WHERE next_attempt IS NOT NULL
ORDER BY next_attempt, id
LIMIT 50;
```

常规停机或断网只需恢复服务。若人工维护导致某笔订单的副本丢失，且原始发件箱记录完整，可核对订单号后定向重建。下例只处理副本缺失的订单。

```sql
SET @id = '替换为待恢复的订单号';
START TRANSACTION;
DELETE FROM inbox
WHERE order_id = @id AND NOT EXISTS (
  SELECT 1 FROM order_projection WHERE order_id = @id
);
UPDATE outbox SET next_attempt = UTC_TIMESTAMP(6)
WHERE order_id = @id AND NOT EXISTS (
  SELECT 1 FROM order_projection WHERE order_id = @id
);
COMMIT;
```

这套流程依赖 MySQL 保留的原始订单和发件箱记录。数据库整体丢失时需要从备份恢复。

## 测试

使用独立的空测试库。转发器会扫描整个测试库的发件箱。测试用户需要建表和创建临时表的权限，Kafka 需要允许创建测试主题。缺少环境变量时会跳过相应集成测试。

```sh
TEST_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket_test?parseTime=true' \
KAFKA_ADDR=127.0.0.1:9092 \
go test -race -count=1 -v ./internal/events
```

测试覆盖事务回滚、篡改消息、重复与倒序投递、消费者写入故障，以及模拟首次发送失败后通过真实 Kafka 完成补发和消费。
