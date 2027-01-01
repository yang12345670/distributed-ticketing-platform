# 声场票务 · Distributed Ticketing Platform

Go + React/TypeScript 的单场演出票务系统。内置一场演出、96 个座位和每座 ¥380 的示例票价。一个浏览器会话可以购买多张票，每次只锁一个座位。支付为模拟支付，不采集银行卡信息，也不会扣款。

## 启动

安装 Docker 和 Compose v2，启动 Docker 后，在仓库根目录执行以下命令。

```sh
docker compose up -d --build
```

打开 [http://127.0.0.1:8080](http://127.0.0.1:8080)。首次启动需要拉取镜像、构建前端并初始化 MySQL。应用会自动建表和补齐座位，重启保留已有订单。查看日志可运行 `docker compose logs -f app`，停止可运行 `docker compose down`。MySQL 使用命名卷，普通停止不会清空数据。

1. 选择座位并确认锁座。默认 5 分钟内可付款，也可以取消。超时会自动归还座位。
2. 模拟支付后，订单先显示已支付。Kafka 消费者确认后会显示电子票。刷新页面可从「我的订单」重新查看。
3. 体验排队时，执行 `QUEUE_MAX_ACTIVE=1 HOLD_SECONDS=20 docker compose up -d`，再分别打开普通窗口和隐私窗口。第一个窗口进入选座，第二个窗口显示排位。第一个窗口付款或停止续租后，队首自动入场。

匿名会话凭证保存在当前浏览器的 localStorage。清空浏览器数据或更换浏览器后无法找回原会话。演示配置只将应用端口绑定到本机，使用单节点组件和开发凭据。上线前需补充正式身份验证、支付渠道与退款对账、密钥管理、传输加密及高可用部署。

## 工作原理

- **等候室**。每个 API 实例都调用同一份 [Redis Lua 脚本](internal/queue/poll.lua)。有序集合保存先后顺序，令牌桶控制每秒放行量，同时限制选座人数。令牌补充速率会随预订耗时的指数移动平均值和排队人数调整。等候心跳 45 秒过期，选座许可每 5 秒续期，20 秒未续期即释放。付款与取消已有订单无需重新排队。
- **防止重复售票**。Redis 按座位短暂互斥，只有持有相同随机标识的请求才能释放锁。最终归属由 MySQL 事务中的 `UPDATE seats SET order_id=? WHERE id=? AND order_id IS NULL` 决定。更新行数必须为 1。Redis 锁提前失效也不会让第二笔订单提交。Redis 不可用时拒绝新入场和锁座，已锁座订单仍可直接支付或取消。
- **订单状态**。订单由 `held` 转为 `paid`、`cancelled` 或 `expired`。付款、取消和后台超时任务锁定同一订单行，再以数据库时间判断到期。取消和过期只释放仍属于该订单的座位。后台每秒扫描到期订单，应用重启后继续扫描。重复付款不会重复写入付款事件。
- **出票恢复**。库存、订单与 Outbox 在同一事务中提交。转发器使用短租约认领待发送消息。消费者校验原始事件、按订单号和版本去重、更新订单副本后再提交 Kafka 偏移量。消息允许重复和乱序，已处理的新状态不会退回旧状态。Kafka 故障时已付款座位维持已售，恢复后自动补发。详见[故障排查与恢复](internal/events/README.md)。

## 接口

会话接口返回 `token`。访问排队和订单接口时发送 `Authorization: Bearer <token>`。时间使用带时区的 ISO 格式，价格单位为人民币元。

| 方法 | 路径 | 用途 |
|---|---|---|
| POST | `/api/session` | 签发匿名凭证 |
| GET | `/api/event` | 场次、价格和座位状态 |
| GET | `/api/queue` | 加入或续租，返回 admitted、position、depth 和 retryMs |
| POST | `/api/orders` | 提交 `{"seatId":"A1"}`，重试同一请求时复用 `Idempotency-Key` |
| GET | `/api/orders` | 本人订单，按创建时间倒序，ticketReady 表示已出票 |
| POST | `/api/orders/{id}/pay` | 模拟付款 |
| POST | `/api/orders/{id}/cancel` | 取消预订 |
| GET | `/api/health` | 检查 MySQL 和 Redis，Kafka 暂停不影响接单 |

非法请求返回 400，凭证无效返回 401，未入场返回 403，不存在或他人的订单返回 404，座位或状态冲突返回 409，依赖暂不可用返回 503。

## 开发与验证

### 完整测试

需要 Node.js 24、Docker 和 Compose v2。在仓库根目录运行以下命令。

```sh
npm --prefix web ci
(cd web && npx playwright install chromium)
node scripts/verify.mjs
```

已有 Chrome 时可省略浏览器安装，最后一步执行 `CHROME_CHANNEL=chrome node scripts/verify.mjs`。使用独立版 docker-compose 时可通过 `COMPOSE_BIN` 指定其路径。

验证脚本使用随机 Compose 项目名、临时数据库卷和动态端口，退出时清理该项目。它会执行 Go 竞态检测和集成测试、前端组件测试与构建，再停止 Kafka、完成购票、重启后端、恢复 Kafka，比对电子票与整张座位表。最后用两个独立浏览器会话测试排队、取消、恢复、支付和过期。并发测试覆盖 64 个请求争抢同一座位，以及全部请求绕过 Redis 锁的情形。

以上是功能验证。原设计的 10 万并发、每秒 2,000 次预订、P95 低于 100 毫秒和 30 秒恢复属于待压测目标，本项目没有将它们列为已实现的性能数据。

### 本机开发

使用 Go 1.25.5 或更高版本、Node.js 24、MySQL 8、Redis 7 或以上以及 Kafka。原生运行时先准备独立的数据库，并使 Kafka 公布的地址可从本机访问。Compose 默认不会把数据库或消息端口暴露到宿主机。

```sh
export MYSQL_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket'
export REDIS_ADDR='127.0.0.1:6379'
export KAFKA_ADDR='127.0.0.1:9092'
npm --prefix web ci
npm --prefix web run build
go run ./cmd/server
```

开发时可另开终端运行 `npm --prefix web run dev`，Vite 将 API 代理到本机 8080。可用 `HTTP_ADDR` 和 `WEB_DIST` 改变 Go 监听地址和静态目录。Compose 对外端口由 `APP_PORT` 指定。原生运行和 Compose 都支持 `HOLD_SECONDS`、`QUEUE_MAX_ACTIVE`、`QUEUE_RATE`，默认分别为 300、100、20。

```sh
go vet ./...
npm --prefix web test
# 仅使用独立测试库与服务。转发器扫描整个测试库，测试会创建和删除临时 Kafka 主题。
TEST_DSN='ticket:ticket@tcp(127.0.0.1:3306)/ticket_test?parseTime=true' \
  go test -race -count=1 -p 1 -v ./...
```

以上命令沿用已导出的 REDIS_ADDR 和 KAFKA_ADDR。测试库须提前创建，账号需有建表和创建临时表权限。集成测试使用独立 Redis 实例的 0、13、14 号库。缺少对应环境变量时 Go 会跳过相关集成测试。
