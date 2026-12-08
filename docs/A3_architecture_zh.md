# SkiTrak A3 架构说明（中文版）

A3 在 A2 的基础上加了 **PostgreSQL 持久化**、**统计与分析接口**和**数据库监控**。原来 A2 的部分没有改：刷卡写入 RabbitMQ、consumer 在内存里聚合、通过 WebSocket 推实时排行榜。

![A3 架构图（中文）](A3_architecture_zh.png)

英文版：[A3_architecture.png](A3_architecture.png)，源文件：`A3_architecture_zh.svg` / `A3_architecture.svg`。

图例：
- 蓝线：A2 的写路径
- 橙线：A2 的读路径（实时排行榜）
- **绿线**：A3 的数据库写路径
- **青线**：A3 的数据库读路径
- 灰色虚线：失败消息
- 紫色点线：监控
- 粉色"新增"标签：A3 新加的组件

---

## 1. A2 → A3 改了什么

| 组件 | A2 | A3 新增 / 变化 |
|---|---|---|
| 数据库 | 没有，数据只在 consumer 内存里 | **Amazon RDS PostgreSQL 16**（db.t3.micro），不开公网访问，一张 `lift_rides` 表加 3 个索引 |
| ingest server | server-v2：只有 `POST /skiers/...` | **server-v3**：新增 `GET /skiers/{id}/stats`、`GET /metrics`（8 个查询），用 HikariCP 连接池和 `SkiTrakDao` |
| consumer | 聚合后批量 ack（每 50 条或 100 ms） | **consumer-v3**：write-behind 写库（`DbWriter`），**数据库提交后才 ack**（`AckTracker`），带熔断器和二分重试 |
| RabbitMQ | `skitrak.dlq` 收毒消息 | 新增 **`skitrak.db.dlq`**，专门收数据库拒绝写入的行 |
| 客户端 | client-part2 | **client-v3**：新增 `MetricsFetcher`，压测结束后等数据库写完，再取 8 个查询的结果 |
| 监控 | `queue_monitor.py`、`consumer_monitor.py` | 新增 **`db_monitor.sh`**，经 SSH 跳板查 RDS 的指标 |
| ingest 数量 | 测过 1 / 2 / 4 台 | A3 每次测试都用 4 台 |

---

## 2. 写路径（图中 1 → 4 → D1 → D2 → D3）

1. 客户端 `POST` 一条刷卡，ALB 转给某台 server-v3。server 校验后发布到 `skitrak.exchange`，等 broker confirm 后返回 201（步骤 1–3，和 A2 一样）。
2. **步骤 4**：`ResortConsumer` 从对应的度假村队列取到消息，然后依次：
   - `validate()`：UUID、ID、时间戳不合法的消息直接进 `skitrak.dlq`。
   - `AckTracker.register(tag)`：登记这条消息的 delivery tag。
   - 交给 `AggregatorPool` 更新内存排行榜（**步骤 5**，A2 的热路径，不等数据库）。
   - 放进 `DbWriter` 的写队列。
   - **这时候不 ack。**
3. **D1：`DbWriter`（write-behind）**
   - 有界队列（容量 100,000），4 个 db-writer 线程。
   - 攒够 500 行或等满 500 ms 就写一批。
4. **D2：批量写入**
   - SQL 是 `INSERT INTO lift_rides … ON CONFLICT (event_id) DO NOTHING`，每批一个事务。
   - JDBC 打开了 `reWriteBatchedInserts=true`，把一批改写成多行 INSERT。
   - 因为 `event_id` 是主键，RabbitMQ 重投的消息只会变成一次空操作，写入是**幂等**的。
5. **D3：提交后才 ack**
   - 提交成功后调 `AckTracker.complete(tags)`，再用 `basicAck(multiple=true)` 确认。
   - 几批数据可能乱序提交，所以 `AckTracker` 只 ack 到"最小的未提交 tag"之前，绝不越过还没提交的消息。
   - consumer 崩了也不丢数据：未 ack 的消息会被 RabbitMQ 重投。

### 写失败怎么处理

| 失败类型 | 判断方式 | 处理 |
|---|---|---|
| 数据库不可用 | SQLState `08` / `28` / `53` / `57P` | 退避重试（100 ms 翻倍到 1.6 s）。连续 5 次失败后熔断器 **OPEN 5 s**，之后放一个 **HALF_OPEN** 探测请求。这批数据不丢，也不 ack |
| 数据错误 | SQLState `22` / `23`，或者 `bind()` 抛出 RuntimeException | 不退避，直接**二分**：把这批拆成两半，各用一个事务写，只对失败的那一半继续拆。最后剩下的一条坏行发到 `skitrak.db.dlq`（publisher confirm，带 `x-failure-reason` 头），其余行正常提交并 ack |
| 数据库和 db.dlq 都失败 | — | nack 并 requeue，等以后重投 |

举例：500 行里有 1 条坏行，二分大约需要 9 层、最多 19 个事务。一条一条重写则要 500 个事务。单元测试 `DbWriterTest` 验证了这个场景。

关闭顺序：`ConsumerSupervisor.shutdown()` 先排空 `DbWriter`，再关 RabbitMQ 连接，最后关 Hikari 连接池。

---

## 3. 读路径（图中 R1 → R2）

- **R1**：客户端经 ALB 调用：
  - `GET /skiers/{id}/stats`：返回这个滑雪者在每个度假村、每天的总落差、滑行次数、最常坐的缆车（`mode()`）。没有记录返回 404，数据库出错返回 503。
  - `GET /metrics`：一次执行 8 个查询，每个查询带自己的 `latencyMs`。8 个全失败才返回 503。
- **R2**：每台 server 的 `AppLifecycle` 建一个 HikariCP 连接池：
  - 最多 10 个连接。
  - 2 s 拿不到连接就返回 503。
  - 数据库宕机时 server 照样能部署，等第一次用到时再连。
- 所有 SQL 都放在 `dao/SkiTrakDao.java` 里，用 `PreparedStatement` 加 try-with-resources。**聚合在 SQL 里做**（`GROUP BY`），不把原始行拉到 Java 里算。

### 8 个查询

| # | 查询 | 用到的索引 |
|---|---|---|
| Q1 | 滑雪者按度假村 / 天统计 | `idx_rides_skier` |
| Q2 | 某度假村某天的排行榜 | `idx_rides_resort_day_skier`（只扫索引） |
| Q3 | 滑雪者去过哪些度假村 | `idx_rides_skier` |
| Q4 | 时间窗内的活跃滑雪者数 | `idx_rides_event_ts` |
| Q5 | 每分钟刷卡数 | — |
| Q6 | 头部滑雪者 | — |
| Q7 | 热门度假村 | — |
| Q8 | 参与模式 | — |

---

## 4. 数据库设计（`database/schema.sql`）

```sql
CREATE TABLE lift_rides (
  event_id    UUID PRIMARY KEY,          -- 幂等写入的关键
  skier_id    INT NOT NULL,
  resort_id   INT NOT NULL,
  day_id      INT NOT NULL,
  lift_id     INT NOT NULL,
  vertical    INT NOT NULL,
  ride_time   INT NOT NULL,
  event_ts    TIMESTAMPTZ NOT NULL,
  inserted_at TIMESTAMPTZ NOT NULL DEFAULT now()   -- 写入延迟 = inserted_at - event_ts
);
CREATE INDEX idx_rides_skier            ON lift_rides (skier_id);
CREATE INDEX idx_rides_resort_day_skier ON lift_rides (resort_id, day_id, skier_id) INCLUDE (vertical);
CREATE INDEX idx_rides_event_ts         ON lift_rides (event_ts) INCLUDE (skier_id);
```

RDS 配置：
- 不开公网访问；安全组只允许 ingest 和 consumer 的安全组访问 5432 端口；连接用 `sslmode=require`。
- 存储是 gp3。
- **连接预算**：`max_connections` = 79，实际约 44 个（4 台 server × 10 + 4 个 writer），留有余量。

---

## 5. 监控

| 工具 | 看什么 | 怎么连 |
|---|---|---|
| `queue_monitor.py`（A2） | 队列深度 | RabbitMQ 管理 API :15672 |
| `consumer_monitor.py`（A2） | consumer 的处理量、延迟。A3 新增 `dbRowsWritten`、`dbPending`、熔断状态、`rowsDeadLettered` | consumer :8081 `/metrics` |
| **`db_monitor.sh`**（A3） | TPS、每秒插入数、缓存命中率、锁等待、WAL、库和表的大小、按客户端统计的连接数 → CSV | Mac 通过 SSH ControlMaster 连到 consumer EC2，再用 psql 连 RDS。密码用 `read -s` 只问一次，经 stdin 传，不出现在命令行里 |
| RDS CloudWatch | 数据库的 CPU、内存、IOPS | AWS 控制台 |

---

## 6. 关键参数

| 参数 | 值 | 位置 |
|---|---|---|
| `DB_BATCH_SIZE` / `DB_FLUSH_MS` | 500 行 / 500 ms | consumer-v3 |
| `DB_WRITER_THREADS` | 4 | consumer-v3 |
| `DB_QUEUE_CAPACITY` | 100,000 | consumer-v3 |
| `DB_CB_FAILURES` / `DB_CB_OPEN_MS` | 5 次 / 5000 ms | consumer-v3 |
| `PREFETCH_COUNT` | 200（提交后才 ack，所以 prefetch 会限制吞吐） | consumer-v3 |
| Hikari（server） | 最多 10 个连接，`connectionTimeout` 2 s | server-v3 `AppLifecycle` |
| Hikari（consumer） | 4 个连接，`connectionTimeout` 2 s，`socketTimeout` 30 s | consumer-v3 `ConsumerApp` |

A3 的压测结果（baseline 500k、stress 1M、endurance 1.25M、batch 实验）在 `load-tests/` 下。
