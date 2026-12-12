# 08. 高并发压测瓶颈定位与 Kafka 异步削峰吞吐优化实战

## 1. 有什么问题？（压测暴露的真实瓶颈与根因定量拆解）

在完成双实例全栈 Docker 部署（MySQL 8.0 + Redis 7 + Kafka 3.7 KRaft + 双应用节点）后，我们在宿主机（Intel i7-14650HX 16 核 24 线程 / 32GB 内存）上对 `POST /msg/send_msg` 执行首轮基准压测（`wrk -t4 -c50 -d5s`），却只测出 **`964.62 QPS`（P50 = `41.06ms`，P99 = `166.62ms`）**。

通过逐行审计 HTTP 入口同步热路径与容器配置，我们精准排除了硬件算力不足，定位出 **四层叠加的程序与配置瓶颈**：

1. **最大瓶颈（占耗时 ~50%）：入口同步写 MySQL + MySQL 8.0 默认 `sync_binlog=1` 强刷盘 + 消费端同表写竞争**
   - 首版改造中，为了防止“消费比落库快”的竞态，将 `CreateMsgRecord`（1 次 MySQL `INSERT`）放在了 HTTP 同步线程中；同时两个实例的几十个 Kafka 消费线程立即对同一张 `t_msg_record` 并发执行 2 次状态机 `UPDATE`（`PENDING -> PROCESSING`、`PROCESSING -> SUCCEED`）。
   - 结果导致 **1,000 QPS 发送接口背后产生 3,000 TPS 的 MySQL 并发写事务**。更隐蔽的是，MySQL 8.0 默认开启 Binlog 且 `sync_binlog=1`，即便配置了 `innodb_flush_log_at_trx_commit=2`，每次事务依然在 WSL2 虚拟磁盘上执行真实 `fsync`，直接将单机 MySQL 锁死在 ~3,000 写 TPS（即发送接口 ~1,000 QPS 天花板）——**把 Kafka 异步削峰的核心价值完全抵消了**！
2. **第二大瓶颈（占耗时 ~25%）：单次发送请求串行发起 7 次独立 Redis 网络往返（RTT）**
   - 一次 `POST /msg/send_msg` 在 Tomcat 线程内串行执行：`GET template`（#1）-> `SISMEMBER blacklist:source`（#2）-> `SISMEMBER blacklist:to`（#3）-> `GET quota:source`（#4）-> `GET quota:global`（#5）-> `EVALSHA two_level_rate_limit`（#6）-> `DEL msgrecord:{brandNewMsgId}`（#7，新建雪花 ID 根本不存在于缓存，纯属无效删除！）。
   - 7 次串行 Docker 桥接网络 RTT + 重复 JSON 反序列化白白消耗 **5~10ms**，且叠加消费端 6 次 Redis 命令，把单核 Redis 的 OPS 放大了 13 倍。
3. **第三大瓶颈（占耗时 ~15%）：Kafka 同步 `.get()` 与 `linger.ms=5` 互斥打架**
   - `application-docker.yml` 配置了 `linger.ms: 5` 让 Producer 攒批，但 `SendMsgManagerImpl.SendToMq()` 却同步阻塞调用了 `kafkaTemplate.send(...).get(5, SECONDS)`，导致每个 Tomcat 工作线程被强行拖慢 5ms 等待攒批定时器超时。
4. **单节点施压未发挥双实例集群横向扩展能力**。

---

## 2. 针对此采用了什么方法？（四维协同优化架构）

我们制定并实施了 **“两级缓存降 RTT + 合并黑名单 Lua + Kafka 真异步批聚削峰 + 消费端 `INSERT IGNORE` 原子建档状态机”** 的架构级优化：

```mermaid
flowchart LR
    subgraph Before["优化前同步热路径 (~41ms P50, ~965 QPS)"]
        B1["HTTP 线程"] --> B2["7 次串行 Redis RTT<br/>(模板/黑名单x2/配额x2/限流/多余DEL)"]
        B2 --> B3["同步 MySQL INSERT<br/>(sync_binlog=1 强 fsync)"]
        B3 --> B4["同步 Kafka send().get()<br/>(硬等 linger.ms=5ms)"]
    end

    subgraph After["优化后异步削峰热路径 (~8.4ms P50, 单节点 8461 / 双节点 10296 QPS)"]
        A1["HTTP 线程"] --> A2["L1 本地缓存(5s TTL)<br/>模板+配额 0 RTT"]
        A2 --> A3["2 次合并 Lua RTT<br/>(合并黑名单 + 两级原子限流)"]
        A3 --> A4["异步 Kafka send() + lz4 攒批<br/>(0 同步 DB 写, 失败回调降级 MySQL)"]
        A4 -.->|"Kafka 磁盘削峰缓冲"| A5["消费端 INSERT IGNORE (PROCESSING)<br/>+ 状态机 CAS -> SUCCEED"]
    end
```

---

## 3. 具体的核心代码如何实现？

### 3.1 进程内 5s 短 TTL L1 本地缓存（`LocalConfigCache` + `TemplateServiceImpl` / `QuotaServiceImpl`）
将极高读、极低写的模板与两级配额配置在 Redis L2 之前增加 5 秒短 TTL 本地 L1 缓存（核心代码位于 `cn.bitoffer.msgcenter.common.cache.LocalConfigCache`），**直接省去热路径上的 3 次 Redis RTT 与 JSON 反序列化**；写路径严格执行 `先更 DB -> 删 Redis L2 -> 立即淘汰 L1`：

```java
// TemplateServiceImpl.GetTemplateWithCache（读路径：L1 -> L2 Redis -> MySQL）
LocalConfigCache.CacheLookup<TemplateModel> l1 = localCache.get(templateID);
if (l1.isHit()) {
    return l1.getValue(); // 0 网络 RTT，纯内存纳秒命中
}
// 未命中 L1 时回退 L2 Redis Cache-Aside，并回填 L1
```

### 3.2 黑名单双查合并为单次 Lua（`BlacklistServiceImpl`）
将来源方黑名单与渠道接收方黑名单合并为 1 条 Lua 脚本，把 2 次 `SISMEMBER` RTT 压缩为 1 次：

```lua
if ARGV[1] ~= '' and redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then return 1 end
if ARGV[2] ~= '' and redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then return 2 end
return 0
```

### 3.3 真正释放 Kafka 异步削峰（`SendMsgServiceImpl` + `SendMsgManagerImpl`）
- **定时消息**：保持落库 `PENDING` + 定时表 + Redis ZSet 秒桶；
- **即时消息（Kafka 主链路）**：入口零 MySQL 写盘，通过异步 `kafkaTemplate.send(topic, msgId, mqData).addCallback(...)` 立即释放 Tomcat 线程，让 `batch-size=65536` + `linger.ms=5` + `compression-type=lz4` 真正发挥批量压缩网络吞吐；若极端 Broker 不可达，失败回调自动降级落盘 MySQL 队列兜底防丢：

```java
kafkaTemplate.send(topic, msgId, mqData).addCallback(new ListenableFutureCallback<SendResult<String, String>>() {
    @Override
    public void onSuccess(SendResult<String, String> result) {
        log.debug("[SendToMq] 异步投递成功 topic={}, msgId={}", topic, msgId);
    }

    @Override
    public void onFailure(Throwable ex) {
        log.error("[SendToMq] 异步投递 Kafka 失败，触发 MySQL 队列兜底降级 msgId={}", msgId, ex);
        SendToMysql(sendMsgReq);
    }
});
```

### 3.4 消费端 `INSERT IGNORE` 原子首次建档 + 状态机 CAS（`DealMsgManagerImpl`）
落库下沉到消费端后，如何既不丢首次建档，又不破坏定时消息、重试消息与重复消费的幂等状态机？
答案是**`INSERT IGNORE`（首次原子抢占）+ `CAS UPDATE`（存量状态流转）**两步合一：

```java
private boolean claimProcessingState(String msgId, SendMsgReq req, TemplateModel tp) {
    // 1. 首次消费即时消息（DB 尚无记录）：依托 UNIQUE KEY idx_msgid，INSERT IGNORE 一次 SQL 原子建档并置 PROCESSING(2)
    if (msgRecordService.tryInsertProcessingRecord(msgId, req, tp)) {
        return true;
    }
    // 2. 记录已存在（定时消息 PENDING=1 / 退避重试 RETRYING=5 / 重复消费 SUCCEED=3）：走状态机乐观 CAS
    if (msgRecordService.compareAndSetStatus(msgId, ALLOWED_PRE_PROCESS_STATUSES, MsgStatus.Processiong)) {
        return true;
    }
    // 3. CAS 失败说明已处终态或处理中：若已 SUCCEED 则顺带补写 Redis 终态标记并幂等拦截
    MsgRecordModel record = msgRecordMapper.getMsgById(msgId);
    if (record != null && record.getStatus() == MsgStatus.Succeed.getStatus()) {
        msgIdempotentService.markSucceeded(msgId);
    }
    return false;
}
```

---

## 4. 还有其他方法吗？（削峰落库与缓存优化的候选方案对比）

| 优化维度 | 候选方案 | 优点 | 缺点与取舍 |
| :--- | :--- | :--- | :--- |
| **消息记录落库时机** | **方案 A：入口同步写前落库** | 接口返回瞬间立即可查 `PENDING` 记录，强实时可观测 | 入口 QPS 天花板被直接锁死在 MySQL 单表同步 `INSERT` 极限，削峰能力受限 |
| | **方案 B：入口零 DB 写 + 消费端 `INSERT IGNORE` 落库（本方案）** | **彻底释放 Kafka 异步削峰威力，入口轻松破万 QPS，且消费端写前建档仍保证失败重试不丢状态** | 入队到消费前的数十毫秒窗口内 DB 暂未建档（极端实时查询诉求可叠加 Redis 短暂 `PENDING` 缓存弥补） |
| | **方案 C：消费端攒批 `INSERT` 写库** | 消费端 MySQL 写压力进一步降低 10 倍 | 批量写库需重构单条幂等与部分失败补偿粒度，代码复杂度上升 |
| **热点配置缓存** | **纯 Redis L2 缓存** | 多实例毫秒级强失效 | 每次请求多消耗 3 次网络 RTT 与反序列化 CPU |
| | **5s 本地 L1 + Redis L2 两级缓存（本方案）** | **热路径 0 RTT，吞吐暴涨且大幅减轻 Redis CPU 压力** | 非当前写节点最多容忍 5 秒配置变更延迟（可通过 Redis Pub/Sub 广播淘汰 L1 进一步缩至毫秒级） |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

消息推送平台的核心架构使命就是**“用 Kafka 承接上游脉冲洪峰，保护后端 MySQL 与三方网关不被打垮”**。如果入口同步强绑定 MySQL 写盘，就违背了引入消息队列削峰的第一性原理。

采用 **方案 B** 后：
1. **入口极轻（2 次 Lua RTT + 内存雪花 + 异步 Kafka）**，即使遇到大促秒杀瞬间 10,000+ QPS，HTTP 层依然以 10ms 级延迟平稳接住流量，绝不拖垮上游业务；
2. **后台平滑泄洪**：Kafka 磁盘持久化承接海量脉冲，双实例消费者按固定线程池并发度与 `CallerRunsPolicy` 反压速率，以 MySQL 和三方网关最舒适的节奏匀速消费、原子建档并收敛至 `SUCCEED(3)`；
3. **不牺牲可靠性**：Kafka 异步失败回调降级写 MySQL 兜底 + 消费端整批处理完成手动 ACK + Redis `SETNX` & `INSERT IGNORE`/CAS 双层幂等，端到端依然严守“不丢不重”。

---

## 6. 达到了什么效果？（真实 `wrk` 压测前后实测对比）

在同一台宿主机（Docker Desktop WSL2 单机全栈同跑 MySQL + Redis + Kafka + 双应用节点）上的真实 `wrk` 压测对比数据如下（全部 **0 Non-2xx 错误、0 超时**）：

| 压测场景 | 压测参数 | 优化前 QPS | 优化后 QPS | 吞吐提升 | P50 延迟 | P99 延迟 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **同等参数基准对比（单节点）** | `-t4 -c50 -d5s` (`app-1`) | `964.62` | **`4,762.71`** | **+394% (4.94x)** | `41.06ms` -> **`8.44ms`** | `166.62ms` -> **`51.94ms`** |
| **单节点高并发压测** | `-t8 -c100 -d10s` (`app-1`) | — | **`8,461.74`** | **8.77x 基准** | **`10.36ms`** | **`48.30ms`** |
| **双实例并行集群压测** | `app-1` + `app-2` 各 `-t6 -c80 -d10s` | — | **`10,296.83`** (`5972 + 4324`) | **10.67x 基准（破万 QPS）** | **`12~14ms`** | `43.58ms` (预热节点) |

- **异步削峰闭环实证**：三轮连续压测在 25 秒内瞬间灌入超 21 万条消息，入口丝滑承接不阻塞，后台 Kafka 消费集群在压测结束后数秒内便平稳消化近 **19 万条**落地为 `status = 3 (Succeed)`，全程零 OOM、零异常报错。
- **设计思想沉淀**：**“一切性能优化始于测量，一切高吞吐架构始于将慢 IO 移出同步临界区”**——不要盲目猜瓶颈，顺着线程调用栈把每一次网络 RTT 和每一次磁盘 `fsync` 算清楚，就能用极克制的架构演进换取一个数量级的性能飞跃。
