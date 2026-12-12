# 通用消息推送系统（msg-java）

**技术栈**：`Java 11` · `Spring Boot 2.7` · `MyBatis` · `MySQL` · `Redis` · `Redisson` · `Kafka` · `Sentinel`

一个支持短信（SMS）、邮件（Email）、飞书（Lark）等多渠道的通用消息推送中台，统一对外接口与模板/配额管理，支持即时及定时推送，支持多实例无状态水平扩展，通过 Kafka 异步削峰、优先级全链路隔离、有界线程池反压、双层消费幂等、Sentinel 限流熔断与阶梯退避重试/死信队列保障消息高可靠送达。

## 核心架构能力

1. **责任链前置校验 + Lua 原子两级限流**：按 `Param -> Template -> Redis Blacklist -> Source/Global Two-Level Lua RateLimit` 自动装配校验链，单条 Lua 脚本原子校验来源方/全局两级限额并执行 `INCR + PEXPIRE`，避免高并发 Key 永不过期与配额误扣。
2. **分布式雪花算法改造**：替代无序 UUID，通过 Redis Lua 游标原子抢占 `WorkerId(0~1023)` 并由独立守护线程定期续期与停机释放，结合时钟回拨防护，优化 InnoDB 索引顺序写入性能。
3. **Cache-Aside 缓存一致性体系**：模板、来源配额、全局配额正交拆分独立缓存 Key，采用“先更新 DB 再删缓存”+ 空值哨兵防穿透 + 随机抖动 TTL 防雪崩。
4. **高可靠定时消息引擎**：MySQL 持久化消息体 + Redis ZSet 秒级稀疏时间桶索引 + Lua 有界原子扫描 + Redisson Watchdog 看门狗单线程无阻塞选主与故障转移 + 30s 低频 DB 崩溃兜底恢复。
5. **Kafka 异步削峰与全链路优先级隔离**：生产端写前落库 `PENDING` 再投递；按 `high / middle / low / retry / dlq` 拆分 Topic 与独立 Consumer Group；消费端批量拉取并在整批并行任务全部完成后手动提交 Offset。
6. **IO 密集型受控并行线程池与反压**：按优先级独立配置有界 `ArrayBlockingQueue` + `CallerRunsPolicy` 的 `ThreadPoolExecutor`，在三方网关变慢或流量突发时自动反压降速防 OOM。
7. **双层消费幂等与状态机**：Redis 24h 终态标记快筛 + Redis `SETNX` 短期并发互斥锁 + MySQL 状态机乐观 CAS（`PENDING/RETRYING -> PROCESSING -> SUCCEED/RETRYING/FAILED`）。
8. **Sentinel 通道熔断 + 阶梯退避重试 + DLQ 死信闭环**：按渠道配置慢调用比例/异常比例熔断与出口 QPS 流控，故障消息复用定时引擎按 `5s -> 15s -> 30s -> 60s -> 120s` 阶梯退避进入 `retry-topic`，超限进入 `dlq-topic` 持久化归档并支持接口人工重放。

## 深度技术文档索引（`docs/`）

- [00. 系统总体架构演进与核心设计思想总纲](./docs/00-系统总体架构演进与核心设计思想总纲.md)
- [01. 责任链前置校验与 Lua 原子两级限流实战](./docs/01-责任链前置校验与Lua原子两级限流实战.md)
- [02. 基于 Redis 租约续期的分布式雪花算法改造](./docs/02-基于Redis租约续期的分布式雪花算法改造.md)
- [03. 模板与配额 Cache-Aside 缓存一致性体系](./docs/03-模板与配额Cache-Aside缓存一致性体系.md)
- [04. 高可靠定时消息引擎（MySQL + ZSet + Lua + Redisson 选主）](./docs/04-高可靠定时消息引擎(MySQL+ZSet+Lua+Redisson选主).md)
- [05. Kafka 异步削峰、多优先级隔离与受控线程池反压设计](./docs/05-Kafka异步削峰、多优先级隔离与受控线程池反压设计.md)
- [06. 基于 Redis SETNX 与状态机的双层消费幂等架构](./docs/06-基于Redis-SETNX与状态机的双层消费幂等架构.md)
- [07. Sentinel 通道熔断、阶梯退避重试与 DLQ 死信闭环](./docs/07-Sentinel通道熔断、阶梯退避重试与DLQ死信闭环.md)
- [08. 高并发压测瓶颈定位与 Kafka 异步削峰吞吐优化实战](./docs/08-高并发压测瓶颈定位与Kafka异步削峰吞吐优化实战.md)
- [09. 生产级能力闭环：真实通道容灾、可观测性、批量与回执回调及运营台](./docs/09-生产级能力闭环：真实通道容灾、可观测性、批量与回执回调及运营台.md)

## 快速验证

```bash
# 运行全部 15 个核心机制单元测试（覆盖雪花算法、责任链与 Lua 限流、Cache-Aside、Redisson 定时引擎、反压、双层幂等、Sentinel 真实熔断与退避/DLQ）
mvn clean test
```
