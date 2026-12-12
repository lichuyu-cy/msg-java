# 10. 通用消息推送系统核心链路 Mermaid 详细全景图

> 本文档完整梳理 `bitstorm-svr-msgcenter` 的 8 大核心技术链路，所有类名、方法名、Redis Key、Lua 脚本、Kafka Topic/ConsumerGroup、MySQL 表名与状态码均与项目源码一一对应。

---

## 1. 全局系统架构与核心数据流总览

```mermaid
flowchart TB
    subgraph Entry["接入层与全链路追踪"]
        C1["上游业务方 / Web 运营控制台"] --> TF["TraceIdFilter (挂载 MDC TraceId)"]
        TF --> CTRL["MsgCenterController / OpsConsoleController"]
    end

    subgraph PreCheck["责任链前置校验 (SendMsgCheckChain)"]
        CTRL --> H1["1. ParamCheckHandler (必填参数/优先级校验)"]
        H1 --> H2["2. TemplateCheckHandler (L1/L2缓存 + 状态生效 + 占位符强校验)"]
        H2 --> H3["3. BlacklistCheckHandler (单次 Lua 合并校验 Source + To)"]
        H3 --> H4["4. QuotaRateLimitCheckHandler (来源/全局两级 Lua 原子计数 + PEXPIRE)"]
    end

    subgraph Dispatch["雪花 ID 分配与三路分流"]
        H4 --> SF["SnowflakeIdGenerator (Redis Lua 租约 WorkerId)"]
        SF -->|"即时消息主链路"| KPROD["Kafka 异步生产者 (按优先级路由 Topic)"]
        SF -->|"定时消息 (sendTimestamp > now)"| TWRITE["t_msg_record + t_msg_tmp_queue_timer + Redis ZSet 秒级桶"]
        SF -->|"批量群发 (/msg/batch_send)"| BFO["BatchSendService (t_msg_batch_task + batch-fanout 异步拆包)"]
        BFO -->|"逐条复用完整校验链"| H1
    end

    subgraph MQ["Kafka 优先级隔离与定时调度引擎"]
        KPROD --> TH["high-topic (6P / 验证码与高优告警)"]
        KPROD --> TM["middle-topic (6P / 交易与业务通知)"]
        KPROD --> TL["low-topic (6P / 电商营销群发)"]
        TWRITE --> TIMER["TimerMsgConsumer (Redisson Watchdog 选主 + 200ms Lua 弹桶 + 30s 宕机兜底)"]
        TIMER -->|"到期投递"| KPROD
        TIMER -->|"退避到期投递"| TR["retry-topic (3P / 阶梯退避重试)"]
    end

    subgraph Consume["批量消费、有界池反压与三层幂等"]
        TH --> CH["high-group + highMsgConsumeExecutor (CallerRunsPolicy)"]
        TM --> CM["middle-group + middleMsgConsumeExecutor (CallerRunsPolicy)"]
        TL --> CL["low-group + lowMsgConsumeExecutor (CallerRunsPolicy)"]
        TR --> CR["retry-group + retryMsgConsumeExecutor (CallerRunsPolicy)"]
        CH & CM & CL & CR --> DEAL["DealMsgManagerImpl (Redis终态快筛 -> SETNX锁 -> INSERT IGNORE/CAS状态机)"]
    end

    subgraph Protect["Sentinel 限流熔断与多供应商容灾"]
        DEAL --> SENT["ChannelSentinelExecutor (慢调用/异常比例熔断 + QPS流控 + Prometheus)"]
        SENT -->|"EMAIL"| EM["EmailServiceImpl (主 QQ SMTP 池 -> 故障切换备用 QQ SMTP 池)"]
        SENT -->|"LARK"| LK["LarkServiceImpl (飞书 Bot v2 HMAC 签名 + 连接池 + 智能外网代理)"]
        SENT -->|"SMS"| SM["SMSServiceImpl (阿里云主/腾讯云备 或 Mock 仿真自动回执)"]
        SENT -->|"异常 / 熔断拦截"| RETRY["RetryAndDlqCoordinator (5s->15s->30s->60s->120s 退避 / 超限转 DLQ)"]
        RETRY -->|"retryCount < maxRetry"| TWRITE
        RETRY -->|"不可重试或超限"| DLQT["dlq-topic -> DlqMsgConsumer -> t_msg_dead_letter"]
    end

    subgraph Closure["回执闭环、可观测与治理"]
        SM -->|"运营商/仿真回执"| RCP["DeliveryReceiptService (/msg/receipt/channel -> 更新终态 7/8)"]
        DEAL & RCP & RETRY --> CB["UpstreamCallbackService (HMAC-SHA256 异步回调 notifyUrl)"]
        SENT & DLQT --> ALT["RealAlertService (冷却去重 + 真实飞书告警)"]
        DLQT -->|"运维台一键重放"| KPROD
    end
```

---

## 2. 链路一：消息发送入口、责任链前置校验与异步削峰入队

```mermaid
sequenceDiagram
    autonumber
    participant Client as 上游业务方 / Web控制台
    participant Filter as TraceIdFilter
    participant Service as SendMsgServiceImpl
    participant Chain as SendMsgCheckChain
    participant Cache as LocalConfigCache(L1) & Redis(L2)
    participant MySQL as MySQL (模板/配额/定时表)
    participant SF as SnowflakeIdGenerator
    participant Kafka as Kafka Cluster

    Client->>Filter: POST /msg/send_msg (JSON请求体, 可选 X-Trace-Id)
    Filter->>Filter: 复用或生成 TraceId 并写入 MDC + 响应头
    Filter->>Service: SendMsg(sendMsgReq)

    rect rgb(30, 41, 59)
        Note over Service,MySQL: 责任链前置校验 (Ordered 顺序执行，任一失败立即抛 BusinessException)
        Service->>Chain: execute(SendMsgCheckContext)
        Chain->>Chain: 1. ParamCheckHandler: 校验 to/templateId/priority/sendTimestamp 合法性
        Chain->>Cache: 2. TemplateCheckHandler: L1 本地缓存 -> L2 Redis 查模板
        alt 缓存未命中
            Cache->>MySQL: SELECT t_msg_template WHERE template_id=?
            MySQL-->>Cache: 回填 Redis(TTL) + L1 本地缓存 (防穿透空值占位)
        end
        Chain->>Chain: 校验模板状态 == NORMAL(2) 且所有 ${var} 占位符非空
        Chain->>Cache: 3. BlacklistCheckHandler: 单次 Lua 原子检查 SISMEMBER(source黑名单) OR SISMEMBER(to黑名单)
        alt 命中黑名单
            Cache-->>Client: 40301 拦截拒绝 (0 DB 消耗)
        end
        Chain->>Cache: 4. QuotaRateLimitCheckHandler: 查来源配额 & 全局配额 (L1->L2->DB)
        Chain->>Cache: 执行限流 Lua: INCR + (cnt==1 时 PEXPIRE 窗口ms) 判断是否超阈值
        alt 来源方或全局超限
            Cache-->>Client: 42900 触发限流拒绝
        end
    end

    Service->>SF: nextIdStr() 生成趋势递增 64位雪花 msgId
    Service->>Service: 绑定 traceId 并上报 Prometheus received 指标

    alt 定时消息 (sendTimestamp > now)
        Service->>MySQL: INSERT t_msg_record (status=1 Pending)
        Service->>MySQL: INSERT t_msg_tmp_queue_timer (status=1 Pending)
        Service->>Cache: ZADD XMSG:timer:zset score=秒级时间戳 member=秒桶Key
        Service-->>Client: 返回 msgId (等待定时引擎到期触发)
    else 即时消息 (Kafka 异步削峰主链路)
        Service->>Kafka: SendToMq -> kafkaTemplate.send(high/middle/low-topic, msgId, json)
        Note right of Kafka: 异步发送不阻塞等待 DB 落库，由消费端 INSERT IGNORE 建档，释放 8k~10k+ QPS
        Service-->>Client: 立即返回 msgId
    end
```

---

## 3. 链路二：Kafka 优先级隔离批量消费、有界池反压与三层幂等状态机

```mermaid
sequenceDiagram
    autonumber
    participant Kafka as Kafka Topic (high/middle/low/retry)
    participant Consumer as KafkaMsgConsumer (Batch Listener)
    participant Pool as 独立有界 ThreadPoolExecutor
    participant Deal as DealMsgManagerImpl
    participant Redis as Redis (终态标记 + SETNX锁)
    participant MySQL as MySQL (t_msg_record + t_msg_batch_task)
    participant Sent as ChannelSentinelExecutor
    participant CB as UpstreamCallbackService

    Kafka->>Consumer: poll 批量拉取 List<ConsumerRecord> (enable-auto-commit=false)
    loop 遍历本批每条 record
        Consumer->>Pool: CompletableFuture.runAsync(processSingleRecord)
        Note over Consumer,Pool: 队列满载时触发 CallerRunsPolicy，由 Kafka 监听线程同步执行，自动放慢 poll 节奏防 OOM
    end

    par 并发执行单条消息 (挂载上游 TraceId 到 MDC)
        Pool->>Deal: DealOneMsg(sendMsgReq)

        rect rgb(22, 32, 51)
            Note over Deal,MySQL: 三层消费幂等与状态机防重
            Deal->>Redis: 第1层: EXISTS XMSG:idemp:done:{msgId} (24h终态快筛)
            alt 已命中成功终态
                Redis-->>Deal: true -> 直接幂等跳过
            end
            Deal->>Redis: 第2层: SET XMSG:idemp:lock:{msgId} {token} NX PX 60000
            alt 未抢到锁 (并发重入)
                Redis-->>Deal: false -> 跳过并发重入
            end
            Deal->>MySQL: 第3层: INSERT IGNORE t_msg_record (status=2 Processing)
            alt 记录已存在 (affected=0, 如定时/重试/重投消息)
                Deal->>MySQL: CAS UPDATE status=2 WHERE msg_id=? AND status IN (1 Pending, 5 Retrying)
                alt CAS 失败 (已为 Succeed/Delivered/Cancelled/Processing)
                    MySQL-->>Deal: 0 rows -> 同步补写 Redis 终态标记并幂等返回
                end
            end
        end

        Deal->>Deal: 渲染模板 content 与 subject 中的 ${var} 占位符
        Deal->>Sent: executeWithSentinel(channelEnum, pushService, base)
        Sent-->>Deal: 推送成功，返回实际执行供应商 executedProvider

        Deal->>MySQL: CAS UPDATE status=3(Succeed), provider=? WHERE msg_id=? AND status=2
        Deal->>Redis: SET XMSG:idemp:done:{msgId} "1" EX 86400
        opt 属于批量任务 (batchId != null)
            Deal->>MySQL: UPDATE t_msg_batch_task SET success_count=success_count+1 (达总数自动置已完成)
        end
        opt 配置了 notifyUrl
            Deal->>CB: notifyAsync(受理成功状态 + HMAC-SHA256 签名)
        end
        Deal->>Redis: finally: Lua 校验 token 原子 DEL 释放 SETNX 锁
    end

    Consumer->>Consumer: CompletableFuture.allOf(futures).join() 等待整批安全落地
    Note right of Consumer: 成功 / 幂等跳过 / 已安全转储重试或 DLQ 均视为安全落地
    Consumer->>Kafka: ack.acknowledge() 手动提交 Offset
```

---

## 4. 链路三：Sentinel 熔断限流、多供应商主备容灾、阶梯退避与 DLQ 重放闭环

```mermaid
flowchart TD
    START["DealMsgManagerImpl 发起通道推送"] --> ENTRY["ChannelSentinelExecutor: SphU.entry(msg:channel:EMAIL/SMS/LARK)"]
    ENTRY -->|"触发 QPS流控 / 慢调用比例熔断 / 异常比例熔断"| BLOCK["捕获 BlockException"]
    BLOCK --> B1["记录 Sentinel Blocked 指标 (Prometheus)"]
    B1 --> B2["RealAlertService: 冷却期去重 -> 发送真实飞书熔断告警"]
    B2 --> B3["抛出 ChannelCircuitBreakException"]

    ENTRY -->|"放行进入三方通道策略"| CH{"按 ChannelEnum 路由供应商"}

    CH -->|"1 - EMAIL"| EM1["主邮箱: EMAIL_QQ_PRIMARY (PooledSmtpMailSender 连接池)"]
    EM1 -->|"成功"| OK["记录 executedProvider & 耗时指标 -> 状态机收敛 Succeed(3)"]
    EM1 -->|"异常或故障注入"| EM2["无缝容灾切换备用邮箱: EMAIL_QQ_BACKUP (PooledSmtpMailSender)"]
    EM2 -->|"成功"| OK
    EM2 -->|"主备全败"| EX["Tracer.trace(ex) 上报 Sentinel 异常统计 + 抛异常"]

    CH -->|"2 - SMS"| SM1["主短信: 阿里云 / MOCK_SMS_PRIMARY"]
    SM1 -->|"成功"| OK
    SM1 -->|"失败"| SM2["容灾切换备短信: 腾讯云 / MOCK_SMS_BACKUP"]
    SM2 -->|"成功"| OK
    SM2 -->|"主备全败"| EX

    CH -->|"3 - LARK"| LK1["飞书 Bot v2 (SharedHttpClientHolder + HMAC-SHA256 签名 + 智能外网代理)"]
    LK1 -->|"code == 0"| OK
    LK1 -->|"HTTP/网络/业务错误"| EX

    B3 & EX --> COORD["KafkaMsgConsumer 捕获异常 -> RetryAndDlqCoordinator.handleConsumeFailure"]
    COORD --> CHK1{"是否 NonRetryableMsgException?"}
    CHK1 -->|"是 (如模板不存在/参数非法)"| TODLQ["更新 t_msg_record status=4(Failed) -> 投递 Kafka dlq-topic"]
    CHK1 -->|"否"| CHK2{"currentRetryCount >= maxRetryCount (默认5)?"}
    CHK2 -->|"是 (重试耗尽)"| TODLQ
    CHK2 -->|"否 (允许退避重试)"| BACKOFF["计算阶梯延迟: 5s -> 15s -> 30s -> 60s -> 120s"]
    BACKOFF --> UPDRETRY["MySQL 更新 retry_count+1, status=5(Retrying)"]
    UPDRETRY --> ENQTIMER["copyForRetry(priority=RETRY) -> SendToTimer 写入定时表 + Redis ZSet"]
    ENQTIMER -->|"到期后由 TimerMsgConsumer 弹出"| RTOPIC["投递独立 Kafka retry-topic (不冲击正常高中低优流量)"]

    TODLQ --> DLQC["DlqMsgConsumer 消费 dlq-topic -> upsert t_msg_dead_letter(status=0)"]
    DLQC --> DLQALT["RealAlertService 触发飞书死信告警 + 上游 notifyUrl 失败回调 + 批次 fail_count+1"]
    DLQALT --> REPLAY["运维台排查后点击 /msg/dlq/replay 一键重放"]
    REPLAY --> REENQ["重置 retry_count=0, status=Pending -> 标记死信 status=1 -> 重新投递原优先级 Topic"]
```

---

## 5. 链路四：分布式定时调度、Redisson 选主故障转移、宕机兜底与定时撤回

```mermaid
sequenceDiagram
    autonumber
    participant User as 上游业务方
    participant App1 as 实例 A (timer-leader-scheduler)
    participant App2 as 实例 B (timer-leader-scheduler)
    participant Redis as Redis (Redisson锁 + Timer ZSet)
    participant MySQL as MySQL (t_msg_tmp_queue_timer)
    participant Kafka as Kafka (高/中/低/重试 Topic)

    rect rgb(24, 34, 54)
        Note over App1,Redis: 1. 多节点无阻塞选主与 Watchdog 自动续期
        App1->>Redis: leaderLock.tryLock(waitTime=0, leaseTime=-1)
        Redis-->>App1: 获取成功 (激活 30s Watchdog 每 10s 自动续期, currentLeader=true)
        App2->>Redis: 每 3s 非阻塞 tryLock(0, -1)
        Redis-->>App2: 获取失败 (Standby 备节点待命，不扫表)
    end

    rect rgb(20, 42, 46)
        Note over App1,Kafka: 2. 高频快速路径 (每 200ms 执行一次)
        App1->>App1: 复核 leaderLock.isHeldByCurrentThread() 防脑裂
        App1->>Redis: Lua 脚本原子执行: ZRANGEBYSCORE(0, nowSec) + ZREM 弹出到期秒级桶
        alt 存在到期桶
            App1->>MySQL: 分页查询 SELECT t_msg_tmp_queue_timer WHERE send_timestamp<=now AND status=1 LIMIT 100
            loop 逐批投递
                App1->>MySQL: CAS UPDATE status=2(Processing) WHERE msg_id=? AND status=1
                App1->>Kafka: 异步投递至目标优先级 Topic (或 retry-topic)
                App1->>MySQL: UPDATE status=3(Succeed)
            end
        end
    end

    rect rgb(46, 36, 22)
        Note over App1,MySQL: 3. 低频宕机自愈兜底路径 (每 30s 执行一次)
        App1->>MySQL: 扫描滞留超过 5s 仍为 Pending(1) 的漏网任务 (封堵 ZREM 后宕机窗口)
        App1->>MySQL: 扫描卡死超过 120s 仍为 Processing(2) 的僵尸任务并重置为 Pending(1) 重新投递
    end

    rect rgb(48, 24, 32)
        Note over User,MySQL: 4. 定时消息未触发前主动撤回 (/msg/cancel_timer)
        User->>MySQL: CAS UPDATE t_msg_tmp_queue_timer SET status=6(Cancelled) WHERE msg_id=? AND status=1
        alt affected == 1
            User->>MySQL: CAS UPDATE t_msg_record SET status=6(Cancelled) WHERE msg_id=? AND status=1
            User-->>User: 若配置 notifyUrl，触发上游撤回态异步签名回调
        else affected == 0
            MySQL-->>User: 报错: 消息已触发或不存在，无法撤回
        end
    end

    rect rgb(30, 26, 52)
        Note over App1,App2: 5. 主节点优雅停机或异常宕机故障转移
        App1->>Redis: 优雅停机主动 unlock() (或宕机后 Watchdog 停止，30s 锁自动过期)
        App2->>Redis: 备节点 tryLock(0, -1) 成功 -> 升级为新 Leader 接管调度
    end
```

---

## 6. 链路五：批量异步群发拆包削峰、运营商送达回执与 HMAC 上游回调闭环

```mermaid
sequenceDiagram
    autonumber
    participant Biz as 上游业务方 / 运营台
    participant BatchSvc as BatchSendServiceImpl
    participant Fanout as batch-fanout 有界线程池
    participant SendSvc as SendMsgServiceImpl (责任链+Kafka)
    participant Carrier as 三方网关 / 仿真运营商
    participant ReceiptSvc as DeliveryReceiptService
    participant CallbackSvc as UpstreamCallbackService
    participant Upstream as 上游回调端点 (/mock/upstream_callback)

    rect rgb(22, 38, 52)
        Note over Biz,SendSvc: 阶段 A: 批量任务秒级受理与异步拆包削峰
        Biz->>BatchSvc: POST /msg/batch_send (templateId, commonData, recipients[<=5000], notifyUrl)
        BatchSvc->>BatchSvc: 校验模板已生效 + 生成雪花 batchId("B"+id) + 挂载 traceId
        BatchSvc->>BatchSvc: INSERT t_msg_batch_task (status=1 拆包中, total_count=N)
        BatchSvc->>Fanout: 异步提交 fanoutBatch 任务 (透传 traceId)
        BatchSvc-->>Biz: 秒级返回 batchId (绝不阻塞 HTTP 连接)

        loop 遍历每个接收人 (合并 commonData + 个性化变量)
            Fanout->>SendSvc: SendMsg(subReq 携带 batchId & traceId)
            Note right of SendSvc: 复用完整责任链(黑名单/变量校验/限流) + Kafka 异步削峰
            alt 单条校验拦截失败
                Fanout->>BatchSvc: immediateFail++
            else 成功入队
                Fanout->>BatchSvc: dispatched++
            end
        end
        Fanout->>BatchSvc: 更新 t_msg_batch_task (dispatched_count, fail_count, status=2 推送中)
    end

    rect rgb(24, 46, 36)
        Note over SendSvc,Upstream: 阶段 B: 消费推送、运营商送达回执与 HMAC-SHA256 双向闭环
        SendSvc->>Carrier: 消费端通过 Sentinel + 通道网关推送消息
        Carrier-->>SendSvc: 返回 200 受理成功 (status=3 Succeed)
        SendSvc->>CallbackSvc: 首次异步回调上游 (status=3 网关已受理)
        CallbackSvc->>Upstream: POST notifyUrl (Header: X-Msg-Signature=HMAC-SHA256, X-Trace-Id)

        Note over Carrier,ReceiptSvc: 运营商异步投递完成后回推最终触达回执
        Carrier->>ReceiptSvc: POST /msg/receipt/{channel} (msgId, delivered=true/false, code=DELIVRD/UNDELIV)
        ReceiptSvc->>ReceiptSvc: UPDATE t_msg_record status=7(Delivered)/8(Undelivered), receipt_info
        ReceiptSvc->>ReceiptSvc: 失效 Redis 记录缓存 + 上报 Prometheus receipt 指标
        ReceiptSvc->>CallbackSvc: 二次异步回调上游最终触达态 (status=7/8)
        CallbackSvc->>Upstream: POST notifyUrl (带时间戳 + HMAC-SHA256 签名)
        Upstream->>Upstream: 重算 HMAC-SHA256 校验签名并记录审计日志
    end
```

---

## 7. 链路六：Snowflake WorkerId 租约管理 & Cache-Aside 多级缓存一致性

```mermaid
sequenceDiagram
    autonumber
    participant App as MsgCenter 实例启动 / 运行 / 停机
    participant Alloc as RedisWorkerIdAllocator
    participant Redis as Redis
    participant SF as SnowflakeIdGenerator
    participant TplSvc as TemplateServiceImpl / QuotaServiceImpl
    participant MySQL as MySQL

    rect rgb(24, 34, 54)
        Note over App,SF: A. Snowflake WorkerId 原子租约与自动续期
        App->>Alloc: 启动 @PostConstruct: allocateAndStartRenew()
        Alloc->>Redis: 执行 ALLOCATE_LUA: INCR 游标后环形扫描 0~1023，原子 SET NX PX 90000
        Redis-->>Alloc: 返回唯一空闲 workerId (如 1)
        Alloc->>SF: 初始化 Snowflake(workerId=1)

        loop 独立守护线程每 30s 续期
            Alloc->>Redis: 执行 RENEW_LUA: 若 GET(key)==instanceId 则 PEXPIRE 90000
            alt 续期失败 (极端 FullGC 导致租约过期被他机抢占)
                Alloc->>Redis: 立即重新执行 ALLOCATE_LUA 申请新槽位
                Alloc->>SF: 触发回调动态切换新 workerId，杜绝 ID 碰撞
            end
        end

        App->>Alloc: 优雅停机 @PreDestroy
        Alloc->>Redis: 执行 RELEASE_LUA: 校验归属权后主动 DEL 立即释放槽位
    end

    rect rgb(40, 30, 48)
        Note over TplSvc,MySQL: B. 模板审核与配额变更的 Cache-Aside + L1/L2 一致性
        TplSvc->>MySQL: 1. 先更新 DB (如 approve/reject/offline 模板 或 upsert 配额)
        MySQL-->>TplSvc: 事务提交成功
        TplSvc->>Redis: 2. DEL 删除 L2 Redis 缓存 Key
        TplSvc->>TplSvc: 3. 立即失效本机 L1 LocalConfigCache (其他实例靠 5s 短 TTL 自动刷新)
        Note right of TplSvc: 先更 DB 再删缓存 + 短 TTL 兜底，兼顾高 QPS 读性能与审核下线秒级生效
    end
```

---

## 8. 消息全生命周期状态机流转图 (`t_msg_record.status`)

```mermaid
stateDiagram-v2
    [*] --> PENDING : 定时消息 / MySQL降级入队 (1)
    [*] --> PROCESSING : Kafka消费端首次 INSERT IGNORE 建档 (2)

    PENDING --> PROCESSING : 到期投递消费 CAS 抢占 (1 -> 2)
    PENDING --> CANCELLED : 用户主动撤回 /msg/cancel_timer CAS (1 -> 6)

    PROCESSING --> SUCCEED : 三方网关受理成功 CAS (2 -> 3)
    PROCESSING --> RETRYING : 三方异常或 Sentinel 熔断且 retryCount < 5 (2 -> 5)
    PROCESSING --> FAILED : 不可重试异常或重试耗尽转入 DLQ (2 -> 4)

    RETRYING --> PROCESSING : 阶梯退避到期经 retry-topic 再次消费 CAS (5 -> 2)

    SUCCEED --> DELIVERED : 收到运营商成功回执 DELIVRD (3 -> 7)
    SUCCEED --> UNDELIVERED : 收到运营商退信/空号回执 UNDELIV (3 -> 8)

    FAILED --> PENDING : 运维台 DLQ 一键重放补偿 /msg/dlq/replay (重置重试次数)

    CANCELLED --> [*] : 终态 (归档至冷表)
    DELIVERED --> [*] : 终态 (归档至冷表)
    UNDELIVERED --> [*] : 终态 (归档至冷表)
    FAILED --> [*] : 终态 (未重放则归档)
```
