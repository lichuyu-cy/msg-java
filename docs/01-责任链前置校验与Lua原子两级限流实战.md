# 01. 责任链前置校验与 Lua 原子两级限流实战

## 1. 有什么问题？（原系统痛点与高并发隐患）

在改造前的消息发送入口 `SendMsgServiceImpl.SendMsg()` 与限流服务 `RateListServiceImpl` 中，存在四类典型工程问题：

1. **前置校验残缺且强耦合**：
   - 原代码直接标注 `// 1.校验发送参数（略)`，未校验 `to`、`templateId`、优先级与渠道格式；查询模板后未判空直接 `tp.getStatus()`，传入非法 `templateId` 瞬间抛出 `NullPointerException`。
   - 缺少黑名单拦截能力，恶意手机号、投诉退订邮箱或被封禁业务方 `sourceId` 无法在入口拦截，白白消耗短信通道费用甚至导致签名被运营商封禁。
   - 所有校验堆砌在一个 Service 方法中，未来新增敏感词、内容签名或频控校验时必须侵入修改核心发送方法，严重违反开闭原则（OCP）。
2. **伪两级限额（单级降级漏洞）**：
   - 原 `RateListServiceImpl.getQuotaConfWithCache()` 的逻辑是：如果查到了 `sourceQuota` 就**只校验 `sourceQuota`**，完全跳过 `globalQuota`！
   - **生产隐患**：假设短信运营商总容量（全局配额）为 `1000 QPS`，业务方 A/B/C 各自配置了 `500 QPS` 的来源配额。当三方同时发力时，各自都通过了来源限额，合计 `1500 QPS` 直接击穿下游短信网关！
3. **非原子 `INCR` + `EXPIRE` 导致 Key 永不过期**：
   - 原代码先调用 `redisTemplate.opsForValue().increment(key, 1)`，判断 `count == 1` 后再发起第二次网络请求调用 `redisTemplate.expire(key, div / 1000, TimeUnit.SECONDS)`。
   - **极端并发/崩溃边界**：① 若在 `INCR` 成功后、执行 `EXPIRE` 前应用进程被 `kill -9` 或网络抖动超时，该时间窗口 Key 将**永远没有 TTL**，导致 Redis 内存持续泄漏；② 当配额窗口 `unit < 1000ms`（如 500ms 窗口）时，`div / 1000` 整除为 `0`，过期设置直接失灵。
4. **两级分开扣减的配额误耗问题**：
   - 如果把“来源限流”和“全局限流”拆成两次独立的 Redis 调用，当来源方通过（计数器已 +1）但全局通道超限被拒绝时，来源方的配额已经被白白扣掉了一次！

---

## 2. 针对此采用了什么方法？（方案架构设计）

### 2.1 责任链模式（Chain of Responsibility）编排前置校验
将发送前置校验拆分为独立、无状态、可插拔的处理器链，借助共享上下文 `SendMsgCheckContext` 在链内复用已查询的 `TemplateModel`，避免重复查缓存/DB：

```mermaid
flowchart LR
    Req["SendMsgReq"] --> H1["@Order(10) ParamCheckHandler<br/>必填参数/优先级/时间戳归一化"]
    H1 --> H2["@Order(20) TemplateCheckHandler<br/>模板缓存查询/状态/渠道地址格式"]
    H2 --> H3["@Order(30) BlacklistCheckHandler<br/>Redis Set 来源方+接收方黑名单"]
    H3 --> H4["@Order(40) QuotaRateLimitCheckHandler<br/>来源方+全局两级 Lua 原子限流"]
    H4 --> Pass["通过校验 -> 生成雪花ID并写前落库"]
```

### 2.2 单次 Lua 脚本原子完成“两级联合判定 + 计数 + 毫秒级过期自愈”
- 校验来源方（`sourceId + channel`）与全局通道（`channel`）两级配额配置（通过 Cache-Aside 获取）。
- 将两级计数 Key 与阈值一并传入**同一条 Redis Lua 脚本**：
  1. 先读取两级当前计数，**任一级超限立即返回特定错误码（`-1` 来源超限 / `-2` 全局超限），另一级计数纹丝不动**；
  2. 两级均未超限时，同时对两级 Key 执行 `INCR`，并在 `newVal == 1 or PTTL < 0` 时原子执行毫秒级 `PEXPIRE`（即使历史上存在无 TTL 脏 Key 也能自动自愈！）。

---

## 3. 具体的核心代码如何实现？

### 3.1 责任链接口与 Spring `@Order` 自动装配编排器
核心代码位于 `cn.bitoffer.msgcenter.check.SendMsgCheckChain` 与 `SendMsgCheckContext`：

```java
@Component
public class SendMsgCheckChain {
    // Spring 自动按 @Order(10, 20, 30, 40) 排序注入全部 SendMsgCheckHandler 实现
    private final List<SendMsgCheckHandler> handlers;

    public SendMsgCheckChain(List<SendMsgCheckHandler> handlers) {
        this.handlers = handlers;
    }

    public void execute(SendMsgCheckContext context) {
        for (SendMsgCheckHandler handler : handlers) {
            handler.check(context); // 任一节点校验不通过直接抛出 BusinessException 短路
        }
    }
}
```

### 3.2 Redis Set 单次合并 Lua 黑名单校验节点
核心代码位于 `cn.bitoffer.msgcenter.check.handler.BlacklistCheckHandler` 与 `BlacklistServiceImpl`（通过单条 Lua 脚本一次网络往返同时完成来源方与渠道接收方两重黑名单检查，将 2 次 Redis RTT 压缩为 1 次）：

```lua
-- KEYS[1]: XMSG:blacklist:source, KEYS[2]: XMSG:blacklist:to:{channel}
-- ARGV[1]: sourceId, ARGV[2]: recipient; 返回: 0=放行, 1=来源黑名单, 2=接收方黑名单
if ARGV[1] ~= '' and redis.call('SISMEMBER', KEYS[1], ARGV[1]) == 1 then return 1 end
if ARGV[2] ~= '' and redis.call('SISMEMBER', KEYS[2], ARGV[2]) == 1 then return 2 end
return 0
```

```java
@Component
@Order(30)
public class BlacklistCheckHandler implements SendMsgCheckHandler {
    @Autowired
    private BlacklistService blacklistService;

    @Override
    public void check(SendMsgCheckContext context) {
        TemplateModel tp = context.getTemplate();
        String to = context.getReq().getTo();

        int code = blacklistService.checkBlacklistCombined(tp.getSourceId(), tp.getChannel(), to);
        if (code == 1) {
            throw new BusinessException(ErrorCode.BLACKLIST_ERROR, "来源方已被加入黑名单，禁止发送消息");
        }
        if (code == 2) {
            throw new BusinessException(ErrorCode.BLACKLIST_ERROR, "接收方处于渠道黑名单中，已拦截下发");
        }
    }
}
```

### 3.3 两级联合原子限流 Lua 脚本与 Java 调用实现
核心代码位于 `cn.bitoffer.msgcenter.tools.RateListServiceImpl`：

```lua
-- KEYS[1]: 来源方窗口计数 Key, KEYS[2]: 全局通道窗口计数 Key
-- ARGV[1]: 来源限额, ARGV[2]: 来源 TTL(ms), ARGV[3]: 全局限额, ARGV[4]: 全局 TTL(ms)
-- 返回值: 1=放行, -1=来源方超限, -2=全局通道超限
local sLimit = tonumber(ARGV[1])
local sTtl   = tonumber(ARGV[2])
local gLimit = tonumber(ARGV[3])
local gTtl   = tonumber(ARGV[4])

local sCur = tonumber(redis.call('GET', KEYS[1]) or '0')
if sCur >= sLimit then return -1 end

local gCur = tonumber(redis.call('GET', KEYS[2]) or '0')
if gCur >= gLimit then return -2 end

local sNew = redis.call('INCR', KEYS[1])
if sNew == 1 or redis.call('PTTL', KEYS[1]) < 0 then
    redis.call('PEXPIRE', KEYS[1], sTtl)
end

local gNew = redis.call('INCR', KEYS[2])
if gNew == 1 or redis.call('PTTL', KEYS[2]) < 0 then
    redis.call('PEXPIRE', KEYS[2], gTtl)
end
return 1
```

Java 侧通过 `StringRedisTemplate` 执行（区分即时与定时消息独立命名空间，避免定时预约流量挤占实时验证码配额）：

```java
String prefix = isTimerMsg ? REDIS_KEY_RATE_LIMIT_COUNT_TIMER : REDIS_KEY_RATE_LIMIT_COUNT;
long nowMs = System.currentTimeMillis();
long sourceWindow = nowMs / sourceQuota.getUnit();
long globalWindow = nowMs / globalQuota.getUnit();

String sourceKey = String.format("%s:source:%s:%d:%d", prefix, sourceId, channel, sourceWindow);
String globalKey = String.format("%s:global:%d:%d", prefix, channel, globalWindow);

Long res = stringRedisTemplate.execute(
        TWO_LEVEL_SCRIPT,
        Arrays.asList(sourceKey, globalKey),
        String.valueOf(sourceQuota.getNum()),
        String.valueOf(Math.max(1000L, sourceQuota.getUnit() + 1000L)),
        String.valueOf(globalQuota.getNum()),
        String.valueOf(Math.max(1000L, globalQuota.getUnit() + 1000L))
);
```

---

## 4. 还有其他方法吗？（候选方案横向对比）

### 4.1 校验编排方案对比

| 候选方案 | 核心原理 | 优点 | 缺点 |
| :--- | :--- | :--- | :--- |
| **硬编码 `if-else` 平铺** | 全部写在 `SendMsgServiceImpl` | 代码直观、零抽象 | 随业务膨胀迅速退化为“面条代码”，单测困难，违背开闭原则 |
| **Spring AOP / Filter 拦截** | 切面拦截 Controller 入参 | 与业务解耦 | 难以在校验间共享上下文（如模板查询结果），且偏重静态参数校验 |
| **责任链模式 + 上下文对象（本方案）** | `@Order` 自动装配 Handler 链 + `Context` 透传 | 节点职责单一、易扩展易单测、共享缓存结果无重复 IO | 需维护节点执行顺序（通过 `@Order` 显式约定解决） |

### 4.2 分布式限流算法对比

| 限流方案 | 内存复杂度 | 边界突发处理 | Redis 性能与实现复杂度 |
| :--- | :--- | :--- | :--- |
| **Guava RateLimiter 单机限流** | $O(1)$ | 平滑 | 仅单机有效，多实例扩缩容时无法精确约束全局/来源总配额 |
| **Redis ZSet 滑动窗口** | $O(N)$（$N$ 为窗口请求数） | 无临界突发 | 万级 QPS 下单个 ZSet 存储上万条时间戳成员，内存膨胀严重且 `ZREMRANGEBYSCORE` 开销大 |
| **Redis Lua 令牌桶** | $O(1)$ | 允许可控突发、速率平滑 | 需持久化上次补充时间戳与剩余令牌，适合流量整形；与现有配额表 `num / unit(ms)` 语义略有偏差 |
| **Redis Lua 原子时间片两级计数（本方案）** | **$O(1)$** | 存在极小窗口临界效应（可通过较短 `unit` 弱化） | **单次 RTT 原子校验两级配额、极低内存与 CPU 占用、天然支持毫秒级 `PEXPIRE` 防泄漏** |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **契合业务数据模型与极致性能**：本系统数据库已定义清晰的 `num / unit(ms)` 配额模型，采用 Lua 时间片计数器每个窗口仅占一个 8 字节整型 Value，内存复杂度恒定 $O(1)$，单次 Lua RTT 即可同时完成来源与全局两级裁决，在高并发消息入口的 RT 损耗低于 1ms。
2. **原子性消除两类隐蔽故障**：相比分步 Redis 命令，单条 Lua 脚本利用 Redis 单线程执行模型，既彻底根治了高并发崩溃导致 Key 永不过期（内存泄漏），又解决了“来源扣了配额但全局拒了请求”的配额不公平损耗问题。
3. **黑名单选用 Redis Set 而非布隆过滤器**：黑名单存在**动态移出（解封）**需求，标准布隆过滤器不支持删除且存在误判（把正常 VIP 用户误判为黑名单属于严重业务故障）；Redis Set 的 `SISMEMBER` 同样是 $O(1)$ 精确判定且支持实时增删。

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 前置校验彻底解耦，新加“敏感词过滤”或“夜间免打扰校验”只需新增一个 `@Component @Order(35)` 类，零修改主流程；
  - 黑名单与非法参数在毫秒级拦截于接入层，不产生任何 MySQL 写盘或 Kafka 投递开销；
  - 经过单测验证，来源方与全局通道两级联防精确生效，彻底消除 Key 永不过期隐患。
- **设计思想沉淀**：**“尽早失败（Fail-Fast）与计算下推”**——廉价的校验（内存参数）排在最前，昂贵的外部 IO 排在后面，把所有跨步状态判定下推到 Redis Lua 原子原语，用最小代价守住系统入口的第一道防线。
