# 02. 基于 Redis 租约续期的分布式雪花算法改造

## 1. 有什么问题？（原系统痛点与多实例部署瓶颈）

原工程在 `TemplateServiceImpl` 与 `SendMsgManagerImpl` 中全部采用 `UUID.randomUUID().toString()` 生成 `msg_id` 与 `template_id`，在数据量增长与多实例集群部署下暴露出三大隐患：

1. **MySQL InnoDB 索引写入性能严重劣化**：
   - `t_msg_record`、`t_msg_tmp_queue_timer` 等核心表都在 `msg_id` 上建立了 `UNIQUE KEY idx_msgid`。
   - UUID v4 是完全无序的 36 字节随机字符串。在高并发写入时，每次插入都要随机定位到 B+ 树的任意叶子节点，导致**频繁磁盘随机 IO、Buffer Pool 缓冲池命中率骤降、以及密集的 B+ 树页分裂（Page Split）和页碎片**。
2. **存储与索引空间膨胀**：
   - `varchar(256)` 存储 36 字节 UUID 加上字符集开销远大于 64-bit 整型/紧凑数字串，导致单页（16KB）能容纳的索引项大幅减少，B+ 树层级增高，查询链路变慢。
3. **传统雪花算法在容器化多实例下的落地痛点**：
   - 直接引入标准 Snowflake 会立刻遇到三个经典难题：
     - **WorkerId 分配冲突**：Kubernetes / 多实例弹性扩缩容场景下，不可能靠人工修改配置文件给每台机器写死 `workerId=1, 2, 3...`；
     - **节点宕机槽位泄漏**：若只在 Redis 用 `INCR` 递增分配而不回收，频繁发版重启很快耗尽 1024 个槽位；
     - **时钟回拨（Clock Backwards）**：服务器 NTP 同步导致系统时间倒退几毫秒，直接生成重复 `msg_id` 触发主键冲突或幂等错乱！

---

## 2. 针对此采用了什么方法？（方案架构设计）

我们改造实现了 **64-bit 分布式雪花算法 + Redis Lua 租约分配与守护续期 + 时钟回拨防护** 体系：

### 2.1 64-bit 位段划分
```text
0 | 00000000000000000000000000000000000000000 | 0000000000 | 000000000000
^ | <------------ 41 bits 时间戳差值 ------------> | <-10 bits-> | <-12 bits->
符号   基准纪元 2024-01-01，可用约 69.7 年          WorkerId     毫秒内序列号
(0)                                               (0~1023)     (0~4095/ms)
```
单实例每毫秒可生成 $4096$ 个 ID（理论单机 409.6 万/秒），集群最多支持 **1024 个并发实例**，生成的 ID 全局唯一且**严格按时间趋势递增**。

### 2.2 WorkerId 生命周期状态流转（Redis Lua 租约机制）

```mermaid
sequenceDiagram
    participant App as 应用实例 (instanceId)
    participant Redis as Redis (Lua 原子脚本)
    participant Gen as SnowflakeIdGenerator

    App->>Redis: 启动时执行 ALLOCATE_LUA (游标环形探测 0..1023 + SET NX PX 90s)
    Redis-->>App: 返回独占槽位 workerId (如 12)
    App->>Gen: 注入 workerId=12 开始本地内存极速发号
    loop 独立守护线程每 30s 定时续期
        App->>Redis: 执行 RENEW_LUA (校验 GET == instanceId 后 PEXPIRE 90s)
        alt 续期成功 (返回 1)
            Redis-->>App: 租约延长 90s
        else 租约丢失 (极端长 GC / Redis 重启返回 0)
            App->>Redis: 立即重新执行 ALLOCATE_LUA 抢占新槽位 (如 13)
            App->>Gen: 热更新 workerId=13 防止与其它实例撞号
        end
    end
    Note over App,Redis: 优雅停机 (@PreDestroy) 执行 RELEASE_LUA 校验归属权后立即 DEL 归还槽位；<br/>若机器断电崩溃，90s 后租约自动过期释放，绝不永久泄漏！
```

---

## 3. 具体的核心代码如何实现？

### 3.1 Redis Lua 原子抢占、续期与释放（`RedisWorkerIdAllocator`）
核心代码位于 `cn.bitoffer.msgcenter.id.RedisWorkerIdAllocator`：

```lua
-- 1) 游标环形探测空闲槽位并原子加锁（减少多实例同时启动时从 0 开始扎堆冲突）
local maxSlots = tonumber(ARGV[4])
local startIdx = tonumber(redis.call('INCR', KEYS[1])) % maxSlots
for i = 0, maxSlots - 1 do
    local candidate = (startIdx + i) % maxSlots
    local key = ARGV[1] .. candidate
    if redis.call('SET', key, ARGV[2], 'NX', 'PX', tonumber(ARGV[3])) then
        return candidate
    end
end
return -1
```

```lua
-- 2) 续期 Lua（严格校验实例指纹 instanceId，绝不误续期已被别人抢走的槽位）
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
else
    return 0
end
```

```java
// 租约丢失自动容错重抢（关键高可用细节）
Long ok = stringRedisTemplate.execute(
        RENEW_SCRIPT,
        Collections.singletonList(Constants.REDIS_KEY_SNOWFLAKE_WORKER_PREFIX + wid),
        instanceId,
        String.valueOf(leaseMs)
);
if (ok == null || ok != 1L) {
    log.warn("[Snowflake] WorkerId={} 租约已失效，立即重新抢占新槽位", wid);
    long newWorkerId = allocateOnce();
    this.currentWorkerId = newWorkerId;
    if (onReallocatedCallback != null) {
        onReallocatedCallback.accept(newWorkerId);
    }
}
```

### 3.2 线程安全发号与时钟回拨防护（`SnowflakeIdGenerator`）
核心代码位于 `cn.bitoffer.msgcenter.id.SnowflakeIdGenerator`：

```java
public synchronized long nextId() {
    long currentTimestamp = currentTimeMillis();

    // 时钟回拨防护：小幅回拨(<=5ms)短暂等待追平；大幅回拨直接拒绝防止产出重复 ID
    if (currentTimestamp < lastTimestamp) {
        long offset = lastTimestamp - currentTimestamp;
        if (offset <= MAX_TOLERABLE_BACKWARD_MS) {
            try {
                wait(offset << 1);
                currentTimestamp = currentTimeMillis();
                if (currentTimestamp < lastTimestamp) {
                    throw new IllegalStateException("时钟持续回拨，拒绝生成重复 ID");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("等待时钟追平被中断", e);
            }
        } else {
            throw new IllegalStateException("检测到大幅时钟回拨 " + offset + "ms，拒绝生成 ID");
        }
    }

    if (currentTimestamp == lastTimestamp) {
        sequence = (sequence + 1) & SEQUENCE_MASK;
        if (sequence == 0L) {
            currentTimestamp = waitNextMillis(lastTimestamp);
        }
    } else {
        sequence = 0L;
    }

    lastTimestamp = currentTimestamp;
    return ((currentTimestamp - EPOCH) << TIMESTAMP_LEFT_SHIFT)
            | (workerId << WORKER_ID_SHIFT)
            | sequence;
}
```

---

## 4. 还有其他方法吗？（候选方案横向对比）

| 分布式 ID 方案 | 趋势递增 | 吞吐性能 | 基础设施依赖 | 典型优缺点 |
| :--- | :--- | :--- | :--- | :--- |
| **UUID v4** | 否（完全随机） | 极高（纯本地） | 无 | 严重破坏 InnoDB 索引写入性能，无时间语义 |
| **UUID v7** | 是（48位时间戳+随机） | 极高（纯本地） | 无 | 依然占用 36 字节（或 16 字节二进制），字符串索引体积仍大于 64-bit Long |
| **数据库号段模式（如美团 Leaf-Segment）** | 严格单调递增 | 高（本地双 Buffer 预加载） | 强依赖 MySQL | 号段步长清晰易被外部猜测业务量，需额外维护号段表与双缓冲预热 |
| **ZK 持久顺序节点 Snowflake（如 Leaf-Snowflake）** | 趋势递增 | 极高（纯本地） | **需额外维护 ZooKeeper 集群** | 可靠性极高且可校验节点时钟，但为 ID 生成单独引入 ZK 运维成本过重 |
| **Redis 租约续期 Snowflake（本方案）** | **趋势递增** | **极高（纯本地发号，单机 400w/s）** | **复用现有 Redis，零新增组件** | 启动与续期轻量、宕机租约自动回收、无人工配置冲突、兼顾性能与运维简洁性 |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **零新增中间件成本**：系统已经深度使用 Redis，用不到 150 行 Lua + 独立守护线程即可复刻 ZooKeeper 临时节点（Ephemeral Node）的租约保活与自动回收语义，避免了为单一 ID 功能引入 ZK 集群的架构熵增。
2. **极速本地发号不依赖外部 RTT**：发号过程完全在 JVM 内存位运算完成，即使 Redis 瞬时抖动数十秒，只要实例仍在租约期内，消息发送发号完全不受任何影响（可用性极高）。
3. **兼顾数据库友好与兼容现有 Schema**：生成的 `Long` 转为字符串写入现有 `varchar(256)` 字段，既无需停机改造线上表结构，又能凭借时间戳高位保证 InnoDB `idx_msgid` 几乎纯顺序追加写入。

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 单元测试 `SnowflakeIdGeneratorTest` 验证：8 线程并发生成 40,000 个 ID **0 重复且单调递增**；时钟回拨精确拦截；模拟长 GC 租约丢失后自动重抢并热切换新 `workerId`。
  - 彻底消除了多实例部署下的手工配置冲突和重启槽位泄漏，同时显著改善了 `t_msg_record` 与 `t_msg_tmp_queue_timer` 高频写入时的索引页分裂问题。
- **设计思想沉淀**：**“控制面与数据面分离”**——将低频的集群协调（WorkerId 分配与续期，每 30 秒 1 次 Redis 通信）放在控制面，将高频的核心计算（每秒数万次 ID 生成）彻底留在无外部 IO 的数据面本地内存中，这是高并发分布式系统兼顾高可用与高性能的黄金法则。
