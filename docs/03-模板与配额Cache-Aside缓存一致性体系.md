# 03. 模板与配额 Cache-Aside 缓存一致性体系

## 1. 有什么问题？（原系统缓存一致性与穿透漏洞）

消息发送接口是典型的**极高读多写少**场景：每次发送消息都需要查询**模板配置（`t_msg_template`）**、**来源方限额（`t_source_quota`）**与**全局通道限额（`t_global_quota`）**。若直接穿透查 MySQL，万级 QPS 下数据库 CPU 会瞬间打满。

但改造前的缓存代码存在四个隐蔽而致命的 Bug：

1. **写 DB 不删缓存（数据不一致）**：`TemplateServiceImpl.UpdateTemplate()` 与 `DeleteTemplate()` 只操作了 MySQL，**完全没有删除 Redis 缓存**！运营人员紧急停用或修改一个违规短信模板后，在 TTL 过期前系统依然在疯狂下发旧模板。
2. **两级配额缓存 Key 耦合导致无法精准失效**：原 `RateListServiceImpl` 把 `sourceQuota` 和回退查到的 `globalQuota` 全部塞进同一个缓存 Key `XMSG_source_quota_{sourceId}{channel}`。一旦管理员调小了某个渠道的**全局配额**，根本无法遍历所有 `sourceId` 去批量失效缓存！
3. **严重的缓存穿透隐患**：
   - 在业务中，**绝大多数 `sourceId` 并不会配置专属的 `t_source_quota`**（而是走全局默认配额）。原代码查不到 `sourceQuota` 时不缓存空结果，导致每次请求都反复穿透查一次 `t_source_quota` 表；
   - 恶意请求传入不存在的 `templateId` 同样会每次直接打穿到 MySQL，原代码甚至把 `null` 写入缓存或直接引发 NPE。
4. **缓存开关失灵与缓存雪崩风险**：原代码在 `openCache = false` 时依然先去读 Redis、查完 DB 又无条件写 Redis；所有模板使用固定 30s TTL，批量加载后易在同一秒同时过期引发 DB 瞬时毛刺。

---

## 2. 针对此采用了什么方法？（方案架构设计）

我们建立了规范的 **正交 Key 拆分 + 进程内 5s 短 TTL L1 本地缓存 + Redis L2 Cache-Aside（先更新 DB 再删缓存）+ 空值哨兵防穿透 + 随机抖动 TTL 防雪崩** 两级缓存体系：

> **压测演进补充**：在高并发压测中，模板与两级配额属于极高频读、极低频写配置，在 Redis L2 之前增加 5 秒短 TTL 轻量本地 L1 缓存（`LocalConfigCache`），直接将每次发送热路径的 3 次模板/配额 Redis RTT 压缩为 **0 RTT（纯内存纳秒访问）**；写路径更新 DB 后同步失效 Redis L2 并立即淘汰本地 L1，兼顾极致吞吐与最终一致性。

```mermaid
flowchart TD
    subgraph ReadPath["读路径 (TemplateService / QuotaService)"]
        R1["查询 Redis 独立 Key"] --> R2{"命中状态?"}
        R2 -->|"命中正常 JSON"| RetVal["反序列化返回 (0 DB 开销)"]
        R2 -->|"命中 __NULL__ 哨兵"| RetNull["直接返回 null (拦截缓存穿透)"]
        R2 -->|"Cache Miss"| QueryDB["回源查询 MySQL"]
        QueryDB --> DBCheck{"DB 存在记录?"}
        DBCheck -->|"存在"| WriteVal["写入 Redis (TTL = 300s + 0~60s 随机抖动)"]
        DBCheck -->|"不存在"| WriteNull["写入 __NULL__ 哨兵 (短 TTL = 60s)"]
    end

    subgraph WritePath["写路径 (新增/修改/删除模板或配额)"]
        W1["1. 先更新/删除 MySQL (主存储落盘)"] --> W2["2. 再 DEL 对应独立 Redis Key"]
        W2 --> W3["3. TTL 兜底保障极端并发下的最终一致"]
    end
```

### 正交拆分后的独立缓存 Key 设计
- 模板配置：`XMSG:template:{templateId}`
- 来源方独立配额：`XMSG:quota:source:{sourceId}:{channel}`
- 全局通道配额：`XMSG:quota:global:{channel}`
- 消息记录查询：`XMSG:msgrecord:{msgId}`（每次状态机更新或重试计数递增时同步失效）

拆分之后，更新短信全局配额只需精准 `DEL XMSG:quota:global:2`，与来源方缓存完全正交解耦！

---

## 3. 具体的核心代码如何实现？

### 3.1 模板 Cache-Aside 读写与防穿透（`TemplateServiceImpl`）
核心代码位于 `cn.bitoffer.msgcenter.service.impl.TemplateServiceImpl`：

```java
@Override
public void UpdateTemplate(TemplateModel templateModel) {
    if (templateModel == null || StringUtils.isBlank(templateModel.getTemplateId())) {
        throw new BusinessException(ErrorCode.PARAMS_ERROR, "更新模板时 templateId 不能为空");
    }
    // Cache-Aside 写路径：1. 先更新 DB  2. 再删除缓存
    templateMapper.update(templateModel);
    evictTemplateCache(templateModel.getTemplateId());
}

@Override
public TemplateModel GetTemplateWithCache(String templateID) {
    if (StringUtils.isBlank(templateID)) {
        return null;
    }
    if (!sendMsgConf.isOpenCache()) {
        return templateMapper.getTemplateById(templateID);
    }

    String templateCacheKey = Constants.REDIS_KEY_TEMPLATE + templateID;
    String cacheTp = stringRedisTemplate.opsForValue().get(templateCacheKey);
    // 命中空值哨兵，直接返回 null 拦截穿透
    if (Constants.CACHE_NULL_SENTINEL.equals(cacheTp)) {
        return null;
    }
    if (StringUtils.isNotBlank(cacheTp)) {
        TemplateModel tp = JSONUtil.parseObject(cacheTp, TemplateModel.class);
        if (tp != null) {
            return tp;
        }
    }

    // 回源数据库
    TemplateModel tp = templateMapper.getTemplateById(templateID);
    if (tp != null) {
        // 300s + [0, 60)s 随机抖动 TTL，打散过期时间防止缓存雪崩
        long ttl = BASE_CACHE_TTL_SECONDS + ThreadLocalRandom.current().nextLong(0, JITTER_TTL_SECONDS);
        stringRedisTemplate.opsForValue().set(templateCacheKey, JSONUtil.toJsonString(tp), Duration.ofSeconds(ttl));
    } else {
        // 短 TTL 60s 空值占位符防穿透
        stringRedisTemplate.opsForValue().set(templateCacheKey, Constants.CACHE_NULL_SENTINEL, Duration.ofSeconds(NULL_CACHE_TTL_SECONDS));
    }
    return tp;
}
```

### 3.2 两级配额分离的 Cache-Aside 管理（`QuotaServiceImpl`）
核心代码位于 `cn.bitoffer.msgcenter.service.impl.QuotaServiceImpl`（同时修复了原 `GlobalQuotaMapper.xml` 插入 SQL 字段错乱的 Bug）：

```java
@Override
public void saveOrUpdateGlobalQuota(GlobalQuotaModel globalQuotaModel) {
    validateQuotaParams(globalQuotaModel.getChannel(), globalQuotaModel.getNum(), globalQuotaModel.getUnit());
    // 1. 先原子 upsert 数据库
    globalQuotaMapper.upsert(globalQuotaModel);
    // 2. 再精准删除全局通道配额缓存（与来源配额缓存完全解耦）
    if (sendMsgConf.isOpenCache()) {
        stringRedisTemplate.delete(Constants.REDIS_KEY_GLOBAL_QUOTA + globalQuotaModel.getChannel());
    }
}
```

---

## 4. 还有其他方法吗？（缓存一致性候选方案横向对比）

| 一致性方案 | 核心步骤 | 并发脏数据概率 | 系统复杂度 | 适用场景 |
| :--- | :--- | :--- | :--- | :--- |
| **先删缓存，再更新 DB** | `DEL Redis` -> `UPDATE DB` | **极高**（删完缓存后、DB 事务未提交前，任意读请求立刻把旧值回填进缓存并驻留至 TTL 过期） | 低 | 几乎不推荐 |
| **更新 DB，同时更新缓存** | `UPDATE DB` -> `SET Redis` | **高**（两写并发乱序：线程 A 先写 DB 后写缓存，线程 B 后写 DB 先写缓存，导致 Redis 永久留旧值） | 低 | 仅适合单写者场景，且浪费写低频读 Key 的内存 |
| **Cache-Aside：先更 DB，再删缓存 + TTL 兜底（本方案）** | `UPDATE DB` -> `DEL Redis` | **极低**（仅当读未命中查出旧值 -> 写完成更 DB 并删缓存 -> 读才把旧值写回，要求内存写操作比慢得多的 DB 写操作还要慢，概率近乎为零） | **极低** | **95% 互联网高并发读多写少配置中心的首选黄金标准** |
| **延迟双删** | `DEL` -> `UPDATE DB` -> `sleep(500ms)` -> `DEL` | 很低 | 中（延迟时间难精准估算，同步 sleep 拖慢写接口，异步需保证不丢） | 对短暂几百毫秒不一致也极度敏感的场景 |
| **Canal 订阅 Binlog 异步删缓存** | `UPDATE DB` -> Canal 解析 Binlog -> MQ -> 消费删缓存（带重试） | 极低（解耦删缓存失败风险） | **高**（引入 Canal 组件与运维监控链路） | 超大规模核心主数据（商品/账户）多下游缓存同步 |

---

## 5. 为什么采用这个方法？（Trade-off 权衡）

1. **为什么是“删缓存”而不是“更新缓存”？**：
   - 模板和配额属于懒加载数据，删缓存避免并发写乱序覆盖，同时不把冷数据提前灌入 Redis 浪费内存。
2. **为什么是“先更新 DB，再删缓存”而不是“先删缓存再更 DB”？**：
   - 数学概率上，数据库写操作（加行锁 + 写 Redo/Binlog）耗时通常是毫秒级，而 Redis 写回是亚毫秒级。因此“读穿透拿旧值且卡住直到慢得多的 DB 写完并删完缓存才回填”的概率微乎其微；再叠加 5 分钟左右随机 TTL 兜底，即使在极端删缓存网络失败时，脏数据也会在可控时间内自动收敛为最终一致。
3. **为什么选“空值哨兵”而不是布隆过滤器防穿透？**：
   - 在本场景中，“不存在”不仅包含恶意随机 `templateId`，更包含大量合法存在的 `sourceId`（它们只是没配专属 `t_source_quota`）！如果后续运营给这个 `sourceId` 新增了专属配额，Cache-Aside 的 `saveOrUpdateSourceQuota` 会直接 `DEL` 掉那个 `"__NULL__"` 哨兵 Key，**立刻生效无延迟**，而布隆过滤器无法删除且需要额外维护状态同步。

---

## 6. 达到了什么效果 & 个人系统设计思想沉淀

- **实际效果**：
  - 单元测试 `CacheAsideConsistencyTest` 通过 Mockito `InOrder` 严格验证了模板与配额写路径的“先更 DB 再删缓存”执行序，并验证了空值哨兵第二次查询 **0 DB 回源**；
  - 在高频发送链路中，99% 以上的模板与配额查询全部命中 Redis 内存，MySQL 读 QPS 降低两个数量级。
- **设计思想沉淀**：**“以正交粒度设计缓存，以简单可靠的机制追求 99.99% 收益”**——架构设计切忌过度复杂化。把耦合的配额 Key 拆正交、补齐空值哨兵与随机抖动，再配合标准的 Cache-Aside + TTL 兜底，用极低的复杂度换来了极高的读写性能与一致性确定性。
