# msg-java 智能告警运维改造交付与过程报告

> **仓库地址**：`https://github.com/lichuyu-cy/msg-java.git`（分支：`main`）  
> **配套仓库**：`https://github.com/lichuyu-cy/agent-mag.git`（告警运维 Agent `agent-msg`）  
> **改造顺序**：`T0 → T4 → T5 → T6 → T9 → T11 → T10`（全链路按《智能告警运维 Agent 执行文档》连续完成并通过第 6.4 节 10 项总验收）

---

## 一、项目定位与总体改造目标

`msg-java` 是通用消息推送中台（Spring Boot 2.7.7 + JDK 11 + MySQL + Redis + Kafka + Sentinel），在本次智能告警运维改造中承担以下职责：
1. **可观测性数据源**：采集 60s 滑动窗口指标与 30 分钟趋势采样（`MsgMetricsCollector`）、多维实时聚合与 Top 错误码（`DimensionMetricsTracker`）、单条消息全生命周期时间线（`MsgLifecycleRecorder`）、定时消息延迟与 Leader 状态（`TimerMsgConsumer`）、标准化错误码目录与部署版本信息（`ErrorCodeCatalog`）。
2. **事件驱动告警源**：`AlertWatchdogTask` 每 15s 巡检异常指标（回执骤降 `RECEIPT_RATE_DROP`、熔断 `SENTINEL_CIRCUIT_BREAK`、死信激增 `DLQ_SURGE`、高优积压 `HIGH_TOPIC_DELAY_OR_LAG`、线程池背压 `THREAD_POOL_CALLER_RUNS`、责任链拦截突增 `CHECK_CHAIN_REJECT_SPIKE`、定时延迟 `TIMER_DELAY_SURGE`、Redis 异常 `REDIS_UNAVAILABLE`），带 `alertId` / `suspectDimensions` / `deployVersion` 推送至 `agent-msg` Webhook。
3. **受控运维执行与安全底座**：`OpsTokenInterceptor` 对全部运维/配置写操作执行 `X-Ops-Token` 常量时间鉴权（`MessageDigest.isEqual`）及生产环境故障注入 403 隔离；`OpsAuditService` 将写操作写入 MySQL `t_ops_audit_log` 并支持按审计 ID 一键回滚。
4. **死信受控重放与飞书主备容灾**：`DeadLetterServiceImpl` 实现 `dryRunDlqReplay` 只读预检（`dr_` 令牌）+ CAS 幂等防重复批量重放；`LarkServiceImpl` 支持 `real` / `mock` 双模式、主备路由切换与模拟回执回调。
5. **内置可视化运维控制台**：原生托管于 `http://127.0.0.1:8082/`（零外部 CDN），覆盖实时监控与 30 分钟趋势、维度下钻与消息轨迹、受控参数调节与审计一键回滚、Agent 工单/报告/Trace 只读联动、开发环境专属故障演练面板。

---

## 二、全过程任务记录与提交历史

| 任务 | 本地 Commit | 核心改动与过程说明 | 验证结果 |
| :--- | :--- | :--- | :--- |
| **T0** | `9ced60f` | 基线盘点与 `PROGRESS.md` 初始化；完整保留原有未提交文档（`README.md`、`docs/*`、`docs.zip`、`docker-compose.yml`）不覆盖不误提交。 | `mvn test` 20/20 通过 |
| **T4** | `c47152f` | 新增 `DimensionMetricsTracker`、`MsgLifecycleRecorder`、`ErrorCodeCatalog`、`sql/migration_t4_lifecycle_audit.sql`；改造 `LarkServiceImpl`（`FEISHU_BOT_WEBHOOK` / `FEISHU_BOT_BACKUP` 主备容灾与 `mock` 模式）、`TimerMsgConsumer`（延迟统计与故障暂停开关）、`AlertWatchdogTask`（补充 `TIMER_DELAY_SURGE` 与上下文丰富字段）及 `OpsConsoleController` 观测端点。 | `mvn test` 24/24 通过 |
| **T5** | `a6c4c49` | 新增 `OpsTokenInterceptor`、`OpsWebMvcConfig`（`/msg/**` 写接口 `X-Ops-Token` 常量时间鉴权、`faultInjectionEnabled=false` 时 403 禁用 `/msg/ops/fault*` 与 `/msg/ops/eval/*`）、`OpsAuditService`；移除 `application.yml:115` 与 `SendMsgConf.java:106` 的历史默认 `CALLBACK_SIGN_SECRET`。 | `mvn test` 27/27 通过 |
| **T6** | `40990c8` | `DeadLetterService`/`Impl` 新增 `dryRunReplay`（返回 `dr_` 令牌与跳过统计）及 `batchReplayWithDryRun`（强制核验预检令牌 + 幂等 CAS 防重放）；`OpsConsoleController` 暴露 `/msg/ops/dlq/replay/{dry-run,batch}`。 | `mvn test` 28/28 通过 |
| **T9** | `e89772d` | 增强 `POST /msg/ops/eval/reset`（清理死信表、定时表、Redis `XMSG:timer:buckets`、黑名单并恢复种子模板/配额与 L1/L2 缓存）；修复 `AlertWatchdogTask` 中 `HIGH_TOPIC_DELAY_OR_LAG` 归因至 `mostActiveChannel`（避免拆出冗余 `CHANNEL:ALL:HIGH` 工单）以及 `TIMER_DELAY_SURGE` 规避 5s 重试瞬时行误报。 | `mvn test` 28/28 通过；支撑 `agent-msg` 20 条 LARK 实测评测检出率 100% |
| **T11** | `ac3024c` | 扩展 `SendMsgConf`（运行期可调看门狗阈值与 `agentApiBaseUrl`）、`MsgMetricsCollector`（30 分钟 10s 采样趋势环形缓冲）、`OpsConsoleController`（3s SSE `/msg/ops/metrics/stream`、趋势、阈值调节、`/msg/ops/audit/{auditId}/rollback`、只读 Agent 代理且不透传 `X-Ops-Token`）及 `MsgCenterController`（配额防 0 越界校验与模板上下线审计）；重构 `static/index.html`、`css/console.css`、`js/console-app.js` 为 5-Tab 运维控制台；新增 `OpsConsoleRollbackAndThresholdTest`。 | `mvn test` 31/31 通过；HTTP 联调 + 浏览器 Tab 1/3/4/5 实测 0 JS 报错 |
| **T10** | `d340bbf` | 复核全部新增核心类三问 Javadoc（解决什么问题 / 为什么这样设计 / 代价是什么），联调端到端演示脚本 `agent-msg/scripts/demo_e2e.ps1` 并收尾 `PROGRESS.md`。 | `mvn test` 31/31 通过 |

---

## 三、核心测试与联调验证结果

### 1. 单元测试（JDK 11）
- 命令：`mvn test`
- 结果：**31/31 全部通过**（`Failures: 0, Errors: 0, Skipped: 0`）。
- 覆盖范围：`CacheAsideConsistencyTest`、`ChannelFailoverAndReceiptTest`、`DlqDryRunAndBatchReplayTest`、`MetricsAndAlertWatchdogTest`、`ObservabilityDimensionAndTimelineTest`、`OpsConsoleRollbackAndThresholdTest`、`OpsSecurityAndAuditTest`、`SendMsgCheckChainAndRateLimitTest`、`SnowflakeIdGeneratorTest`、`TimerEngineAndRedissonLeaderTest` 等。

### 2. 控制台与安全联调实测
- **静态资源**：`GET /`、`/css/console.css`、`/js/console-app.js` 均返回 `200`。
- **鉴权防越权**：未携带 `X-Ops-Token` 调用 `POST /msg/ops/route/switch` 返回 `401`。
- **审计与一键回滚**：携带 `X-Ops-Token` 切换 `LARK -> BACKUP` 后写入 `t_ops_audit_log`，调用 `POST /msg/ops/audit/{id}/rollback` 后 `rolledBack=true` 且路由恢复 `PRIMARY`。
- **只读 Agent 联动**：`/msg/ops/agent/incidents` 与 `/msg/ops/agent/approvals` 返回真实工单/审批状态，且 `approveUrl` 泄漏检测为 `False`（绝不绕过飞书 HITL 审批）。
- **浏览器实测**：Tab 1（实时指标与 30 分钟 SVG 趋势图）、Tab 3（5 组参数调节、二次确认与影响面弹窗、39 条审计回滚表）、Tab 4（25 条工单、结构化报告、6 步 Trace、只读 HITL 看板）、Tab 5（DEV 演练面板）均渲染正常，控制台 JS 错误数为 0。

---

## 四、安全配置与历史密钥轮换说明

- 本次改造已清理所有默认硬编码密钥并改为环境变量注入：
  - 原 `src/main/resources/application.yml` 第 115 行及 `SendMsgConf.java` 第 106 行关联的 `CALLBACK_SIGN_SECRET` 默认值已移除（仅提示位置，不回显原值，建议轮换）。
  - 运维写接口强依赖环境变量 `OPS_INTERNAL_TOKEN`；生产环境务必设置 `FAULT_INJECTION_ENABLED=false`。

---

## 五、第 6.4 节总验收对照

`msg-java` 侧对应全部验收项（双仓库 `mvn test` 全绿、零硬编码密钥、全链路 Watchdog→Agent→回执/切流、DLQ dry-run + 防重放、防误抑制配合、T11 内置控制台、T10 三问 Javadoc）已 **100% 满足**。
