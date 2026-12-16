# msg-java 改造进度记录（PROGRESS.md）

> 对应执行文档：《消息推送智能告警运维 Agent：执行文档》（执行顺序：T0 → T1 → T2 → T3 → T4 → T5 → T6 → T7 → T8 → T9 → T11 → T10）
> 关联仓库：`e:\ldx\project\agent-msg`（详见其 `PROGRESS.md`）

## T0 基线确认（2026-12-16）

### 1. 原有未提交改动记录（执行前已存在，严禁覆盖或顺手提交无关文档）
- **代码/配置改动（按确认保留为改造基线，仅在后续相关任务改动时增量演进）**：
  - `M docker-compose.yml`（新增 `ALERT_WATCHDOG_INTERVAL_MS=5000`、`ALERT_WATCHDOG_COOLDOWN_MS=15000`）
  - `M src/main/java/cn/bitoffer/msgcenter/common/conf/SendMsgConf.java`（新增 `alertWatchdogCooldownMs`）
  - `M src/main/java/cn/bitoffer/msgcenter/controller/OpsConsoleController.java`（新增 `POST /msg/ops/eval/reset`）
  - `M src/main/java/cn/bitoffer/msgcenter/observability/AlertWatchdogTask.java`（可配巡检间隔/冷却及 `resetCooldowns()`）
  - `M src/main/java/cn/bitoffer/msgcenter/observability/MsgMetricsCollector.java`（新增 `resetWindowForEval()` 与 `evalBaselinePoint`）
  - `M src/main/resources/application.yml`（新增 `alert-watchdog-interval-ms` / `alert-watchdog-cooldown-ms`）
- **文档类改动（本次全程不触碰、不提交）**：
  - `M README.md`、`M/D/?? docs/*`、`?? docs.zip`

### 2. 基线测试与运行环境
- **构建与单测**：JDK 11（`D:\java\JDK11`）+ Maven 3.9.11（本地仓库 `E:\csInstall\maven\apache-maven-3.9.11\mvn_repo` 含 `bitstorm-svr` 父 POM）
- **基线 `mvn test` 结果**：7 个测试类，**20/20 通过，0 失败，0 错误，0 跳过**（BUILD SUCCESS）
- **Docker 基础设施**：MySQL 8.0（3307）、Redis 7（6379）、Kafka 3.7.1（9092）、PGVector 16（5433）均健康运行；旧版 `msgcenter-app-1/2` 容器已停止，改由宿主机单节点运行最新代码。
- **端到端基线连通性**：宿主机启动 `msg-java`（8082）与 `agent-msg`（8085）均 UP，`/actuator/health/readiness=UP`，`/msg/ops/metrics/window?windowSec=60` 正常返回，向 `agent-msg` 推送告警成功落库 `alert_incident`。
- **已知待处理安全点**：`application.yml` / `SendMsgConf.java` 中 `CALLBACK_SIGN_SECRET` 存在默认密钥值，将在 T5 收口为环境变量注入；运维写接口暂缺内部令牌鉴权，将在 T5 补齐。
- **改动文件**：新增 `PROGRESS.md`
- **未完成项**：无（进入 T1–T3 `agent-msg` 改造，随后进入 T4 跨仓库改造）

## T4 后端可观测补齐：维度聚合、生命周期时间线、定时延迟与代码映射（2026-12-16）

> 跨仓库任务，同步见 `agent-msg/PROGRESS.md` 的 T4 记录。

- **改动文件**：
  - 新增 `src/main/java/cn/bitoffer/msgcenter/observability/DimensionMetricsTracker.java`
  - 新增 `src/main/java/cn/bitoffer/msgcenter/observability/MsgLifecycleRecorder.java`
  - 新增 `src/main/java/cn/bitoffer/msgcenter/observability/ErrorCodeCatalog.java`
  - 新增 `sql/migration_t4_lifecycle_audit.sql`；同步更新 `sql/msgcenter.sql`、`docker/mysql/init.sql`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/check/SendMsgCheckChain.java`、`check/handler/TemplateCheckHandler.java`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/service/impl/SendMsgServiceImpl.java`、`manager/DealMsgManagerImpl.java`、`retry/RetryAndDlqCoordinator.java`、`callback/DeliveryReceiptService.java`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/mapper/MsgQueueTimerMapper.java`、`src/main/resources/mapper/MsgQueueTimerMapper.xml`、`consumer/TimerMsgConsumer.java`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/msgpush/channel/LarkServiceImpl.java`、`common/conf/SendMsgConf.java`、`src/main/resources/application.yml`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/observability/AlertWatchdogTask.java`、`controller/OpsConsoleController.java`
  - 新增 `src/test/java/cn/bitoffer/msgcenter/ObservabilityDimensionAndTimelineTest.java`
- **设计理由**：补齐按 `source/template/priority/channel` 的滑动窗口聚合（带 200 键高基数折叠保护与 `truncated` 标注）、旁路容错的单条消息生命周期时间线 `t_msg_lifecycle_event`（写库失败绝不影响主链路）、定时消息延迟与 Leader 统计（新增 `TIMER_DELAY_SURGE` 看门狗规则）、结构化错误码与部署版本映射表，并为飞书渠道补齐主备路由（`FEISHU_BOT_WEBHOOK` / `FEISHU_BOT_BACKUP`）与 `mock` 仿真回执模式支撑全飞书评测。告警载荷向后兼容补齐 `alertId`、`occurredAt`、`suspectDimensions`、`deployVersion`。
- **测试结果**：`mvn test` **24/24 通过**（原有 20 + 新增 4 项全绿）。
- **未完成项**：无（进入跨仓库安全收口任务 T5）。

## T5 安全收口：运维写接口内部令牌鉴权与写操作审计（2026-12-16）

> 跨仓库任务，同步见 `agent-msg/PROGRESS.md` 的 T5 记录。

- **改动文件**：
  - 新增 `src/main/java/cn/bitoffer/msgcenter/common/security/OpsTokenInterceptor.java`、`OpsWebMvcConfig.java`
  - 新增 `src/main/java/cn/bitoffer/msgcenter/observability/OpsAuditService.java`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/common/conf/SendMsgConf.java`、`src/main/resources/application.yml`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/controller/OpsConsoleController.java`、`MsgCenterController.java`
  - 新增 `src/test/java/cn/bitoffer/msgcenter/OpsSecurityAndAuditTest.java`
- **设计理由**：
  1. 对 `/msg/ops/**` 写接口与故障注入接口、`/msg/dlq/replay`、`/msg/quota/**`、`/msg/blacklist/**`、模板变更写接口强制要求 `X-Ops-Token` 请求头并使用 `MessageDigest.isEqual` 常量时间比对环境变量 `OPS_INTERNAL_TOKEN`（默认 fail-closed，未配置即拒绝）；故障注入接口额外受 `FAULT_INJECTION_ENABLED` 控制，生产配置返回 403。
  2. 移除 `application.yml:115` 与 `SendMsgConf.java:106` 中硬编码默认 `CALLBACK_SIGN_SECRET`，改为纯环境变量注入（请轮换旧密钥）。
  3. 新增 `OpsAuditService` 将全部受控写操作落 `t_ops_audit_log`（含脱敏原值/新值与结果）并提供 `/msg/ops/audit/list`。
- **测试结果**：`mvn test` **27/27 通过**（原有 24 + 新增 3 项安全与审计测试全绿）。
- **未完成项**：无（进入跨仓库任务 T6）。

## T6 死信重放 dry-run 与受控批量重放（2026-12-16）

> 跨仓库任务，同步见 `agent-msg/PROGRESS.md` 的 T6 记录。

- **改动文件**：
  - 修改 `src/main/java/cn/bitoffer/msgcenter/service/DeadLetterService.java`、`service/impl/DeadLetterServiceImpl.java`
  - 修改 `src/main/java/cn/bitoffer/msgcenter/controller/OpsConsoleController.java`
  - 新增 `src/test/java/cn/bitoffer/msgcenter/DlqDryRunAndBatchReplayTest.java`
- **设计理由**：新增 `POST /msg/ops/dlq/replay/dry-run` 与 `POST /msg/ops/dlq/replay/batch`：dry-run 预检统计总匹配数、将重放条数、已发送成功跳过数、黑名单跳过数、下线模板跳过数并签发短期 `dryRunToken`（硬上限 100 条）；正式批量重放强制校验有效 `dryRunToken` 且与过滤条件一致，执行前二次实时复核幂等终态与状态机 CAS（0->1），补齐反序列化后 `msgID` 兜底，严禁重复发送并落 `t_ops_audit_log`。
- **测试结果**：`mvn test` **28/28 通过**（原有 27 + 新增 1 项混合死信集合 dry-run/防重复/防绕过测试全绿）。
- **未完成项**：无（进入 `agent-msg` T7）。

## T9: 纯飞书（LARK）评测环境重置、告警收敛防误报与实测联调

- **完成状态**：已完成（单测 28/28 全绿，支撑 20 条 LARK 端到端真实 API 评测）。
- **改动文件**：
  - `src/main/java/cn/bitoffer/msgcenter/controller/OpsConsoleController.java`：增强 `POST /msg/ops/eval/reset`，清理 `t_msg_dead_letter`、`t_msg_tmp_queue_timer` 与 Redis 定时桶 `XMSG:timer:buckets`，恢复种子模板状态（`NORMAL=2`）与默认来源配额并驱逐 L1/L2 缓存与黑名单。
  - `src/main/java/cn/bitoffer/msgcenter/observability/AlertWatchdogTask.java`：`HIGH_TOPIC_DELAY_OR_LAG` 归因到 `mostActiveChannel`（避免拆出冗余 `CHANNEL:ALL:HIGH` 工单）；`TIMER_DELAY_SURGE` 增加 `timerFaultPaused || !timerLeader || maxDelaySec >= 25` 条件规避 Sentinel 5s 重试定时行误报。
- **设计理由**：确保评测用例之间零脏数据/状态泄漏、同源告警收敛到单一故障桶、避免瞬时重试任务触发定时告警噪声。
- **测试结果**：`mvn test`（JDK 11）28/28 全绿；容器单节点实测支撑 `agent-msg` 20 条 LARK 评测检出率 100%、状态断言 100%。
- **未完成项**：无（继续推进 T11 控制台）。

## T11: 可视化运维监控与参数调节控制台（Spring Boot 内置托管）

- **完成状态**：已完成（单测 31/31 全绿；端到端 HTTP API + 浏览器 5-Tab 可视化交互实测通过，0 JS 控制台报错）。
- **改动文件**：
  - `src/main/java/cn/bitoffer/msgcenter/common/conf/SendMsgConf.java` & `AlertWatchdogTask.java`：新增运行期可调告警阈值（回执率下限、高优 Lag/E2E 上限、前置拦截比、定时延迟阈值）与 `agentApiBaseUrl` 推导。
  - `src/main/java/cn/bitoffer/msgcenter/observability/MsgMetricsCollector.java`：新增近 30 分钟 10s 采样趋势环形缓冲（最多 180 点）与显式刷新时间戳。
  - `src/main/java/cn/bitoffer/msgcenter/controller/OpsConsoleController.java` & `MsgCenterController.java`：新增 `/msg/ops/metrics/trend`、`/msg/ops/metrics/stream`（3s SSE 推送）、`/msg/ops/env-info`、`/msg/ops/alert-thresholds`（范围校验+审计）、`/msg/ops/audit/{auditId}/rollback`（支持路由/配额/模板/黑名单/告警阈值一键回滚原值并关联 `rollbackOfId`）、只读 Agent 代理 `/msg/ops/agent/{incidents,incidents/{id},incidents/{id}/trace,approvals}`（严格不透传 `X-Ops-Token`，不返回签名审批链接，绝不绕过飞书 HITL）；补齐配额防 0 越界校验与模板上下线审计。
  - `src/main/resources/static/index.html`、`static/css/console.css`、`static/js/console-app.js`：零外部 CDN、Spring Boot 原生托管的 5-Tab 运维控制台（实时总览+纯 SVG 30 分钟趋势图、维度下钻+消息时间线+DLQ 只读 dry-run、全写操作二次确认+影响面弹窗+审计回滚、Agent 工单/报告/Trace/只读审批看板、开发专属故障演练面板按 `faultInjectionEnabled` 条件渲染）。
  - `src/test/java/cn/bitoffer/msgcenter/OpsConsoleRollbackAndThresholdTest.java`：新增 3 项单元测试覆盖阈值/配额越界拦截、路由/配额/阈值审计回滚、生产 `env-info` 与 30 分钟趋势快照。
- **测试与验收结果**：
  - `mvn test`（JDK 11）31/31 全绿。
  - 联调实测：静态资源 `html/css/js=200`；无 `X-Ops-Token` 写接口返回 `401`；携带令牌切流→审计→回滚恢复 `PRIMARY`；Agent 只读代理返回真实工单且 `approveUrl` 泄漏为 `False`；浏览器实测 Tab 1/3/4/5 均渲染正常、0 JS 报错、无绕过飞书 HITL 的审批按钮。
- **未完成项**：无（进入 T10 文档收尾、Javadoc 核查与一键演示脚本）。

## T10: 文档收尾、核心类三问 Javadoc 复核与端到端演示验证

- **完成状态**：已完成（16/16 新增核心类含三问 Javadoc；端到端演示脚本 `agent-msg/scripts/demo_e2e.ps1` 实跑全链路通过）。
- **核查要点**：
  - `DimensionMetricsTracker`、`MsgLifecycleRecorder`、`ErrorCodeCatalog`、`OpsAuditService`、`OpsTokenInterceptor` 等新增核心类均包含“解决什么问题 / 为什么这样设计 / 代价是什么”类级 Javadoc。
  - 原有未提交文档（`README.md`、`docs/*`、`docs.zip`、`docker-compose.yml`）全程保持原样、未被覆盖或误提交。
- **未完成项**：无（全部任务 T0→T9→T11→T10 已完成）。
