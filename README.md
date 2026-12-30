# 通用消息推送系统（msg-java）

**技术栈**：`Java 11` · `Spring Boot 2.7.7` · `MyBatis 2.1.0` · `MySQL 8.0` · `Redis 7` · `Redisson 3.17.7` · `Kafka 3.7.1 (KRaft)` · `Sentinel 1.8.6`

一个支持短信、邮件、飞书等多渠道的通用消息推送系统，统一对外接口与模板/配额管理，支持即时推送、定时推送、批量发送与送达回执；支持多实例无状态部署，通过 Kafka 异步削峰、优先级隔离、有界线程池反压、消费幂等、Sentinel 熔断及 Retry 退避重试/死信队列保障消息稳定送达。

---

## 一、环境与版本清单

| 组件 | 版本 / 镜像 | 说明 |
| :--- | :--- | :--- |
| **JDK** | `11`（容器镜像 `eclipse-temurin:11-jre-jammy`） | 源码编译与运行环境 |
| **Maven** | `3.x` | 打包与运行单元测试 |
| **Spring Boot** | `2.7.7` | Web / Actuator / Test |
| **MySQL** | `8.0`（`mysql:8.0`） | Docker 映射宿主机端口 `3307 -> 3306` |
| **Redis** | `7`（`redis:7-alpine`） | 端口 `6379`，使用 DB `1` |
| **Kafka** | `3.7.1`（`apache/kafka:3.7.1`） | KRaft 无 ZooKeeper 模式，端口 `9092` |
| **Redisson** | `3.17.7` | 分布式锁（适配 Spring Boot 2.7） |
| **Sentinel** | `1.8.6` | 渠道限流与异常/慢调用比例熔断 |
| **Docker & Compose** | Docker Desktop / Docker Engine + Compose v2 | 一键拉起全套依赖与应用 |

> **构建说明**：[pom.xml](./pom.xml) 引用了父工程 `bitoffer.cn:bitstorm-svr` 与内部模块 `bitstorm-svr-common`，本地需先安装对应父工程与公共包到本地 Maven 仓库（`~/.m2`）后执行 `mvn package` / `mvn test`。

---

## 二、数据库初始化脚本位置

| 脚本路径 | 用途 |
| :--- | :--- |
| **[docker/mysql/init.sql](./docker/mysql/init.sql)** | **Docker 自动初始化脚本**（已挂载到 MySQL 容器 `/docker-entrypoint-initdb.d/01-init.sql`）。首次启动空数据卷时会自动建库 `msgcenter`、创建全部业务表，并预置高水位配额与已激活测试模板（如 `tpl_sms_bench`、`tpl_lark_bench`、`tpl_email_bench`）。 |
| [sql/msgcenter.sql](./sql/msgcenter.sql) | 基础建表参考脚本（手动在本地或外部 MySQL 初始化时参考）。 |

---

## 三、Docker 一键部署与启动

### 1. 准备环境变量文件 `.env`

在项目根目录复制模板并设置 MySQL 密码（真实邮箱/飞书凭证按需填写，短信默认 `mock` 模式无需真实密钥）：

```bash
# Linux / macOS
cp .env.example .env

# Windows PowerShell
Copy-Item .env.example .env
```

编辑 `.env`（至少把 `MYSQL_PASSWORD` 改为你自己的密码）：

```env
MYSQL_PASSWORD=your_mysql_password
EMAIL_ACCOUNT=your_email@qq.com
EMAIL_AUTH_CODE=your_email_auth_code
```

### 2. 打包 JAR（首次或修改代码后执行）

[Dockerfile](./Dockerfile) 会复制 `target/bitstorm-svr-msgcenter.jar` 构建镜像，因此启动全栈前请先打包：

```bash
mvn clean package -DskipTests
```

### 3. 一条命令启动全栈（MySQL + Redis + Kafka + 建 Topic + 双实例应用）

```bash
docker compose up -d --build
```

启动完成后包含以下容器（统一在 `msgcenter-net` 网络中）：
- `msgcenter-mysql`：MySQL 8.0（宿主机 `127.0.0.1:3307`，自动执行 `docker/mysql/init.sql`）
- `msgcenter-redis`：Redis 7（宿主机 `127.0.0.1:6379`）
- `msgcenter-kafka`：Kafka 3.7.1 KRaft（宿主机 `127.0.0.1:9092`）
- `msgcenter-kafka-init`：自动创建 `high-topic`(6P)、`middle-topic`(6P)、`low-topic`(6P)、`retry-topic`(3P)、`dlq-topic`(1P) 后退出
- `msgcenter-app-1`：应用实例 1（`http://127.0.0.1:8082`）
- `msgcenter-app-2`：应用实例 2（`http://127.0.0.1:8083`）

> **只想用 Docker 拉起中间件、在 IDEA 里调试 Java 代码？**
> ```bash
> docker compose up -d mysql redis kafka kafka-init
> ```

> **其他可选部署模板**：
> - 低配 2C2G 云服务器单实例版：[docker-compose.ecs-2g.yml](./docker-compose.ecs-2g.yml)
> - 生产高可用（MySQL 主从 + Redis 哨兵 + 3 节点 Kafka + Prometheus/Grafana）：[docker-compose-ha.yml](./docker-compose-ha.yml)

---

## 四、启动后验证成功

### 1. 检查容器状态与健康探针

```bash
docker compose ps
curl http://127.0.0.1:8082/actuator/health/readiness
curl http://127.0.0.1:8083/actuator/health/readiness
```

返回 `{"status":"UP"}` 即表示应用就绪（也可直接浏览器打开 `http://127.0.0.1:8082/` 访问内置运营控制台）。

### 2. 发送一条测试消息并查询消费结果

使用 `init.sql` 预置的已激活短信模板 `tpl_sms_bench`：

**Bash / curl：**
```bash
# 1. 发送测试消息（高优先级）
curl -X POST http://127.0.0.1:8082/msg/send_msg \
  -H "Content-Type: application/json" \
  -d '{"to":"13800138000","subject":"登录验证码","templateId":"tpl_sms_bench","templateData":{"code":"123456"},"priority":3}'

# 2. 用上一步返回的 data（msgId）跨节点查询消费状态（status=3 表示成功）
curl "http://127.0.0.1:8083/msg/get_msg_record?msgId=<替换成上一步返回的msgId>"
```

**Windows PowerShell：**
```powershell
$body = '{"to":"13800138000","subject":"登录验证码","templateId":"tpl_sms_bench","templateData":{"code":"123456"},"priority":3}'
$resp = Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8082/msg/send_msg" -ContentType "application/json" -Body $body
$resp

Start-Sleep -Seconds 2
Invoke-RestMethod -Uri ("http://127.0.0.1:8083/msg/get_msg_record?msgId=" + $resp.data)
```

返回 JSON 中 `code: 0` 且查询记录 `data.status: 3`（Succeed），说明“接入校验 → 发号 → Kafka 削峰 → 异步消费 → 落库”全链路已跑通。

---

## 五、如何运行测试

项目在 `src/test/java/cn/bitoffer/msgcenter/` 下包含 **12 个测试类**，覆盖缓存一致性、限流、雪花发号、定时选主、Kafka 反压与幂等、Sentinel 熔断、死信重放预检、可观测性与运营控制台等核心逻辑：

```bash
# 运行全部单元测试
mvn clean test

# 运行单个测试类
mvn test -Dtest=KafkaBackpressureIdempotentSentinelTest
```

### 压测脚本（可选）

使用项目内置的 [wrkbench/run_bench.ps1](./wrkbench/run_bench.ps1)（调用 `wrk` 容器压测）：

```powershell
# 单节点压测
.\wrkbench\run_bench.ps1 -Mode sms -Threads 8 -Connections 100 -Duration 10s -TargetHost msg-app-1:8082

# 双实例并行集群压测
.\wrkbench\run_bench.ps1 -Mode sms -Threads 6 -Connections 80 -Duration 10s -DualCluster
```

---

## 六、常用停止与清理命令

```bash
# 停止并移除容器（保留 MySQL 数据卷）
docker compose down

# 停止并清空 MySQL 数据卷（下次启动会重新执行 docker/mysql/init.sql）
docker compose down -v
```

---

## 七、核心架构能力

1. **模板与配额 Cache-Aside + Lua 原子两级限额校验**：模板与配额配置接入 Redis，采用 Cache-Aside（先更新 DB 再删缓存）+ TTL 兜底降低读压，并结合单条 Lua 脚本原子执行计数与过期设置实现全局与业务两级限额校验，避免高并发下 Key 永不过期。
2. **高可靠定时消息引擎**：基于 MySQL 持久化消息、Redis ZSet 做秒级时间索引，通过 Lua 脚本原子扫描到期消息实现定时推送；使用 Redisson 分布式锁完成多节点选主与故障转移，避免重复扫表。
3. **Kafka 异步削峰与优先级隔离**：引入 Kafka 做异步削峰，消费端批量拉取并在处理完成后手动提交 offset 保证消息不丢；按高、中、低优先级拆分 Topic 和独立消费者组，保障验证码等高优消息不被营销群发阻塞。
4. **IO 密集型线程池与自动反压**：针对三方网关 IO 密集型调用，消费端手动配置 `ThreadPoolExecutor` 实现并行消费，并用有界队列 + `CallerRunsPolicy` 在网关变慢或流量突发时自动降速，避免任务积压引发 OOM。
5. **双层消费幂等与状态机**：基于 Redis 已发送缓存标记（24h 过滤近期重投）+ MySQL 唯一索引 `INSERT IGNORE` / 状态机乐观 CAS 实现消费幂等，防止消息重复下发。
6. **Sentinel 通道熔断、Retry 退避重试与死信队列**：通过 Sentinel 按异常比例、慢调用比例限流熔断三方通道，失败消息经 Retry 退避重试后，超限转入死信队列，隔离三方故障对服务的影响。
