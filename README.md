# LocalTxMQ — 本地消息表 SDK（多模块）

一个面向业务的本地消息表 SDK，帮助在本地数据库事务完成后可靠地向外部 MQ 投递消息，支持失败重试与消费侧重试。通过端口-适配器的解耦设计，核心与具体 MQ 实现分离，便于在不同 MQ（RocketMQ、RabbitMQ、Kafka 等）之间平滑切换或按需扩展。

---

## 项目价值

- 可靠投递：生产方在同一事务内先落库，再在事务提交后发送，确保“要么不发、要么最终发出”。
- 可观测：完整记录发送/消费状态、重试次数与错误信息，便于排障与审计。
- 可扩展：面向接口编程，支持多 MQ 适配；业务可自定义适配器或只用核心能力。
- 低侵入：作为 SDK 引入，尽量减少对业务项目的强制依赖与入侵。

---

## 设计原则

- DDD 与六边形架构（端口-适配器）
  - Domain（领域）只表达业务语义与不变量（如 MessageRecord、状态机、重试规则）。
  - Application（应用）编排用例（发送、重试、查询），不依赖具体 MQ。
  - Ports（端口）定义与外界交互的抽象（MessageSender、ConsumerRetry 接口、TransactionHook 等）。
  - Adapters（适配器）对接具体 MQ 与基础设施（RocketMQ、JDBC、Spring 事务等）。
- 最小依赖：
  - core 尽量只依赖 JDK（lombok 记为可选依赖）。
  - 与 Spring、JDBC、具体 MQ 的依赖放入适配/集成模块，通过条件装配按需启用。
- 面向扩展：通过清晰的 SPI（MessageSender 等）便于新增 MQ 适配器或业务自定义对接。

---

## 模块结构（建议）

> 目标是让 core 可独立使用，适配模块可插拔；业务可以：
> - 仅用 core，自定义 MQ 接入；
> - 或者引入官方适配模块（例如 RocketMQ），但 MQ 依赖由业务自行声明。

```
localtxmq-parent/                 # 父工程（pom 打包），统一版本与插件
├── localtxmq-core/               # 核心：领域模型 + 端口（SPI）+ 应用服务（无 MQ 依赖）
├── localtxmq-spring-boot-starter/ (可选)  # Spring 集成：事务钩子、JDBC 仓储、自动装配
├── localtxmq-rocketmq/           # RocketMQ 适配：MessageSender 实现、消费侧集成、AutoConfig
└── localtxmq-rabbitmq/           # RabbitMQ 适配：MessageSender 实现、消费侧集成、AutoConfig
```

说明：
- 若不希望额外多一个模块，也可以把 `spring-boot-starter` 能力与 JDBC 仓储直接放入 `localtxmq-core`，但从“最小依赖”的角度，推荐分离。

---

## 架构图

> 以下采用 Mermaid 描述（GitHub/Gitee 等均支持渲染）。

```mermaid
flowchart LR
  subgraph Biz[Business Application]
    B1[UseCases / Controllers]
    B2[Domain Services]
  end

  subgraph SDK[LocalTxMQ SDK]
    direction LR
    CORE[localtxmq-core\n(Domain + Ports)]
    STARTER[localtxmq-spring-boot-starter\n(AutoConfig + JDBC Repo + Service)]
    RKT[localtxmq-rocketmq\n(Adapter)]
    RBT[localtxmq-rabbitmq\n(Adapter)]
  end

  DB[(Message Table)]
  RMQ[(RocketMQ)]
  RBQ[(RabbitMQ)]

  B1 -->|send(param)| STARTER
  STARTER --> CORE
  STARTER -->|Repository| DB
  STARTER -->|MessageSender| RKT
  STARTER -->|MessageSender| RBT

  RKT --> RMQ
  RBT --> RBQ

  RBQ -->|consume| RBT
  RMQ -->|consume| RKT
  RKT -->|Consumer Aspect + Retry Locator| STARTER
  RBT -->|Consumer Aspect + Retry Locator| STARTER

  STARTER -->|Retry Orchestrator| DB
```

---

## 设计图

### 发送流程（事务后发送）

```mermaid
sequenceDiagram
  autonumber
  participant Biz as Business Code
  participant LTM as LocalTxMessageService
  participant Repo as MessageRecordRepository
  participant Tx as Spring Tx Sync
  participant MS as MessageSender
  participant MQ as MQ Broker

  Biz->>LTM: send(MessageParam)
  LTM->>Repo: save(MessageRecord: DOING)
  alt In Transaction
    LTM->>Tx: register afterCommit(doSend)
    Tx-->>LTM: afterCommit
  else No Transaction
    LTM-->>LTM: doSend
  end
  LTM->>MS: sync/async/order/oneway
  MS->>MQ: publish
  MQ-->>MS: ack/callback
  MS-->>LTM: SendOutcome
  LTM->>Repo: update(SUCCESS/RETRYING/FAILED)
```

### 消费流程（切面落库 + 重试）

```mermaid
sequenceDiagram
  autonumber
  participant MQ as MQ Broker
  participant AOP as Consumer Aspect
  participant Repo as MessageRecordRepository
  participant Biz as Business Handler
  participant ORC as Retry Orchestrator

  MQ->>AOP: onMessage(msg)
  AOP->>Repo: save(MessageRecord: CONSUMER/DOING)
  AOP->>Biz: invoke handler
  alt success or business-exception-class
    AOP->>Repo: update(SUCCESS)
  else failure
    AOP->>Repo: update(RETRYING)
  end
  ORC->>Repo: scan RETRYING
  ORC->>Biz: ConsumerRetry.retry(body, routeKey)
  ORC->>Repo: update(SUCCESS/RETRYING/FAILED)
```

### 状态机（MessageRecord.status）

```mermaid
stateDiagram-v2
  [*] --> DOING
  DOING --> SUCCESS: send ok / consume ok
  DOING --> FAILED: send failed & over limit
  DOING --> RETRYING: send failed & under limit
  RETRYING --> SUCCESS: retry ok
  RETRYING --> FAILED: over limit
```

---

## 核心能力（Core）

- 领域模型：
  - `MessageRecord`：记录生产/消费消息全生命周期（DOING/RETRYING/FAILED/SUCCESS），含重试计数、错误信息等。
- 端口（SPI）：
  - `MessageSender`：抽象发送接口，支持 SYNC/ASYNC/ORDER/ONEWAY；返回抽象的 `SendOutcome`。
  - `SendCallback`：异步发送回调抽象。
  - 可扩展端口（可选）：`IdGenerator`、`Clock`、`Serializer`、`TransactionHook`。
- 应用服务：
  - `LocalTxMessageService`：对外统一发送入口：
    - 发送前落库；
    - 注册“事务提交后”发送（after-commit）；
    - 根据回调更新状态，记录错误/重试计数；
    - 提供幂等/去重的扩展点（由业务或适配器补充）。
  - 生产侧重试任务：扫描 `RETRYING` 或 `FAILED`（根据策略）并重试发送。

> 核心不依赖具体 MQ；业务可直接实现 `MessageSender` 接入自有 MQ。

---

## 适配模块（以 RocketMQ 为例）

- 生产侧：
  - `RocketMQMessageSender`：使用 `RocketMQTemplate` 实现 `MessageSender`。
  - 将 MQ 的 `SendResult` → SDK 的 `SendOutcome` 映射。
- 消费侧：
  - 切面/拦截器包裹 `RocketMQListener`：
    - 入点处落库（CONSUMER/DOING），
    - 执行业务，
    - 成功则 `SUCCESS`，否则记录错误并根据业务可配置异常类型判定是否 `SUCCESS`/`RETRYING`。
  - 消费重试任务：按 topic/tags 匹配到业务提供的 `ConsumerRetry` 实现并重试。
- 自动装配：
  - 使用 `@ConditionalOnClass(RocketMQTemplate.class)`、`spring.factories` 或 Boot 3 的 `AutoConfiguration.imports` 按需启用。
- 依赖策略：
  - 适配模块中对 `rocketmq-spring-boot-starter` 标记为 `optional=true`，使其不作为传递依赖下发；业务项目若使用该适配器，应自行显式声明 RocketMQ 依赖与版本。

---

## 技术栈与兼容性

- JDK：17+
- 构建：Maven（多模块）
- Spring Boot：3.3.x（仅限 starter 与适配模块；core 可不依赖 Spring）
- JDBC：默认基于 `JdbcTemplate`（在 starter 内实现仓储），数据库方言与连接池由业务自选。
- MQ：RocketMQ、RabbitMQ（官方适配），Kafka 可后续扩展。

---

## 典型流程（生产侧）

1. 业务调用 `LocalTxMessageService.send(param)`；
2. SDK 将消息以 `DOING` 写入本地消息表；
3. 注册“事务提交后发送”钩子；
4. 事务提交后，通过 `MessageSender`（不同 MQ 实现）执行发送；
5. 根据发送回调/结果更新 `SUCCESS` 或 `RETRYING/FAILED`；
6. 定时任务对 `RETRYING` 的记录进行重试，直至成功或超过上限（可配置）。

消费侧流程与之镜像：在消费入口拦截，落库、执行业务、更新状态、按需重试。

---

## 数据表（建议）

```sql
CREATE TABLE message_record (
  id                BIGINT PRIMARY KEY AUTO_INCREMENT,
  message_type      VARCHAR(16)   NOT NULL,  -- PRODUCER / CONSUMER
  model             VARCHAR(16)   NOT NULL,  -- SYNC / ASYNC / ORDER / ONEWAY
  topic             VARCHAR(128)  NOT NULL,
  tags              VARCHAR(128)  DEFAULT NULL,
  msg_id            VARCHAR(128)  DEFAULT NULL,
  msg_key           VARCHAR(128)  DEFAULT NULL,
  body              TEXT          NOT NULL,
  status            INT           NOT NULL,  -- 0:DOING, 1:RETRYING, 2:FAILED, 3:SUCCESS
  error_msg         VARCHAR(1024) DEFAULT NULL,
  max_retry_times   INT           NOT NULL DEFAULT -1,
  current_retry_times INT         NOT NULL DEFAULT 0,
  create_time       DATETIME      NOT NULL,
  update_time       DATETIME      NOT NULL
);
CREATE INDEX idx_message_status ON message_record(status);
CREATE INDEX idx_message_key ON message_record(msg_key);
```

---

## 依赖与使用方式

### 仅用核心（自定义 MQ）

```xml
<dependency>
  <groupId>com.github</groupId>
  <artifactId>localtxmq-core</artifactId>
  <version>${localtxmq.version}</version>
</dependency>
```

- 业务实现 `MessageSender`，并在 `LocalTxMessageService` 中注入使用。
- 若使用 Spring 事务与 JDBC，可额外引入 `localtxmq-spring-boot-starter` 获得自动装配与默认 JDBC 仓储实现。

### 使用 RocketMQ 适配

```xml
<dependency>
  <groupId>com.github</groupId>
  <artifactId>localtxmq-core</artifactId>
  <version>${localtxmq.version}</version>
</dependency>
<dependency>
  <groupId>com.github</groupId>
  <artifactId>localtxmq-rocketmq</artifactId>
  <version>${localtxmq.version}</version>
</dependency>
<!-- 由业务显式声明 RocketMQ 依赖与版本（避免 SDK 强加 MQ 依赖） -->
<dependency>
  <groupId>org.apache.rocketmq</groupId>
  <artifactId>rocketmq-spring-boot-starter</artifactId>
  <version>2.3.0</version>
</dependency>
```

启动后，若类路径存在 `RocketMQTemplate`，适配器会自动装配 `MessageSender` 与消费侧拦截。

### 使用 RabbitMQ 适配

```xml
<dependency>
  <groupId>com.github</groupId>
  <artifactId>localtxmq-core</artifactId>
  <version>${localtxmq.version}</version>
</dependency>
<dependency>
  <groupId>com.github</groupId>
  <artifactId>localtxmq-spring-boot-starter</artifactId>
  <version>${localtxmq.version}</version>
</dependency>
<dependency>
  <groupId>com.github</groupId>
  <artifactId>localtxmq-rabbitmq</artifactId>
  <version>${localtxmq.version}</version>
</dependency>
<!-- 由业务显式声明 Rabbit 依赖与配置（避免 SDK 强加 MQ 依赖） -->
<dependency>
  <groupId>org.springframework.boot</groupId>
  <artifactId>spring-boot-starter-amqp</artifactId>
</dependency>
```

Rabbit 发布确认与退回建议开启（提供严格发送结果判定）：

```properties
spring.rabbitmq.publisher-confirm-type=correlated
spring.rabbitmq.publisher-returns=true
spring.rabbitmq.template.mandatory=true

# 本 SDK 的 Rabbit 适配器附加配置（可选）
localtxmq.rabbit.confirmTimeoutMs=5000
localtxmq.rabbit.useReturnsCheck=true

# 如需消费侧重试
localtxmq.consumerRetryEnabled=true
localtxmq.consumerRetryCron=0 */1 * * * *
```

发送入参映射：
- topic → exchange
- tags → routingKey
- msgKey → 注入消息头 `msgKey`，消费者可读取

消费方示例：

```java
@Component
public class MyRabbitConsumer implements ConsumerRetry {
  @RabbitListener(queues = "my.queue")
  public void onMessage(String body) {
    // 你的业务处理
  }

  @Override
  public void retry(String body, String tags) {
    // 消费侧重试时的兜底逻辑
    onMessage(body);
  }
}
```

---

## 快速上手（代码示例，方案 B）

以下示例展示如何在业务代码中通过 TransportSpec 构造发送参数，并实现消费侧重试：

1) 发送（RocketMQ）

```java
import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.core.transport.TransportSpec;
import com.github.localtxmq.rocketmq.transport.RocketTransportSpec;
import com.github.localtxmq.starter.service.LocalTxMessageService;

// 构造 Rocket 的传输规范（topic/tags）
TransportSpec spec = new RocketTransportSpec("topic.order", "create");
MessageParam param = new MessageParam()
    .setSpec(spec)
    .setMsgKey("order#1001")
    .setBody("{...}")
    .setModel(EnumMessageSendModel.ASYNC);

localTxMessageService.send(param);
```

2) 发送（RabbitMQ，带发布确认）

```java
import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.core.transport.TransportSpec;
import com.github.localtxmq.rabbitmq.transport.RabbitTransportSpec;
import com.github.localtxmq.starter.service.LocalTxMessageService;

TransportSpec spec = new RabbitTransportSpec("ex.order", "rk.create", null);
MessageParam param = new MessageParam()
    .setSpec(spec)
    .setMsgKey("order#1001")
    .setBody("{...}")
    .setModel(EnumMessageSendModel.SYNC);

localTxMessageService.send(param);
```

3) 消费侧重试（两种 MQ 都一致）

```java
import com.github.localtxmq.core.consumer.ConsumerRetry;
import org.springframework.stereotype.Component;
// Rocket: 使用 @RocketMQMessageListener(topic=...)；Rabbit: 使用 @RabbitListener(queues=...)

@Component
public class MyConsumerRetry implements ConsumerRetry {
  @Override
  public void retry(String body, String tags) {
    // 你的兜底重试逻辑
  }
}
```

4) 事务内发送（建议）

```java
@Transactional
public void placeOrder(...) {
  // 业务 DB 写入 ...
  localTxMessageService.send(param); // SDK 会在事务提交后发送
}
```

---

## 方案 B：TransportSpec 用法与语义

- 目的：让业务显式构造“传输规范”，但不引用 MQ 客户端 API；仅依赖适配器提供的 Spec 实现类。
- 通用语义：
  - `getDestination()`：Rocket=topic，Rabbit=exchange
  - `getRouteKey()`：Rocket=tags，Rabbit=routingKey
  - `getQueue()`：消费侧可选（Rabbit 的 queue）
- 对应实现：
  - Rocket：`com.github.localtxmq.rocketmq.transport.RocketTransportSpec(topic, tags)`
  - Rabbit：`com.github.localtxmq.rabbitmq.transport.RabbitTransportSpec(exchange, routingKey, queue)`
- 持久化映射（第一阶段兼容旧表）：
  - DB `topic <- getDestination()`，`tags <- getRouteKey()`；queue 暂不落库

如不想直接依赖适配器类，业务也可自定义一个 `TransportSpec` 的实现传入，但建议使用适配器提供的实现，以获得更好的语义校验与 IDE 辅助。

---

## 配置参考（properties）

- 基础
  - `localtxmq.tableName`: 本地消息表名，默认 `message_record`
  - `localtxmq.maxRetryTimes`: 生产侧默认最大重试次数，默认 `5`
  - `localtxmq.businessExceptionClass`: 业务判定逻辑成功的异常全类名，默认空
- 生产侧重试
  - `localtxmq.producerRetryEnabled`: 是否启用，默认 `false`
  - `localtxmq.producerRetryCron`: Cron，默认 `0 */1 * * * *`
- 消费侧重试
  - `localtxmq.consumerRetryEnabled`: 是否启用，默认 `false`
  - `localtxmq.consumerRetryCron`: Cron，默认 `0 */1 * * * *`
- Rabbit 附加
  - `localtxmq.rabbit.confirmTimeoutMs`: 同步等待确认的超时（ms），默认 `5000`
  - `localtxmq.rabbit.useReturnsCheck`: 返回不可路由时判失败，默认 `true`

自动装配条件（摘）：
- Starter 会在存在 `MessageSender` 时装配 `LocalTxMessageService`。
- Rocket/Rabbit 适配在类路径存在对应客户端类型时装配（`RocketMQTemplate`/`RabbitTemplate`）。
- 消费侧重试由 Starter 的通用任务调度，适配器提供 `ConsumerRetryLocator` 定位重试器。

---

## 故障与重试语义

- 生产侧
  - 发送前落库为 `DOING`；发送后根据结果更新 `SUCCESS`/`RETRYING/FAILED`。
  - `ONEWAY` 在无异常时直接视为 `SUCCESS`。
  - Rabbit 若启用发布确认/退回：仅 `ack && !returned` 视为成功。
  - 超过最大重试次数：标记 `FAILED`，可在此基础上接入告警。
- 消费侧
  - 切面在进入业务前先落库 `DOING`；业务异常时根据 `businessExceptionClass` 判断是否视为成功。
  - 重试任务定期扫描 `RETRYING` 的 CONSUMER 记录并回调 `ConsumerRetry`。

---

## 常见问题（FAQ）

- 为什么 MessageParam 使用 `TransportSpec` 而不是 `topic/tags`？
  - 为了适配多 MQ 的不同语义，`TransportSpec` 抽象了目的地和路由键，Rocket/Rabbit 只需提供自己的实现。
- 为什么需要我显式引入 MQ 依赖（Rocket/Rabbit）？
  - SDK 不强加 MQ 依赖，避免传递影响；使用某适配器时由业务自己选择版本并显式声明。
- 没有事务时能否发送？
  - 能。SDK 检测不到事务同步时会立即发送；但推荐在事务内调用，让 SDK 在提交后发送，保证一致性。
- 我能否自定义仓储实现或表结构？
  - 可以。实现 `MessageRecordRepository` 并在 IOC 中覆盖默认 JDBC 实现；或 Fork 代码修改映射策略（第二阶段可升级表结构）。

---

## 扩展点（SPI）

- `MessageSender`：对接任意 MQ 的生产接口。
- `ConsumerRetry`：业务侧暴露消费重试入口，适配器按 topic/queue 匹配并回调。
- 可选：`Serializer`（消息体序列化策略）、`IdGenerator`、`Clock`、`TransactionHook`。

---

## 配置与策略

- 重试策略：最大重试次数、退避策略（固定/指数/上限）等。
- 事务策略：是否强制 after-commit，是否允许非事务情况下直接发送。
- 消费幂等：提供幂等校验扩展点（由业务或适配器实现，SDK 不强制）。

---

## 路线图

- v0.1：抽象核心 API，完成 RocketMQ 适配与自动装配，支持生产侧与消费侧重试。
- v0.2：拆分 `spring-boot-starter` 与 JDBC 仓储到独立模块，进一步瘦身 core 依赖。
- v0.3：新增 RabbitMQ/Kafka 适配，完善消费幂等扩展点与观测指标。

---

## 注意事项

- SDK 默认不携带任何 MQ 依赖；使用某个适配器时，业务项目需自行显式声明对应的 MQ 依赖与版本。
- 如需最小依赖占用，建议仅引入 `localtxmq-core` 并自定义适配；或引入 `spring-boot-starter` 获得最小 Spring 集成。

---

## 贡献与交流

欢迎提交 Issue/PR 一起完善多 MQ 适配与使用体验。对于设计或实现的任何建议，欢迎交流讨论。
