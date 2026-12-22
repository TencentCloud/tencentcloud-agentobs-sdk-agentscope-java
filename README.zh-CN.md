# tencentcloud-agentobs-sdk-agentscope-java

> [English](./README.md) | **中文** · 另见 [CHANGELOG](./CHANGELOG.md)

面向 **AgentScope Java** 的腾讯云 CLS 可观测性 SDK。

本 SDK 提供 `ClsTracingMiddleware` —— 一个基于 OpenTelemetry 的自研 tracing 中间件，
能够捕获丰富的 Agent 执行细节，并通过标准 **OTLP/HTTP** 协议将 span 导出到
[腾讯云 CLS](https://cloud.tencent.com/product/cls) —— 传输层厂商中立，数据最终落入 CLS。

### 核心特性

- **完整 span 层级** —— 每个用户 turn 产出 `entry → agent → step → chat / tool` 层级树
- **丰富的属性采集** —— session/user 身份、工具入参与结果、推理思考过程、流式输出文本、token 用量（含缓存）
- **人工介入（HITL）感知** —— 跟踪确认 / 外部执行 / 拒绝 / 中断等状态
- **并发安全 & 无状态** —— 状态随 Reactor Context 逐次调用隔离，单实例可安全用于并发场景
- **CLS GenAI Trace 规范**兼容 —— 所有属性使用 `gen_ai.*` 点分命名
- **Per-turn trace 模型** —— 每次用户交互 = 一个独立 Trace，session 通过 `gen_ai.session.id` 跨 turn 关联

## Span 层级（每个 turn）

每个 turn 产生一条 trace，其中所有 span 共享同一个 `traceID`：

```
entry (SERVER, enter_application)      —— turn 根节点
└─ agent (INTERNAL, invoke_agent)      —— 一次 ReActAgent 调用
   ├─ step (INTERNAL, react, round 1)  —— 一个 ReAct 轮次
   │  ├─ chat (CLIENT)                 —— 模型调用
   │  └─ tool (CLIENT, execute_tool)   —— 同一轮次 ⇒ 与 chat 共享 step 父节点
   └─ step (INTERNAL, react, round 2)
      └─ chat (CLIENT)                  —— 终答，无工具调用
```

ID 命名链：`gen_ai.session.id → gen_ai.turn.id（{sessionId}:t{N}）→
gen_ai.step.id（{turnId}:s{N}）`。

### 中间件 hook 映射

AgentScope 提供五个中间件 hook。`ClsTracingMiddleware` 是**无状态**的 —— 不持有任何
per-turn 字段；所有 turn/round 状态都存在随 Reactor Context 传递的 per-invocation 对象里，
因此单个实例在并发 turn 以及 HITL 挂起/恢复场景下都是安全的。

| Hook | 类型 | 是否使用 | 产出 span |
|---|---|:---:|---|
| `onAgent` | onion | ✅ | `entry`（SERVER）+ `agent`（INTERNAL）—— turn 根节点；同时监听事件流中的 HITL 事件 |
| `onReasoning` | onion | ✅ | `step`（INTERNAL, `react`）—— 一个 ReAct 轮次（输入组装 → 模型调用 → 解码） |
| `onModelCall` | onion | ✅ | `chat`（CLIENT）—— 原始模型调用，挂在当前 step 下 |
| `onActing` | onion | ✅ | `tool`（CLIENT, `execute_tool`）—— 挂在当前 step 下 |
| `onSystemPrompt` | transformer | ➖ | 无 —— 属于 prompt 改写型 hook，原样透传不改写 |

### 框架内部模型调用（记忆压缩 / 摘要）

中间件链只能看到流经 `onModelCall` 的模型调用。本 SDK 额外接管 AgentScope 的 `TracerRegistry`
（`ChatModelBase.stream()` 的最底层入口），覆盖那些**绕过中间件链**直接调用 `Model.stream()` 的组件。

#### 实测结论（已核对字节码）

| 来源 | 路径 | 原中间件能否采集 |
|---|---|:---:|
| `ReActAgent` 正常问答 | `onModelCall → Model.stream()` | ✅ |
| `ReActAgent` 轮次耗尽摘要（`summarizing()`） | `MiddlewareChain → onModelCall` | ✅ |
| **`agentscope-harness` 记忆抽取** | **`MemoryFlushManager` 直接 `Model.stream()`，由 `onAgent` 的 `doOnComplete` 派发** | **❌** |
| **`AutoContextMemory` 记忆压缩**（1.x 扩展） | **`callModelForSummary` 直接 `Model.stream()`，4 处调用点、0 处 `MiddlewareChain`** | **❌** |

实际会遇到的是 `agentscope-harness`：`MemoryFlushMiddleware` 只实现 `onAgent`，turn 结束后把
`MemoryFlushManager.flushMemories(...)` 丢给 Scheduler 执行。该调用使用 harness 自带的
`DEFAULT_FLUSH_PROMPT`（"You are a memory extraction assistant…"），完全不经过 `onModelCall`，
因此仅靠中间件采不到它 —— 这就是探针侧在 `invoke_agent` 下多出来的那条 `chat` span。

`AutoContextMemory`（来自 `io.agentscope:agentscope-extensions-autocontext-memory`）形态相同：
同步的 `callModelForSummary`，以 `Mono.block()` 结尾。注意它只发布到 AgentScope **1.x**：
实现了 `io.agentscope.core.state.StateModule`、签名引用 `core.session.Session`，这两者在
core 2.0.x 中都不存在，因此在 2.x 上无法加载。列出它是因为采集机制同样覆盖，而非 2.x 用户会遇到。

由于 `ChatModelBase.stream()` 是 `final` 且首条指令即 `TracerRegistry.get()`，在此接管即可看到
**所有**模型调用，无论上层由谁发起。

#### turn 关联

难点不在采集，而在判断这些调用属于哪个 turn。框架在 **Agent 回复完之后**、从回调里、常常在另一个
线程上执行记忆工作 —— 此时 Reactor Context 已为空。SDK 按顺序尝试五条通道定位所属 turn：

| 通道 | 覆盖场景 |
|---|---|
| Reactor Context | 调用位于 Agent 的响应式链内（含 `subscribeOn` / `publishOn` 跨线程） |
| ThreadLocal（每个 Reactor 信号前桥接） | 从回调中发起的命令式 `Mono.block()` |
| **Scheduler 跳转快照** | 派发给 Scheduler 的**游离订阅** —— `Mono.defer(..).subscribeOn(..).subscribe(cb, cb)`，即 `agentscope-harness` 的 `MemoryFlushMiddleware` 的做法 |
| OTel `Context` | 宿主显式传播，或经由上下文透传的线程池 / java agent |
| 按 session 索引的最近一个 turn | 无其他线索的 turn 后调用，且在途只有一个 session |

第三条才是真实多用户服务的关键。`MemoryFlushMiddleware` 只重写 `onAgent`，从
`Flux.doOnComplete(...)` 派发 flush，且不向上下文写任何东西（实测：它与 `MemoryFlushManager` 中
`contextWrite` 出现 0 次）—— 等到真正调模型时，Reactor Context、ThreadLocal、OTel Context 全都
失效了。因此 SDK 注册了 `Schedulers.onScheduleHook`：在**提交**任务的线程上（此时 turn 仍在作用域内）
对 turn 做快照，并在 worker 线程上围绕任务安装/还原。这与 OpenTelemetry 官方 `reactor-3.1`
插桩所用的机制相同。

快照**只存值** —— 我们的各类 id、一个 `SpanContext`、以及该 turn 的 step 计数器 —— 不持有 turn 的
span，因此长延迟任务不会把整段 prompt 钉在内存里。这也是为什么 span 会归属到**提交它的那个 turn**，
而不是执行时恰好最新的 turn：用户的第二条消息可能在 turn 1 的 flush 还未执行时就开启了 turn 2。

- 所有这类 span 都带 `gen_ai.model.call.origin=framework`，在 CLS 侧易于筛选。
- 若你把记忆 / 摘要工作派发到自己的线程池，可用
  `ClsTracingMiddleware.currentTurnOtelContext()` 取出当前 turn 的 OTel `Context` 显式传播。
- 由 `ClsHarnessMemoryFlushTest`、`ClsDetachedSchedulerCorrelationTest`、`ClsTurnSnapshotTest` 固化。

**仍存在的限制** —— 当**提交线程**也不携带任何 turn（裸 `ExecutorService`、定时器线程）且多个
session 并发在途时，SDK 会**主动放弃归属**：把某个租户的记忆调用错挂到另一个租户的 trace 上，
比留一条孤立 trace 更糟。此时 span 依然被采集，只是自成一条 trace 且不带 `gen_ai.session.id`。
显式传播 `currentTurnOtelContext()` 可消除这种歧义。

#### span 挂载位置

按 CLS GenAI 规范 `chat` 必须位于某个 `step` 之下：

| 调用时机 | 挂载位置 |
|---|---|
| 某个 ReAct 轮次执行中 | 复用该轮次的 `step` |
| turn 内但不在任何轮次中 | 合成一个 `step`（`gen_ai.step.type=framework`，id 为 `{turnId}:f{N}`） |
| turn 结束后（记忆抽取的常见情形） | 挂在该 turn 的 `agent` span 下的合成 `step` |
| 归属存在歧义，或本就不属于任何 turn（后台任务） | 自成一条独立 trace |

- **不会重复计数** —— 中间件在自己的 `chat` span 周围向 Reactor Context 写入标记；
  由于 Reactor Context 自下游向上游传播，底层入口能识别出"已被中间件采集"并让行。
- **不影响轮次编号** —— 合成 step 使用独立计数器（`:f{N}`），`gen_ai.react.round`
  与 `:s{N}` 的编号不受影响。轮次的 `step` span 会被**故意保持打开**到其 reasoning Flux 之后
  （用于承载该轮次的 tool span），因此 SDK 会额外记录 reasoning 是否已结束 —— 否则 turn 后的
  记忆工作会被错误地归入最后一个轮次。
- **不会顶掉已有探针** —— 原先注册的 tracer 会被保留为 delegate，所有回调继续透传。
- **可关闭** —— `AGENTOBS_CAPTURE_FRAMEWORK_CALLS=false` 完全关闭采集；
  `AGENTOBS_PROPAGATE_ACROSS_SCHEDULERS=false` 保留采集但不安装 Scheduler 钩子，
  此时游离调用仍被采集，只是不做 turn 关联。
- **降级安全** —— 该入口若在未来版本中不可用，SDK 打 warn 日志并退回"仅中间件采集"。


### 人工介入（HITL）感知

被挂起或中断的 turn 不会被当作正常完成上报。中间件通过监听事件流与 Reactor 信号，
在 `agent` / `entry` span 上打标记：

| 场景 | 信号 | `gen_ai.finish_reason` | `gen_ai.turn.completed` |
|---|---|---|:---:|
| 正常结束 | — | `normal` | `true` |
| 等待用户确认 | `RequireUserConfirmEvent` | `awaiting_user_confirm` | `false` |
| 等待外部执行 | `RequireExternalExecutionEvent` | `external_execution` | `false` |
| 全部工具被拒 | `AllToolsDeniedEvent` | `denied` | `true` |
| 达到 ReAct 最大轮次 | `ExceedMaxItersEvent` | `max_iters` | `true` |
| 流被取消 / 中断 | Reactor `CANCEL` | `interrupted` | `true` |
| 报错 | `onError` | `error` | `true` |

恢复时，在 agent 外部执行的工具会通过 `ExternalExecutionResultEvent` 到达
（`onActing` 看不到这些工具）；中间件会为每个工具合成一个 `tool` span，并标记
`gen_ai.tool.execution=external`。被取消的 `chat` / `tool` / `step` span 会标记
`gen_ai.incomplete=true`，从而把"卡在等人"的 span 与正常完成区分开。

## 字段来源（已对照 agentscope-java 源码核实）

| CLS 属性 | 来源 |
|---|---|
| `gen_ai.session.id` / `gen_ai.user.id` | `RuntimeContext.getSessionId()` / `getUserId()` |
| `gen_ai.turn.id` | `{sessionId}:t{N}`（每 turn 合成） |
| `gen_ai.agent.name` | `Agent.getName()` |
| `gen_ai.step.id` / `react.round` | 合成的 ReAct 轮次计数 |
| `gen_ai.request.model` | `Model.getModelName()` |
| `gen_ai.usage.*` | `ModelCallEndEvent.getUsage()` → `ChatUsage` |
| `gen_ai.tool.name` / `.call.id` | `ToolUseBlock.getName()` / `getId()` |
| `gen_ai.tool.call.arguments` | `ToolUseBlock.getInput()`（Map → JSON） |
| `gen_ai.tool.call.result` | 累积的 `ToolResultTextDeltaEvent.getDelta()` |
| `gen_ai.tool.call.state` | `ToolResultEndEvent.getState().getValue()` |
| `gen_ai.react.thought` | 累积的 `ThinkingBlockDeltaEvent.getDelta()`（写在 step span 上） |
| `gen_ai.output.messages` | 累积的 `TextBlockDeltaEvent.getDelta()` |
| `gen_ai.response.finish_reasons` / `react.finish_reason` | 依据 `ModelCallEndEvent` 之前是否出现过 `ToolCallStartEvent` 推导 |
| `gen_ai.finish_reason` / `turn.completed` | 依据 HITL 事件 + Reactor 信号推导（见 HITL 表） |

> **注意：** cache_creation 与 cache_read 的拆分、推理 token 数以及成本目前无法从框架获取
> —— 这些要么需要外部计价表，要么 AgentScope 根本不产出。

## 快速开始

### 1. 配置 CLS

通过环境变量、`.env` 文件（`./.env` 或 `~/.agentobs-agentscope/config.env`）
或 builder 参数提供凭证：

```bash
export AGENTOBS_ENDPOINT=ap-guangzhou.cls.tencentcs.com
export AGENTOBS_TOPIC_ID=xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx
export AGENTOBS_API_KEY=...       # 推荐；优先级高于 SecretId/SecretKey
# 或改用密钥对（与 API Key 二选一）：
# export AGENTOBS_SECRET_ID=AKID...
# export AGENTOBS_SECRET_KEY=...
# 可选
export AGENTOBS_SERVICE_NAME=my-agent-app
export AGENTOBS_DEBUG=true
```

旧的环境变量名 `CLS_*`（`CLS_ENDPOINT`、`CLS_TOPIC_ID`、`CLS_API_KEY` 等）仍然兼容，
已有配置无需改动。`AGENTOBS_*` 为空或纯空白时回落到旧名；两者同时设置且值不同时以
`AGENTOBS_*` 为准，并打印一次告警（只含变量名，不含值）。

#### 配置参数

解析优先级（从高到低）：**builder 参数 → 环境变量 → `.env` 文件**
（同一来源内 `AGENTOBS_*` 优先于旧名 `CLS_*`）。已存在的环境变量不会被 `.env` 文件覆盖。

| 环境变量 | Builder 方法 | 必填 | 默认值 | 说明 |
|---|---|:---:|---|---|
| `AGENTOBS_ENDPOINT`（旧名 `CLS_ENDPOINT`） | `.endpoint(String)` | ✅ | — | CLS 地域域名，如 `ap-guangzhou.cls.tencentcs.com`。裸域名会自动补 `https://`，并自动追加 `/v1/traces`。 |
| `AGENTOBS_TOPIC_ID`（旧名 `CLS_TOPIC_ID`） | `.topicId(String)` | ✅ | — | CLS trace 主题 id；作为 `topic_id` HTTP 请求头发送。 |
| `AGENTOBS_API_KEY`（旧名 `CLS_API_KEY`） | `.apiKey(String)` | ✅¹ | — | CLS API Key；作为 `x-cls-apikey` 请求头发送。配置后优先使用，忽略 SecretId/SecretKey，不再发送 `Authorization` 头。 |
| `AGENTOBS_SECRET_ID`（旧名 `CLS_SECRET_ID`） | `.secretId(String)` | ✅¹ | — | 腾讯云 SecretId；组合进 HTTP Basic `Authorization` 请求头。 |
| `AGENTOBS_SECRET_KEY`（旧名 `CLS_SECRET_KEY`） | `.secretKey(String)` | ✅¹ | — | 腾讯云 SecretKey；组合进 HTTP Basic `Authorization` 请求头。 |
| `AGENTOBS_SERVICE_NAME`（旧名 `CLS_SERVICE_NAME`） | `.serviceName(String)` | | `agentscope-app` | OTel `service.name` 资源属性。 |
| `AGENTOBS_SOURCE`（旧名 `CLS_SOURCE`） | `.source(String)` | | 本机 IP（自动探测） | span 的来源标记；探测失败时回退为本机 IP，再回退 `127.0.0.1`。 |
| `AGENTOBS_BATCH_SIZE`（旧名 `CLS_BATCH_SIZE`） | `.batchSize(Integer)` | | `32` | 单个导出批次的最大 span 数，限制在 `[1, 1000]`。 |
| `AGENTOBS_DEBUG`（旧名 `CLS_DEBUG`） | `.debug(Boolean)` | | `false` | 详细日志。环境变量真值：`1` / `true` / `yes`。 |
| `AGENTOBS_CAPTURE_FRAMEWORK_CALLS`（旧名 `CLS_CAPTURE_FRAMEWORK_CALLS`） | `.captureFrameworkModelCalls(Boolean)` | | `true` | 是否采集绕过中间件链的框架内部模型调用（记忆 / 历史摘要）。关闭取值：`0` / `false` / `no`。 |
| `AGENTOBS_PROPAGATE_ACROSS_SCHEDULERS`（旧名 `CLS_PROPAGATE_ACROSS_SCHEDULERS`） | `.propagateAcrossSchedulers(Boolean)` | | `true` | 是否跨 Reactor `Scheduler` 传递 turn 上下文，使 turn 结束后游离派发的记忆调用仍能归属到对应 turn。会安装一个进程级 `Schedulers.onScheduleHook`；关闭则不触碰共享 Scheduler，此时这类调用仍被采集、但不做关联。关闭取值：`0` / `false` / `no`。 |
| `AGENTOBS_CAPTURE_FORMAT_CALLS`（旧名 `CLS_CAPTURE_FORMAT_CALLS`） | `.captureFormatCalls(Boolean)` | | `false` | 是否为每次提示词格式化生成一个 `format` span。**默认关闭**：formatter 在每次模型调用时都会执行，开启后一个 turn 的 span 数量大约翻倍，而它记录的是兄弟 `chat` span 上已有消息的再编码。排查 provider 特定的提示词拼装问题时再打开。开启取值：`1` / `true` / `yes`。 |

¹ 配置 `AGENTOBS_API_KEY`，或同时配置 `AGENTOBS_SECRET_ID` 与 `AGENTOBS_SECRET_KEY`，二者其一即可。

若任一**必填**字段缺失，`build()` 会抛 `IllegalStateException`，并明确列出缺哪些。

### 2. 安装并挂载中间件

`install()` 会构建 OTLP 管道、注册全局 tracer 以及一个 JVM 关闭钩子。
按你的应用选择合适的配置方式：

```java
import com.tencentcloudapi.observability.agentscope.ClsConfig;
import com.tencentcloudapi.observability.agentscope.ClsObservability;
import io.agentscope.core.middleware.MiddlewareBase;

// (a) 无参 —— 全部从环境变量 / .env 解析
ClsObservability obs = ClsObservability.install();

// (b) 通过 builder 显式配置 —— 这里设置的值优先级高于 env / .env
ClsConfig config = ClsConfig.builder()
        .endpoint("ap-guangzhou.cls.tencentcs.com")
        .topicId("xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx")
        .apiKey(System.getenv("AGENTOBS_API_KEY"))    // 切勿把密钥写进源码
        .serviceName("my-agent-app")                 // 可选
        .batchSize(64)                               // 可选，默认 32
        .debug(true)                                 // 可选，默认 false
        .build();
ClsObservability obs = ClsObservability.install(config);

// (c) 部分覆盖 —— 只设置想覆盖的字段；
//     未设置的字段 build() 仍会从环境变量 / .env 解析
ClsConfig merged = ClsConfig.builder()
        .serviceName("my-agent-app")   // endpoint/topicId/apiKey（或 secretId/secretKey）来自 env/.env
        .build();
ClsObservability obs = ClsObservability.install(merged);
```

> **切勿在源码中硬编码 API Key 或 SecretId / SecretKey。** 请从环境变量（如上）
> 或一个已被 git 忽略的 `.env` 文件读取。

然后把中间件挂到你的 agent 上：

```java
ReActAgent agent = ReActAgent.builder()
        .name("assistant")
        .model(model)
        .toolkit(toolkit)
        .middlewares(java.util.List.of((MiddlewareBase) obs.newTracingMiddleware()))
        .build();

// 自定义的 session / user 身份会直接流入 CLS 列：
RuntimeContext ctx = RuntimeContext.builder()
        .sessionId("session-1234")
        .userId("user-5678")
        .build();
```

Span 会被批量异步上传；JVM 关闭钩子会在退出时 flush。
调用 `obs.flush()` 可强制立即上传，`obs.shutdown()` 可停止。

## 构建

```bash
mvn -q clean package
```

AgentScope（`io.agentscope:agentscope-core`）与 `reactor-core` 声明为 `provided`
—— 它们由你的应用在运行期提供，不会打进本 jar。

> **注意：** 源码使用了 Java 17+ 语法特性（`instanceof` 模式匹配），
> 请使用 JDK 17 或更高版本构建。

## 与 Aliyun ARMS Java Agent 共存（及其他 OTel javaagent）

从 **0.0.4** 开始，本 SDK 发布的 jar 内部已经 shade 了 OpenTelemetry 运行时 —— 所有
`io.opentelemetry.*` 类都被重定位到 `com.tencentcloudapi.observability.shaded.io.opentelemetry.*`
（OTLP/HTTP exporter 依赖的 OkHttp / okio 也一并打包）。

### 为什么要这样做

如果你的应用是通过 OpenTelemetry Java agent 启动的 —— 比如 Aliyun ARMS
（`-javaagent:aliyun-java-agent.jar`）、DataDog APM、Dynatrace OneAgent 等 ——
该 agent 会在字节码层增强 `io.opentelemetry.api.trace.Tracer`：所有
`tracer.spanBuilder(name).setParent(ctx).startSpan()` 调用都会被静默重定向到 agent
的内部 tracer，而且这个 tracer **忽略你显式传入的 `.setParent(ctx)`**。CLS 侧看到的
结果就是：一堆孤儿单 span 的 "trace"，每一条 span 都声称自己是根节点，
`enter_application → invoke_agent → react → chat / tool` 的父子树完全丢失。

由于本 SDK shade 后的 Tracer 类名是 `com.tencentcloudapi.observability.shaded.io.opentelemetry.api.trace.Tracer`，
Aliyun agent 的字节码匹配器（只匹配 `io.opentelemetry.*`）**根本找不到我们的类**，
对我们的代码路径不生效。两套 tracing 栈在同一个 JVM 内物理隔离、互不干扰。

### 对客户使用的影响

| 能力 | 0.0.3 及更早 | **0.0.4+（已 shade）** |
|---|---|---|
| 启动参数 | 必须加 `-Dotel.instrumentation.opentelemetry-api.enabled=false` | **无需任何改动** |
| CLS 侧 trace 完整性 | ✅（仅在加参数后） | ✅ |
| Aliyun ARMS 的 JVM / HTTP / DB / 中间件自动埋点 | ✅ | ✅ |
| 同时保留 AgentScope 自带的 `OtelTracingMiddleware` | ⚠️ 加参数后在 `AgentContextWrapper.get()` 抛 NPE | ✅ 洁净共存 —— 它照常上报 ARMS，我们照常上报 CLS |
| Jar 体积 | ~30 KB | ~7.6 MB（内嵌 OTel 运行时） |

### 使用注意

- shade 后的 SDK 完全在进程内运行它自己的 OTel 流水线，**对 `GlobalOpenTelemetry` 和宿主 javaagent 均不可见**。
  这是刻意为之的。如果你有代码依赖 `GlobalOpenTelemetry.get().getTracer(...)` 来接收我们产生的 span，
  这条路径不再成立 —— 但在有竞争性 javaagent 的进程里，这条路径本身也不可靠。
- 本 SDK 的 middleware 使用自己的 Reactor Context key 做 OTel Context 传播；
  我们的 `invoke_agent → chat / execute_tool` span 组成一棵独立的 trace，
  不受宿主应用或 AgentScope 自带 `OtelTracingMiddleware` 传播的 context 影响。

> **从 0.0.3 升级到 0.0.4**：请把 `JAVA_OPTS` 里的
> `-Dotel.instrumentation.opentelemetry-api.enabled=false` 删掉，然后把依赖版本升到 `0.0.4`。
> `ClsTracingMiddleware`（上报 CLS）与 AgentScope 自带的 `OtelTracingMiddleware`（上报 ARMS）
> 可以在同一个 agent middleware 链上并存，无需任何额外配置。

## 示例

| 示例 | 作用 |
|---|---|
| `LoggingTracingExample` | 离线 demo —— 用 logging exporter 替换 OTLP exporter，把每个 span 属性打印到 stdout（即 OTLP 会上报的完整载荷）。无需 CLS 端点。 |
| `RealAgentScopeExample` | 用真实 `ReActAgent` 走 `ClsTracingMiddleware`，并把产出的 span 树上传到真实 CLS 端点。 |
| `RealUploadExample` | 手工构造与中间件产出一致的 span 树并上传到真实 CLS 端点 —— 便于在不跑 agent 的情况下验证字段/层级映射。 |

```bash
# 离线（无需凭证）
mvn -q exec:java -Dexec.mainClass="com.tencentcloudapi.observability.agentscope.example.LoggingTracingExample"

# 真实上传（需 AGENTOBS_* 或旧名 CLS_* 配置；运行期需要 AgentScope 的示例请加 -Dexec.classpathScope=test）
mvn -q exec:java -Dexec.classpathScope=test \
  -Dexec.mainClass="com.tencentcloudapi.observability.agentscope.example.RealAgentScopeExample"
```
