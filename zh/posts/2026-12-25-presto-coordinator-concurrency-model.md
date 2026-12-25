# Presto 查询引擎内核详解：Coordinator 的异步并发模型

#### 等待 Future 化，通知任务化，状态访问串行化

> **摘要**：Presto Coordinator 的单点承载能力，并非来自简单扩大线程池，而是来自一组围绕查询生命周期建立的并发机制：**等待 Future 化**，把尚未满足的执行条件表达为 Future、通过回调推进后续阶段；**通知任务化**，把状态变更与 Listener 通知解耦；**状态访问串行化**，把同一个 RemoteTask 的关键状态操作固定到同一 EventLoop 串行执行。本文基于 Presto 0.300 对应源码，沿提交、分发、调度、远程任务管理和结果返回链路，分析这三种机制是如何被运用的，以及它们转移而未消除的成本。判断一个 Coordinator 的并发模型，关键不在于内部计算是否都被改写成异步方式，而在于异步化是否贯穿关键等待、状态通知与任务协调环节，以及是否围绕这些环节建立了明确的执行资源与并发控制边界。

---

## 引言：Presto Coordinator 的三类成本

Coordinator 负责语法解析、语义分析、计划优化、分布式调度、远程任务管理和结果返回。它不参与 Worker 上的行级扫描与中间计算，但并非**不接触数据**：最终结果仍由它从 Root Task 拉取、反序列化并返回客户端，规划阶段也可能需要访问外部 metastore。其成本至少可以分为三类：

| 成本 | 主要自变量 | 并发模型改善的是什么 |
|:---|:---|:---|
| 分析与规划 | SQL 复杂度、元数据规模、Connector 响应 | 将外部等待与同步计算分阶段承载，避免慢 metastore 或复杂规划沿长调用链拖住其他阶段，并提供独立的调度与准入控制点 |
| 执行协调 | 活跃查询、Stage/Task 数、状态变化频率 | 以 Future 表达等待，以 Executor 承载通知，以 EventLoop 串行化 RemoteTask 的关键状态访问，降低线程占用、交接竞争与重复通知 |
| 结果返回 | 结果行数与字节数、序列化成本 | 结果未就绪时不占用工作线程，结果处理使用独立执行资源，限制其挤占规划和调度资源 |

这些机制不会减少单次分析、规划、序列化或网络通信本身的工作量，而是**改变成本的承载方式及其在阶段间的传导方式**。就默认路径而言，语义分析在 QueryExecution 创建任务中内联完成，逻辑优化与分布式规划在 queryExecution.start() 的执行任务中同步推进；外层提交和阶段衔接可以是异步的，但阶段内部仍会占用执行线程，直到得到结果。拉取 Page、构造响应和序列化仍消耗 CPU，远程任务通信也仍随任务扇出增长。Presto Coordinator 的价值在于把原本相互拖住的一条长调用链，变成可以分阶段调度、限流、观测和调优的接力。

## 一、三种并发机制：等待、通知与状态竞争

| 机制 | 核心做法 | 改善的成本 | 主要边界                                                          |
|:---|:---|:---|:--------------------------------------------------------------|
| 等待 Future 化 | 条件未满足时保存 Future 与回调，而非让线程持续等待 | 网络、前置条件、集群资源、结果未就绪时的线程占用 | Future、回调和查询状态仍占用内存                                           |
| 通知任务化 | 状态变更与 Listener 执行解耦，通知投递到指定 Executor | 慢 Listener 对状态变更者的直接阻塞 | Future 完成与 Listener 回调仍需由指定 Executor 调度执行，可能产生排队与执行开销，且通知可能乱序 |
| 状态访问串行化 | 同一 RemoteTask 的关键操作固定到同一 EventLoop | 共享执行器交接与跨线程的任务状态竞争 | 同一 EventLoop 上存在队头阻塞                                          |

前两种机制覆盖查询生命周期的多个阶段；第三种有明确边界：在当前版本（Presto 0.300）对应实现中，它主要作用于 RemoteTask 及相关 Fetcher，并不表示整个 Coordinator 都普遍采用了事件循环模型。

### 1.1 等待 Future 化：等待成为对象，而不是线程状态

前置条件、最小 Worker 数要求、QueryExecution 创建、查询分发、结果就绪以及远程请求退避，都可以通过 Future 及其组合表达；Resource Group 的排队放行则通过队列、状态判断与 Executor 触发后续阶段。条件未满足时，等待体现为 Future、队列及其关联的查询状态；条件满足后，再由回调或提交到 Executor 的任务驱动后续阶段。Future 没有消除等待，只是改变了部分等待的表达和调度方式。

长轮询是同一思想的协议化形式。排队与执行阶段的 HTTP 端点都使用 `@Suspended AsyncResponse`：暂时没有结果时，请求不占 Jetty 工作线程；`addTimeout` 为状态 Future 加上超时兜底，结果就绪（排队阶段为分发完成）或等待超时都会完成 Future，再由响应执行资源写回结果。客户端等待的是下一次 `nextUri`，而不是一条在服务端持续挂起的线程。

### 1.2 通知任务化：状态机不把自己的线程交给 Listener

`StateMachine` 在构造时接收 Executor。状态变更先在锁内确立新状态并取得 Listener 快照，真正的 Future 完成与 Listener 调用再通过 `safeExecute` 投递：

~~~java
// StateMachine.java
safeExecute(() -> {
    futureStateChange.complete(newState);
    for (StateChangeListener<T> listener : stateChangeListeners) {
        fireStateChangedListener(newState, listener);
    }
});
~~~

由此，状态变更负责确立状态，通知及后续副作用在指定 Executor 上执行，慢 Listener 不直接在变更者的调用栈上扩散。新增 Listener 也会基于当前状态异步触发一次。源码同时明确提醒：通知可能乱序，不能把通知顺序当作状态变更顺序；也不存在一个全局统一的**专用通知线程池**，Listener 实际运行在注入的 Executor 上。

### 1.3 状态访问串行化：从跨线程竞争转向线程归属

2025 年 1 月的 PR [#24288](https://github.com/prestodb/presto/pull/24288) 首次为 `HttpRemoteTask` 引入 EventLoop，针对两类竞争：大量 Task 向共享回调执行器集中投递带来的交接竞争，以及同一 RemoteTask 的 update、status、info 与外部操作交错执行带来的状态竞争。

该 PR 的实现方案不是「每个 Task 一条线程」，而是**多个 Task 共享一组 EventLoop，每个 Task 固定绑定其中一条**。不同 Task 仍可并行，同一 Task 内需要遵守线程归属约束的操作则按队列顺序执行。`verify(taskEventLoop.inEventLoop())` 检查的就是这类操作的入口契约。

因此，核心收益不是简单减少线程，而是把部分跨线程锁竞争转化为按对象分区的顺序处理。它不会减少 Task、CPU 工作或网络请求，也不能据此推出整个 RemoteTask 已经无锁：仍需逐类区分依赖线程归属的普通字段，以及依赖 `StateMachine`、锁、`volatile` 或原子变量保证安全的状态。

### 1.4 配套资源治理：BoundedExecutor 的并发约束

上述三种机制还必须与「执行并发约束」和「查询级资源治理」区分开：**Future 与回调负责异步编排，Executor 与 EventLoop 负责执行承载及特定状态的串行访问，BoundedExecutor 限制经过包装器的阶段任务的执行并发，Resource Group 负责查询级准入与运行资源治理。**它们可以组合，却不能相互替代。逻辑上的一次异步交接，也不必然意味着物理上切换了线程池。

**`BoundedExecutor` 是理解 Presto 执行资源划分的一个关键机制。** 固定线程池通常把线程资源与执行并发绑定在一起，`BoundedExecutor` 则将二者拆开：不同工作可以共享一个 cached 底层池，再通过包装器施加各自的并发约束。它划分的是逻辑执行视图，而不是物理线程池边界。后文提交、分析和结果返回等路径对 Executor 的不同选择，都建立在这一区别之上。

以 `DispatchExecutor` 为例，`createQueryInternal` 经过 `nCPU × 2` 的 Bounded 包装，而创建 QueryExecution 等其他工作仍可通过普通 Executor 使用同一个底层池：

~~~text
createQueryInternal
  → BoundedExecutor（nCPU × 2） ─┐
                                 ├→ dispatcher-query-%s cached 池
QueryExecution 创建等其他工作
  → 普通 Executor ───────────────┘
~~~

**它的实现可以概括为「无界队列 + 有限 drain 执行流」。** Airlift 的 `BoundedExecutor` 为每个包装器维护独立的无界 FIFO 队列。任务入队后，如果递增后的 `queueSize` 不超过 `maxThreads`，就向底层 Executor 补充一个 drain 执行线程；每个 drain 循环执行 `queue.poll().run()`，任务结束后再递减计数并决定是否继续。因此，`maxThreads` 约束的是**单个包装器内同时消费任务的执行并发**，而不是底层池的总线程数。drain 会连续消费多个任务，这也减少了每个逻辑任务都单独向底层池交接一次的调度成本。

这一设计带来四个必须同时理解的边界：

- **约束只覆盖经过包装器的任务**。直接提交到底层池的工作不受 `maxThreads` 限制，底层 cached 池也不会因此变成固定线程池。
- **逻辑排队不等于完整背压**。在 Presto 的 cached 底层池上，提交者不会因达到 `maxThreads` 而必须等待许可，但底层 Executor 拒绝提交等异常仍会沿调用链传播；若上游持续提交，等待仍可能在队列和堆中累积。
- **FIFO 只描述取出顺序**。多个 drain 并发运行时，不保证任务的开始或完成顺序。
- **共享底层池时兼顾公平分配**。Airlift 的设计目标是，在多个包装器共享同一 `coreExecutor` 时，使其在正常工作负载下按照各自 `maxThreads` 的相对比例分享执行资源；不活跃的包装器可以少用，活跃包装器则获得相应的执行机会，并尽量避免饥饿。

所以，`BoundedExecutor` 既不是有界队列，也不是查询准入机制。它在一个共享的 `coreExecutor` 线程池上限制通过自己提交的阶段任务的执行并发。

## 二、查询生命周期：从提交到分布式调度

### 2.1 提交是惰性的

`POST /v1/statement` 只构造 session context、生成 queryId 和 slug、创建 `QueuedStatementResource` 内部的协议层 `Query` 对象并放入 map，随后返回占位结果与 `nextUri`。真正的 `DispatchManager.createQuery()` 发生在客户端第一次轮询 `nextUri` 时：

```text
POST /v1/statement
  └─ 创建协议对象，立即返回 nextUri
       ↓ 客户端第一次 GET nextUri
QueuedStatementResource.Query.waitForDispatched()
  └─ DispatchManager.createQuery()
       ↓
LocalDispatchQuery / SqlQueryExecution
```

因此，尚未被轮询的提交不会马上进入查询执行体系。Presto 的 REST 协议并不是让同一连接贯穿查询全程，而是由一次次短请求或最长约一秒的长轮询推动。

### 2.2 两条异步推进线路如何汇合

这里需要区分两个概念：**同步计算**是工作占用当前执行线程直到完成；**异步交接**是调用者提交工作或取得 Future，不陪同等待，由后续回调或任务继续推进。Presto 的分发链路同时包含两者，此外还包含了 Resource Group 通过队列与 Executor 推进的准入环节。下面两条线路描述的是异步推进关系如何汇合，并不意味着其中每个环节都由 Future 实现。

| 阶段 | 主要工作 | 执行资源与并发性质                                                                                                                                           |
|:---|:---|:----------------------------------------------------------------------------------------------------------------------------------------------------|
| 1. `createQueryInternal` | 解码 session、解析并预处理 SQL、选择资源组、激活事务 | 在 `dispatcher-query-%s` 底层 cached 池上的 BoundedExecutor 中同步执行，限定并发最多 `nCPU × 2`；调用者取得 Future，不等待其完成                                                   |
| 2. 创建 QueryExecution | 构造 `SqlQueryExecution`，构造过程中完成语义分析 | 通过同一 cached 池上的另一 Executor 异步创建，不受上述 `nCPU × 2` 限制；构造返回后完成 `queryExecutionFuture`，语义分析本身占用相同的工作线程                                                   |
| 3. 前置条件与执行准入 | 等待 prerequisites，进入 Resource Group 并等待放行 | prerequisites 通过 Future 等待；Resource Group 可能立即放行，也可能由 refresher 刷新后放行符合条件的排队查询；随后通过 Executor 调用 `startWaitingForResources`，回到 `dispatcher-query-%s` |
| 4. 最小集群资源 | 等待最小 Worker 数，以及启用 sidecar 时至少一个 Coordinator sidecar | `node-monitor-%s` 负责监控节点信息并完成条件 Future；同时还要等待第 2 阶段的 `queryExecutionFuture`                                                                         |
| 5. 启动并生成计划 | `queryExecution.start()` 生成逻辑计划、优化并进行分布式规划 | 默认直接在当前 `dispatcher-query-%s` 线程内联完成；开启 eager plan validation 时，语义分析与逻辑规划可提前投递到 `plan-validation-%s` 池异步执行，`start()` 再通过 `planFuture.get()` 等待结果    |
| 6. 分布式调度 | `SqlQueryScheduler.start()` 提交 `schedule()`，调度迭代创建和更新 RemoteTask | 实际的 schedule 被提交到 `query-execution-%s` 上异步推进，RemoteTask 后续操作进入各自绑定的 `task-event-loop-%s`                                                            |

这条链路可以概括为两条异步推进线路的汇合：

~~~text
createQueryInternal
  │   （dispatcher-query cached 池的 Bounded 包装，nCPU × 2）
  │
  ├─ 线路 A：创建 QueryExecution / 语义分析
  │     dispatcher-query cached 池
  │     当前工作线程内联执行 / `plan-validation-%s` 池异步执行 → 完成 queryExecutionFuture
  │
  └─ 线路 B：前置条件 → Resource Group 准入 → 最小集群资源
            Future 等待 → 队列等待 / Executor 触发 → Future 等待

              线路 A + 线路 B 全部完成
                        │
                        ▼
         startExecution → queryExecution.start()
       （在 dispatcher-query 池上，执行规划并创建调度器）
                        │ 提交 schedule()
                        ▼
         SqlQueryScheduler.schedule()
       （在 query-execution 池上，执行调度迭代）
                        │
                        ▼
         RemoteTask update / status / info
         （各 Task 绑定的 task-event-loop）
~~~

在理解上图时有四个容易混淆的边界：

1. **`nCPU × 2` 只约束 `createQueryInternal`，不约束整个提交与分析过程**。创建 QueryExecution 时会使用同一 cached 底层池上的另一 Executor，其并发约束是不同的。
2. **线路 B 不是一条纯 Future 链**。Resource Group 负责查询级准入与运行资源治理，其排队放行是启动链路中的一个环节；放行后通过 Executor 触发后续的最小集群资源等待，不能与最小集群资源 Future 或 `queryExecutionFuture` 混为同一种机制。
3. **语义分析与逻辑规划及计划优化不是同一段工作**。前者在 QueryExecution 构造过程中执行，可与准入和集群资源等待并行；后者要等两条线路汇合后才启动。`queryExecutionFuture` 表示的是 QueryExecution 创建完成，而不是计划已经生成。
4. **`query-execution-%s` 承载调度迭代，不是 analyze 和 plan 的默认执行位置**。Future 接力释放的是阶段间等待所占用的线程，并没有把阶段内部的计算变成非阻塞。

由此，查询生命周期被拆成具有不同资源画像的调度单元：规划可以限制执行并发，准入可以独立排队，调度可以异步迭代，远程任务则进入明确的状态所有权边界。调优目标因此不再是统一扩大线程池，而是围绕各阶段的实际瓶颈重新分配资源。

## 三、RemoteTask：基于 EventLoop 的状态管理

### 3.1 一个任务，三条通道，一条 EventLoop

《RemoteTask——Coordinator 如何驱动分布式查询执行》一文已介绍过，RemoteTask 会同时维护三条通信通道：

- 下行 **update**：同步 PlanFragment、Split、OutputBuffers 与生命周期控制；
- 上行 **status**：通过长轮询以较低时延感知 TaskState；
- 上行 **info**：周期性获取完整 TaskInfo 与执行统计。

`HttpRemoteTaskFactory` 默认创建 `nCPU` 条 `task-event-loop-%s`，每个任务通过一次 `next()` 固定绑定其中一条。PR [#26697](https://github.com/prestodb/presto/pull/26697) 删除旧实现后，EventLoop 成为这三条通道的唯一实现路径。外部线程提交的操作会进入该 EventLoop，HTTP 请求的完成回调也通过 `Futures.addCallback(..., taskEventLoop)` 回到同一 EventLoop，失败退避后的重试同样如此。

这构成了状态访问串行化的基础：`needsUpdate`、`currentRequest`、`pendingSplits` 等相关普通字段由绑定 EventLoop 上的操作顺序保护，多个方法入口用 `verify(taskEventLoop.inEventLoop())` 显式检查约束。但校验只覆盖实际执行这些检查及其约定覆盖的操作，不能外推为整个类或整个 Coordinator 的全局保证。`StateMachine` 仍有自己的状态保护，`pendingSourceSplitCount` 与 `pendingSourceSplitsWeight` 使用原子变量，`whenSplitQueueWeightThreshold` 使用 `volatile`；**EventLoop 缩小了需要锁保护的交错空间，而不是让所有并发原语消失。**

下行 update 先合并状态，再异步发送：

~~~java
if (!started || !needsUpdate || taskStatus.getState().isDone()) {
    return;
}
if (currentRequest != null && !currentRequest.isDone()) {
    return;
}
// needsUpdate 必须在注册回调前置为 false
needsUpdate = false;
~~~

`needsUpdate` 合并高频变化，对未完成请求的校验保证单任务 update 串行，失败退避通过 Future 在到点后重新进入同一 EventLoop。其结果是「高频产生、批量累积、串行推进」，而不是每增加一个 Split 就多一次网络请求。

### 3.2 检查节拍不等于请求频率

| 通道 | 当前实现 | 负载含义 |
|:---|:---|:---|
| status | 长轮询最大等待 1s；响应结束后立即安排下一次请求，无客户端 sleep | 状态变化、随机等待和网络往返共同决定实际频率 |
| info | 每 100ms 检查一次，只有距上次更新至少 3s 且没有未完成请求时才发送；长轮询默认关闭 | 100ms 是调度检查节拍，不是固定请求周期 |
| update | 有变化才发，同一任务最多一个 in-flight 请求 | 控制信息可合并，网络请求串行推进 |

Worker 端还会把长轮询等待随机化到 `[T/2, T)`，并在状态变化时提前返回。这属于 Worker 对单次请求响应时机的控制，与 Coordinator 何时检查、何时发起下一次请求不是同一层调度。因此不能把 status 简化为「每 Task 每秒一次」，也不能把 info 简化为「每 100ms 一次」。可以确定的是，**通信规模随 Task 数增长，实际请求速率还受状态变化、退避、随机等待和网络往返共同影响。**

### 3.3 循环条数不是任务并发上限

`query.remote-task.max-callback-threads` 之前被设置为共享回调池的并发上限，当前默认值为 `availableProcessors()`，在 EventLoop 模型中决定的是任务被划分到多少条循环，而不是允许同时运行多少个 Task：

~~~text
线程池：N 限制同时执行的回调数
EventLoop：N 决定任务状态所有权被分成多少份
~~~

增加 EventLoop 数量不会改变单个 RemoteTask 的串行执行属性，也不会减少网络请求。在 CPU 已充分利用、任务分布均衡且回调没有长时间阻塞时，继续增加循环数量通常难以提高吞吐；如果 CPU 尚未用满或分片明显不均，增加循环仍可能改善不同 Task 之间的并行度。

新的约束是队头阻塞：一个慢回调会推迟绑定在同一 EventLoop 上的其他任务。`SafeEventLoopGroup` 为任务入口增加异常处理，用 `getCurrentThreadCpuTime()` 记录回调 CPU 时间，并可通过 `task.event-loop-slow-method-threshold` 输出慢方法告警（该配置默认关闭）。PlanFragment、TaskUpdateRequest 等序列化也会在循环上消耗 CPU。**异步 I/O 不占用线程等待，不代表回调没有计算成本；状态访问串行化要求进入循环的工作短小且不可长时间阻塞。**

## 四、结果返回：异步等待与同步处理

结果返回阶段的轮询使用另一组资源：`statement-response-%s` 底层是 cached 池，其上以 BoundedExecutor 限制为 `task.http-response-threads=100`；`statement-timeout-%s` 则是一个独立的定时调度线程池（`task.http-timeout-threads`，默认 3 个线程），专职长轮询的「最长等待」超时计时——结果在 `wait` 内未就绪时到点返回，而不是无限挂起。排队阶段则复用 `DispatchExecutor` 的响应与超时调度资源。

每次等待结果时，协议层 `com.facebook.presto.server.protocol.Query.waitForResults()` 会将「结果就绪」与「最长等待」组合起来：

~~~java
ListenableFuture<?> stateChange = addTimeout(
        getFutureStateChange(), () -> null, wait, timeoutExecutor);
return Futures.transform(
        stateChange,
        ignored -> getNextResultWithRetry(...),
        resultsProcessorExecutor);
~~~

服务端长轮询上界默认 1 秒，客户端如果明确指定 `maxWait`，则取两者中的更小值，也即只允许缩短该等待时间。超时之后同样会继续执行结果构造，因此客户端可能收到零行数据和新的 `nextUri`。

Future 只覆盖「等结果」的过程：拉取 Page、反序列化、组装 `QueryResults` 和响应序列化仍是真实 CPU 工作。单查询的 `waitForResults`、缓存读取和结果生成还通过 `synchronized` 保证 token 顺序；重复 token 返回缓存，乱序 token 被拒绝。这里的串行是协议正确性要求，与 RemoteTask 的线程归属是两种不同的串行化目的。

## 五、执行资源与扩展性边界

### 5.1 执行资源地图

把前几章分散在提交、调度、执行与结果返回各阶段的执行资源汇总起来，得到下面这张地图。每一行对应查询生命周期中的一项职责，第二列是承载它的线程池或事件循环，以及开箱即用的默认约束：

| 职责 | 执行资源与默认约束                                                                                  |
|:---|:-------------------------------------------------------------------------------------------|
| 提交与分发 | `dispatcher-query-%s` cached 线程池；`createQueryInternal` 另有 `nCPU × 2` Bounded 包装            |
| 查询调度 | `query-execution-%s` cached 线程池                                                            |
| 结果返回 | `statement-response-%s` cached 线程池 + Bounded 100 包装；`statement-timeout-%s` 长轮询超时计时，默认 3 线程 |
| 远程任务 | `task-event-loop-%s`，默认 `nCPU` 条                                                           |
| 分发节拍 | `dispatch-executor-%s`，默认 5 线程：分发管理周期任务、排队长轮询超时                                            |
| 查询准入与运行治理 | `InternalResourceGroupManager` refresher，2 线程、1ms 固定间隔刷新                                   |
| 集群规模等待 | `node-monitor-%s` 单线程                                                                      |
| 运行管理 | `query-management-%s`，默认 5 线程；`stage-scheduler` 单线程，等等                                     |

其中，查询准入与运行治理中 1ms 是资源组 refresher 的周期任务间隔，不是所有查询的准入时延保证，也不应与其他管理任务的调度周期混为一谈。cached 池同样不意味着无限承载：`dispatcher-query-%s` 与 `query-execution-%s` 没有设置固定线程上限，但线程数仍会随同时进行的同步计算或阻塞调用增长。异步模型减少等待占线，却不会自动限制规划风暴或 metastore 长时间无响应。

### 5.2 并发模型转移了什么成本

将整条链路放在一起，可以得到一个比「线程数更少」更精确的成本模型：

~~~text
常驻状态 ≈ 活跃 Query / Stage / Task / pending Split / 结果缓冲
同步计算 ≈ 分析规划 + 调度迭代 + 请求与结果序列化
远程通信 ≈ Task 数 ×（状态变化 + 超时重试 + info 拉取 + update）
EventLoop CPU ≈ 各循环上的回调与序列化时间之和
~~~

不同机制优化的是不同成本，而不是共同完成一次所谓的「消灭等待」：

| 成本类型 | 对应机制 | 仍然存在的限制                        |
|:---|:---|:-------------------------------|
| 等待成本 | Future、AsyncResponse | Future、回调和查询状态仍占用内存            |
| 通知成本 | StateMachine Executor | 仍需调度和执行回调，慢 Listener 会消耗对应执行资源 |
| 状态竞争 | EventLoop | 存在队头阻塞，单个 Task 串行              |
| 计算成本 | 分阶段 Executor | CPU 资源有限，cached 池不会消除实际的有效工作量  |
| 任务通信成本 | RemoteTask 三条通道 | 请求量随任务规模增长                     |
| 阶段任务排队与执行并发 | BoundedExecutor | 只约束经过包装器的执行并发；内部队列无界，不等于查询准入   |
| 查询准入与运行资源治理 | Resource Group | 查询排队和配额状态仍占用内存，仍需控制总工作量和排队规模   |

由此可以得出四条扩展性边界：

1. **任务扇出仍是首要约束**。每个活跃 RemoteTask 都持有状态并产生通信，status 与 info 随 Task 数增长。Presto 在 issue [#15453](https://github.com/prestodb/presto/issues/15453) 中明确指出在 meta 内部，当节点达到数百规模后，tasks 是 Coordinator 扩展的主要瓶颈；高 QPS 下 Task update 还可能让 Worker 等不到 Split。
2. **异步模型不消除分析与结果成本**。大型计划、慢 metastore、大量结果序列化仍可能先触及 CPU 或外部服务上限。
3. **无界排队把背压问题转移而非消除**。若准入不约束总工作量，等待只会从线程栈转移到 Future、队列和堆。
4. **单点优化与水平扩展互补**。Disaggregated Coordinator 设计中，Resource Manager 汇总集群视图且不在查询关键路径上，解析、规划与调度仍归属于某个 Coordinator。多 Coordinator 通过分配查询所有权扩展总容量，本文机制的核心关注点在于提高单个 Coordinator 的承载能力，两者不能相互替代。

> **这套异步并发模型压缩的是高扇出下的协调成本，而不是扇出本身；它可以抬高单点天花板，却无法取消水平扩展和资源准入的必要性。**

### 5.3 架构视角：如何评价异步化边界

讨论查询引擎的异步并发模型，不能只看网络接入层是否使用 NIO。NIO 解决的是网络 I/O 的接入与等待方式，网络接入异步并不等于查询执行全流程都由异步方式驱动。SQL 解析、分析、规划、分布式调度、远程任务状态处理和结果返回，仍可能在相当程度上是绑定在一个工作线程上同步处理的；在一些典型相关产品中，这些同步阶段也可能与异步 RPC、Future 接力和 EventLoop 并存。因此，核心不是简单的给系统贴上「同步」或「异步」标签，而是考察**贯穿整个查询生命周期的各个阶段，在多大程度上通过异步交接推进**：哪些等待由 Future 或队列承载，哪些工作仍同步占用线程，哪些状态变更会切换到其他执行资源。单个请求池的线程上限同样只约束该执行资源，不能直接等同于系统的查询并发上限。

以这个标准看，Presto 的特点不是简单使用了多少异步 API，而是将关键等待、状态通知和远程任务协调显式拆成 Future、Executor 与 EventLoop，并通过 BoundedExecutor 约束部分阶段任务的执行并发。Resource Group 位于另一层：它负责查询级准入与运行资源治理，其排队放行只是生命周期中的一个等待环节，而不是与 Future 或 Executor 并列的异步机制。这些机制共同提供了更细粒度的调度控制点，也带来调用栈拆分、通知乱序和额外排队治理的复杂度。评价类似架构时，也应落到这些具体机制及其覆盖范围，而不是笼统评判「同步」与「异步」的高下。与执行向量化这类往往能在基准测试中立即体现性能收益的优化相比，查询生命周期中的异步交接与资源治理更像一项「内功修炼」：需要更长时间的演进和积累、难以用一张性能图讲清楚，也缺少直观的宣传点，却深刻影响系统在高并发、高扇出和突发负载下的扩展性与稳定性。

## 六、延伸讨论：等待成本降低之后的 Virtual Thread

JDK 21 将 Virtual Thread 转为正式特性后，一个自然的问题是：既然阻塞不再必然长期占用平台线程，是否还有必要把查询切成多段 Future 接力？

在未被 pin 住的前提下，Virtual Thread 遇到阻塞等待时会让出载体线程。许多回调链因此可以直观的恢复为同步风格的顺序代码，调用栈更完整，超时、取消与结果汇总也更容易表达。但它降低的是**执行载体成本与异步代码的编排复杂度**，不会消除以下边界：

1. **计算与通信成本仍然存在**。CPU 密集型任务的有效并行度仍受可用 CPU 计算资源限制，Virtual Thread 不会增加系统实际的 CPU 计算能力；规划、优化、序列化以及 status/info/update 请求也不会因此消失。
2. **状态与缓冲成本仍然存在**。等待中的执行流仍关联查询上下文、任务状态、内存缓冲和网络请求。线程更便宜，不代表这些资源也变得更便宜。
3. **共享状态与背压仍需显式设计**。Virtual Thread 不提供任务所有权、状态机和查询准入。若瓶颈是某种特定计算资源、一把锁、一个串行协议、一条 EventLoop 或 metastore 容量，增加执行流只会让更多任务抵达同一瓶颈。

因此，合理方向不是用 Virtual Thread 取代所有阶段边界，而是**用顺序代码简化等待与回调编排，同时保留按阶段划分的执行资源分配与治理、任务所有权和状态机设计**。真正需要约束的是各阶段对 CPU、内存、关键状态与下游容量的并发占用与协调，而不是 Virtual Thread 总数本身。

## 结语：异步推进与资源治理各有明确边界

Presto Coordinator 的异步并发模型设计可以归纳为三种相互配合的机制：

- **等待 Future 化**：将尚未满足的执行条件对象化，通过回调推进后续阶段；
- **通知任务化**：状态变更负责确立状态，Listener 在指定 Executor 上异步执行；
- **状态访问串行化**：RemoteTask 绑定固定 EventLoop，以明确的线程归属简化关键状态操作。

这三种机制的本质，是把原本串在同一条长调用链上的各类成本拆开，让它们各归其位：等待成本由 Future 与 AsyncResponse 承载，通知成本落到 StateMachine 的 Executor，状态竞争由 EventLoop 串行化，计算成本由分阶段 Executor 承接，任务通信成本沿 status/info/update 三条通道各自收敛。拆开之后，每一类成本才第一次拥有独立的观测窗口与治理杠杆，能够按照自身的资源消耗特点分别调优、限流与协调——单点的改进不再牵一发动全身，而是可以叠加成全局的最优承载。

这套设计不是让 Coordinator「没有等待、没有锁、没有上限」，而是让不同成本不再沿一条长调用链无序传导；全局最优因此不是一个抽象的目标，而是一个「每个阶段都能按其资源消耗特点被单独治理」的可执行的结构。

---

**源码与资料基线**：PrestoDB 0.300 对应主线提交 `2dc4efc498212adc69cfb80a9f4f37f7a3dcd16e`（2026-11-23）。本文涉及到的核心实现包括 `DispatchExecutor`、`LocalDispatchQueryFactory`、`SqlQueryExecution`、`StateMachine`、`HttpRemoteTaskWithEventLoop`、`ContinuousTaskStatusFetcherWithEventLoop`、`TaskInfoFetcherWithEventLoop` 与 `SafeEventLoopGroup`；RemoteTask 演进见 [PR #24288](https://github.com/prestodb/presto/pull/24288) 与 [PR #26697](https://github.com/prestodb/presto/pull/26697)，协调器扩展瓶颈见 [issue #15453](https://github.com/prestodb/presto/issues/15453)，多 Coordinator 架构见 Presto 官方 [Disaggregated Coordinator](https://prestodb.io/?p=753) 文档。


---

## 欢迎交流

本文基于作者当前的理解与实践经验整理而成，难免存在疏漏或值得进一步探讨之处。

如果您对文中的观点有不同看法，发现任何问题，或有相关实践经验，欢迎通过 [GitHub Issue](https://github.com/hantangwangd/hantangwangd.github.io/issues/new) 与作者交流讨论。

期待与更多同行围绕数据基础设施相关技术展开交流，分享实践经验，共同学习、共同进步。
