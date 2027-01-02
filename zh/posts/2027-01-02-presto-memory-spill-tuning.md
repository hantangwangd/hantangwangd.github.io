# Presto 查询引擎内核详解：内存与 Spill 调参实战

#### 一次使用 128GiB 堆跑通 TPC-DS SF1000 全量测试的内存与 spill 调参全过程

> **摘要**：这是《Presto 查询引擎内核详解》系列的工程实践篇。前两篇——《[集群资源管理机制解析](https://hantangwangd.github.io/zh/posts/2026-07-24-resource-management-mechanisms.html)》《[Spill-to-Disk 执行](https://hantangwangd.github.io/zh/posts/2026-08-27-spill-to-disk-execution.html)》——回答的是"Presto 如何管理内存"和"内存不足时查询如何靠 spill 继续执行"；本文接下去回答第三个问题：**如何理解和配置这套机制**。借一次"2 个 worker、合计 128GiB 堆跑通 TPC-DS SF1000（≈1TB）"的极端资源受限调优，把三层内存账本、三条内存上限、以及 spill 的触发闭环逐个参数地走一遍，并给出这次压测实际使用的配置值：每个参数解决什么症状、机制如何响应、为什么取这个值、取错会怎样。

---

## 引言

前两篇详细讲述了 Presto 内存管理的内核机制——账本怎么记、内存不足时压力如何一步步变成算子溢写。这一篇不再重复原理，而是把同一套机制放进一个真实的极端场景里，回答它面向工程的那一面：**在资源受限的环境下，如何通过一组参数组合，让复杂查询稳定地跑完**。

场景：**基于 Presto 0.300，2 个 worker、合计 128GiB JVM 堆（每 worker 64GiB），跑 SF1000 全量 105 条查询（包含变体）**，内存:数据 ≈ 1:8。结果：105 条全部成功，0 查询失败、0 task 重试、0 节点重启，约 2.5 小时跑完；代价是堆长期贴 98~99%、每 worker 10~12 次 Full GC、全程 spill 446.6GB（Q67 42.5GB、Q78 404GB 触发，其余 103 条零 spill）。

先定义"跑通"的判定标准——不是"最终成功跑下来了"，而是三个零同时成立：0 失败是底线；0 task 重试意味着没有靠重跑把失败藏在统计里；0 节点重启说明堆始终没被顶穿、没触发 JVM OOM。下文的所有调参决策，都围绕一个目标展开：如何在这三个维度上始终保持为零。

本文涉及的全部参数、默认值及行为，均以 Presto 0.300 为准；其中 `experimental.*` 系列参数可能跨版本差异较大，若要在其他版本套用本文取值，需先核对对应版本的默认值与语义。

---

## 一、先建立整体坐标：账本、上限与泄压阀

调参之前，先把要调的对象摆清楚。Presto 的内存管理由三样东西构成。

**第一样是账本。** Worker 内存按 Query → Task → Pipeline → Driver → Operator 五级、按三种类型记账（机制细节见《[集群资源管理机制解析](https://hantangwangd.github.io/zh/posts/2026-07-24-resource-management-mechanisms.html)》）：

| 账本 | 记什么                                         | 性质             |
|:---|:--------------------------------------------|:---------------|
| **user memory** | 算子处理输入数据本身占用的内存（不可外置的算子中间状态，及已读入内存的 page 等） | 硬占用，不可回收       |
| **system memory** | Buffer / Exchange 等数据交换缓冲                   | 硬占用，不可回收       |
| **revocable memory** | 可外置的中间状态：join build 表、聚合哈希表、排序缓冲            | 软占用，可被 spill 并撤销 |

三类内存**独立记账，但约束方式不同**：user 有独立上限，system 与 user 共享 total 上限，revocable 则有独立配额、并能通过 Memory Revocation 主动回收——这一点贯穿全文，也是最容易混淆的地方（详见决策点 3）。

**第二样是上限（kill 线）。** 内存越界就直接 kill 掉整个查询——user 超限、user+system 超限、revocable 超限，是三条不同口径的 kill 线。

**第三样是泄压阀。** 当内存压力出现时，把 revocable 内存里维护的可外置的部分落盘、释放。这里要做一个贯穿全文的区分，它是理解整套机制的关键：

- **Memory Revocation** 是**管理层**的动作——`MemoryRevokingScheduler` 根据账本水位，决定"现在要不要回收、回收谁的"；它发出的只是回收请求（`requestMemoryRevoking`），本身不碰磁盘。
- **Spill** 是**执行层**的动作——算子收到回收请求后，自己决定"把哪部分中间状态外置、怎么外置"，真正落盘的是它。

一句话：**Revocation 决定"该不该、该谁"，Spill 决定"怎么落"。** 前者是全局的内存调度，后者是算子的 external-memory 算法。二者解耦，正是这套机制能扩展、能兜底的基础。

于是调参的全部工作，收敛成一句话：**调"闸门"的位置——决定哪些内存硬卡、哪些可溢、溢写在什么水位触发、触发后往哪流。** 下面五个决策点，就是按这个顺序依次确认并设置闸门。

---

## 二、五个调参决策点

五个决策点按"从外到内"的顺序排列：先圈额度、再卡硬占用、再定触发线与软配额、再配通道、最后补配套——这也是实际调参时该走一遍的顺序。

### 决策点 1：圈出 Presto 真正能用的堆（-Xmx / headroom）

**症状**：不知道"可分配内存"的真实边界在哪，账本和 JVM 各说各话。

**参数**：`-Xmx`（每 worker 64GiB）、`-Xms` 与 `-Xmx` 对齐、`memory.heap-headroom-per-node`（默认 `JVM max memory * 0.3`，本场景压到 `0.15`）。

**机制**：Presto 不会把整个堆都交给查询记账，而是预留 headroom。Headroom 主要为 Presto 未追踪的堆内分配预留空间，避免 MemoryPool 账本尚未达到上限时，JVM Heap 已经因为其他堆内分配而耗尽。

```
      -Xmx 64GiB
├───────────────────────────────────────────┤
│        Presto 内存池（可记账、可分配）      │
│  user / system / revocable 三层账本        │
├───────────────────────────────────────────┤
│  heap headroom（JVM 内部 + 未追踪分配）     │
├───────────────────────────────────────────┤
```

这里要分清三个视角的"水位"：**JVM 堆使用率**（98~99%）是整个堆的视角，包含 headroom 和未追踪分配；**MemoryPool 记账水位**是 Presto 的视角，只记它管理的那三类内存；**headroom** 是两者之间的缓冲。

**本场景取值**：每 worker 64GiB，headroom 从默认 30%（约 19GiB）**主动压到 15%（9.6GB）**。这一步是整个调参里最有"取舍"意味的一刀：默认 30% 时，Presto 可记账只有约 44.8GB，对 SF1000 的重查询太紧；压到 15% 后，可记账涨到约 54.4GB，代价是未追踪分配的缓冲变小——更贴悬崖。这背后是一条硬约束：**headroom 决定 Worker 可供 Presto 记账的内存预算（本例约 54.4GB），`query.max-total-memory-per-node` 则决定单个 Query 的 user+system 上限（本例 54GB）**——两者共同约束内存使用，但不在同一层次：headroom 定的是"池子多大"，query 限额定的是"每个查询最多拿多少"。本例两者数值接近，是串行压测下的巧合，并非同一回事。

### 决策点 2：卡住不能溢的硬占用（max-memory）

**症状**：user / system 内存不可回收，一旦失控只能 kill 查询，所以必须硬卡。

**参数**：`query.max-memory` / `query.max-memory-per-node`。

**机制**：MemoryPool 是"资源许可"管理器而非分配器（细节见《[集群资源管理机制解析](https://hantangwangd.github.io/zh/posts/2026-07-24-resource-management-mechanisms.html)》）——算子"先用后记"，池的预留超限就返回 blocked future，把后续内存申请挂起。所以这个参数控制的不是"能用多少内存"，而是"**从哪一刻开始阻塞**"。注意默认值只有堆的 10%（64GiB 堆下仅 6.4GiB），对 SF1000 的重查询来说远远不够——这正是需要主动上调的地方。

**本场景取值**：`query.max-memory-per-node = 44GB`（堆的 70%）。把 user 硬占用卡在一个既不顶穿堆、又不误伤轻查询的范围，让 103 条轻查询舒舒服服待在堆内。

### 决策点 3：定触发线与软配额（total / revocable / 水位）

**症状**：这是最关键的一刀——spill 该在什么水位触发，且必须**先于任何一条 kill 线**被碰到。

**参数**：`query.max-total-memory(-per-node)`（user+system 上限）、`experimental.max-revocable-memory-per-node`（revocable 上限，默认 16GiB）、`experimental.memory-revoking-threshold`（池水位阈值，默认 0.9）。

**机制**：先说三条不同口径的 kill 线，再说 spill 的触发线，别把两者混为一谈：

三条 **kill 线**（超了就 kill 查询）：

- user 内存超 `query.max-memory(-per-node)` → kill；
- user + system 超 `query.max-total-memory(-per-node)` → kill；
- revocable 超 `experimental.max-revocable-memory-per-node` → 报 `Exceeded revocable memory limit`，**是 kill 查询，不是写盘**。

两条 **spill 触发线**（触发回收、写盘）：

- **池级（主）**：worker 内存池使用率达到 `experimental.memory-revoking-threshold`（默认 0.9）→ 回收池内 revocable 内存；
- **查询级（可选）**：`experimental.query-limit-spill-enabled=true` 时，查询 user+system+revocable 超 total 限额 → 也触发该查询的 spill。

最后这条"revocable 超限 = kill"是整个机制里最反直觉、也最需要记住的地方。于是目标函数清晰了：**让 spill 触发线永远先于任何一条 kill 线**。

把触发之后的链路顺带走一遍：scheduler 本身不写盘，只做判断"要不要回收、选谁"；它发 `requestMemoryRevoking()`，由 Driver 被唤醒后驱动算子 `startMemoryRevoke()` 真正落盘、释放 revocable 预留，池的可用内存回升，之前因内存不足而 blocked 的算子随之解阻塞、继续执行。为什么不能由 scheduler 直接调算子？因为此刻算子可能正因内存不足而 blocked——若只依赖正常调度，就会陷入"被 blocked 无法运行 → 无法 spill → 无法释放内存 → 他人继续 blocked"的死锁。所以 revoking request 会主动打破 Driver 的阻塞态，把它重新推回可调度路径，专门执行这一次 spill。（源码级细节见《[Spill-to-Disk 执行](https://hantangwangd.github.io/zh/posts/2026-08-27-spill-to-disk-execution.html)》。）

**本场景取值**：`query.max-total-memory-per-node = 54GB`（堆的 85%）；`experimental.max-revocable-memory-per-node = 60GB`（从默认 16GB 大幅上调）；集群级 `query.max-memory = 88GB`、`query.max-total-memory = 108GB`（各为 per-node 值的 2 倍，因为只有 2 个 worker）。

这里有两个值得单独点出的取值逻辑：

**其一，revocable 配额（60GB）开得比内存池容量（54.4GB）还大。** 这听起来矛盾，其实不然：60GB 是**单个 Query 的 revocable 上限**，不是 Worker 实际能同时容纳的量——后者由 54.4GB 的内存池决定。把它开到池容量之上，是为了**让"revocable 超限被 kill"这条 kill 线永远排在水位触发 spill 之后**：实际回收在内存池达到 90% 水位（约 49GB）时会提前发生，revocable 配额只是最后一道保险，保证算子不会因为"还没溢写就被 revocable 超限 kill 掉"。

**其二，集群级限额必须同步上调。** `query.max-memory` 默认只有 20GB，是全集群 user 内存的总上限。若不调它，大查询会**在单个 worker 还没到 per-node 限额、更没机会 spill 之前**，就撞上这个 20GB 的集群总闸被 kill。88GB / 108GB 是让集群级限额与 per-node 限额对齐的必然结果。

而为什么是 103 条零 spill、只有 2 条触发？因为 TPC-DS 的资源分布极度长尾：绝大多数查询的中间状态在 128GiB 预算内就装得下，从头到尾够不到任何触发线；只有 Q67、Q78 这类重 join 的中间结果击穿了额度（Q78 的 join 中间结果估算 5.67TB，是预算的几十倍）。这反过来证明闸门设对了：没有低到让轻查询"冤枉"落盘，也没有高到让重查询"侥幸"失败。

### 决策点 4：配溢写的物理通道（spill 开关 / 路径 / 上限 / 压缩 / 并发）

**症状**：spill 把内存压力转移成磁盘吞吐，通道配不好，兜底时 IO 打满、或把盘吃光反噬系统。

**参数**：`experimental.spill-enabled=true`、`experimental.spiller-spill-path`（本地 NVMe，无默认值、必须显式指定）、`experimental.max-spill-per-node` / `experimental.query-max-spill-per-node`（默认各 100GiB）、`experimental.spill-compression-enabled`（默认 true）、`experimental.spiller-threads`（默认 4）。

**机制**：spill 是 per-node 本地落盘，且是**增量、可重复**的：算子构建中间状态 → 撞上回收请求 → spill 一部分、释放预留 → 继续构建 → 再次被回收、再次 spill，循环往复。所以**累计溢写量可以远大于任一时刻的内存快照**——Q78 落 404GB、远超 128GiB 堆，就是这个原因。溢写完成后由 operator-specific 的 external-memory 算法消化：join 走分区外置、聚合转有序中间表示后 re-aggregate、排序退化为外部归并。

这里还要分清一个统计口径：**446.6GB 是累计溢写量，不是磁盘上同时占用的空间**。spill 数据会被流式读回并合并，落盘与读回是交替推进的，因此磁盘上的峰值占用通常远小于累计写入量——"累计写多少"和"盘上同时占多少"是两个口径。

**本场景取值**：路径指到独立 NVMe（`/mnt/nvme*`，不与 JVM、日志同盘），`max-spill-per-node` 与 `query-max-spill-per-node` 各从默认 100GB 上调到 200GB——Q78 单条就累积落盘 404GB，虽然这是累积值而非峰值，但在实际运行中默认的 100GB 闸门会被突破而导致查询失败。压缩与溢写并发度保持默认：`spill-compression-enabled=true` 用压缩换磁盘容量与 IO 预算，代价是溢写/读回时多耗 CPU；`spiller-threads=4` 控制溢写与读回的并发线程数，串行压测下默认值已够用。

### 决策点 5：贴悬崖运行的配套（GC / reserved pool）

**症状**：堆长期 98~99% 还不能 OOM，需要最后两个配套。

**参数**：GC 选型、`experimental.reserved-pool-enabled=false`。

**机制**：大堆高水位下要"少 Full GC、停顿可控"（本场景 JDK 17，明确指定 G1GC，这里需要留意的是 join build 表这类大块分配走 humongous 路径反而可能会加剧 Full GC）。reserved pool 的问题则更加关键：它并不是 JVM 堆之外多出来的内存，而是**从 Presto 可记账预算里划走的一块**，大小为 `query.max-total-memory-per-node`——本场景就是 **54GB**。而节点可记账总预算总共才 54.4GB，预留池一开就划走 54GB，剩下的 general pool 只剩不到 1GB，所有普通查询都会被挤进这近乎为零的内存里、被迫疯狂 spill。

**本场景取值**：关掉 reserved pool，把额度全交 general pool，靠 spill 而非预留做安全网。但关掉预留池不等于可以不再考虑内存耗尽——还需结合 `query.low-memory-killer.policy` 一起评估，保证内存真被打满时系统仍能通过 OOM Killer 取得执行进展。2.5 小时里每 worker 10~12 次 Full GC，就是这个配置下"贴悬崖运行"要付出的代价。

### 一张真实配置清单

五个决策点收敛成这张压测实际使用的配置（内存与 spill 相关项）：

```
# config.properties（每 worker，内存与 spill 相关）
memory.heap-headroom-per-node=9.6GB                    # 堆的 15%，主动压低于默认 30%
query.max-memory-per-node=44GB                         # 堆的 70%（默认仅 10%）
query.max-total-memory-per-node=54GB                   # 堆的 85%，须 > max-memory-per-node
query.max-memory=88GB                                  # 集群级，44GB × 2 worker（默认仅 20GB）
query.max-total-memory=108GB                           # 集群级，54GB × 2 worker
experimental.max-revocable-memory-per-node=60GB        # 大于内存池(54.4GB)，纯兜底（默认 16GB）
experimental.reserved-pool-enabled=false               # 关预留池，避免掏空 general pool
experimental.spill-enabled=true                        # 打开 spill
experimental.spiller-spill-path=/mnt/nvme*/presto/*/spill   # 独立 NVMe，不与 JVM/日志同盘
experimental.spill-compression-enabled=true            # 压缩换磁盘容量（默认值）
experimental.spiller-threads=4                         # 溢写并发线程数（默认值）
experimental.max-spill-per-node=200GB                  # 单节点溢写上限（默认 100GB）
experimental.query-max-spill-per-node=200GB            # 单查询溢写上限（默认 100GB）
```

把这张表连起来看，就是一套自洽的约束关系：**headroom（15%）圈出 Worker 的可记账预算（约 54.4GB），`query.max-total-memory-per-node`（54GB）卡住单个 Query 的 user+system 上限**——一个定池子、一个定单个查询的额度，两者共同把账本约束在物理堆之内；**revocable 配额（60GB）是单个 Query 的 revocable 上限、而非池子能同时容纳的量**，实际回收在池水位（0.9）处提前发生，保证"revocable 超限被 kill"永远排在 spill 之后；**集群级限额 = per-node 限额 × worker 数**，保证总闸不抢在单节点闸门之前 kill 掉查询。三个关系理顺了，剩下的就只是把触发线压在 kill 线之前这一条工程动作。

---

## 三、串起来：两个最典型查询的完整故事

五个决策点摆完闸门，把它们串成两条线：一条是 Q78——溢写最典型的一个，把 404GB 中间结果一趟趟推到盘上；另一条是 Q67——全场头号长尾，它的解药不在本文的闸门里，而在 Native 的计算优化里。前者是本文主线（内存弹性执行）最有说服力的注脚，后者则牵出下一层问题。

### Q78：溢写的典型——404GB 是怎么一趟趟落盘的

1. **估算阶段**：优化器估出 join 中间结果 5.67TB，远超 128GiB。这个数字是**估算值**，不是要一次性物化的对象——Presto 不做 pre-scheduling 静态预留，查询照常启动（决策点 1 圈出的额度只管"执行期"，不管"估算期"）；
2. **build 阶段**：`HashBuilderOperator` 建 build 表，由于开启了 spill 机制，因此使用内存时向 revocable 账本预留；随输入增长，worker 内存池水位（约 54.4GB）逼近 0.9 的触发阈值（决策点 3）；
3. **触发 spill**：scheduler 选中 revocable 大户，Driver 被唤醒，算子把 build 表分批外置到 NVMe（决策点 4 的通道），释放 revocable 预留；
4. **循环**：继续 build → 再撞线 → 再 spill，累计 404GB——正是决策点 4 说的"增量溢写"，每次只落一批、落完即释放 revocable；
5. **消化**：probe 阶段逐分区读回 spill 数据完成 join，全程堆不越界、查询不失败；这几个决策点共同保证这 404GB 往返期间堆没被顶穿。

为什么 128GiB 能处理 5.67TB 的中间结果？答案就在第 2~4 步的循环里：**5.67TB 是全程累计的中间数据量，而任一时刻驻留内存的只是被 revocable 配额、query.max-total-memory-per-node 及 general pool 共同卡住的一小批**，其余都被增量地推到了盘上、又在 probe 阶段被增量地读回来。内存管的是"瞬时"，磁盘扛的是"累计"。

这条线没有一步碰运气：每个阶段踩中的，都是前面对应决策点摆好的闸门。值得一提的还有第一步——Presto 的运行时反馈式内存管理（详见《[集群资源管理机制解析](https://hantangwangd.github.io/zh/posts/2026-07-24-resource-management-mechanisms.html)》）与 Spark 的 pre-scheduling 静态预留正相反：它不在启动前判断"这查询装不装得下"，而是让查询先跑起来，跑的过程中靠账本与泄压阀动态兜底。这正是"128GiB 敢跑 5.67TB 中间结果的 join"的底气来源。

### Q67：首要长尾——物化窗口，还是流式 Top-N

Q67 是全场时间的首要长尾，也是本文主线里第二个触发 spill 的查询（42.5GB，仅次于 Q78 的 404GB）。它的形态是一类典型的窗口查询：`rank() over (partition by ...)` 再取 `rk <= 100`，即「每组取 Top-N」。

先说它在本文主线里的表现：Java Worker 的 `WindowOperator` 要物化整个窗口、逐行算 rank 再过滤，窗口物化占用的中间状态超出内存预算，于是触发 42.5GB spill；冷跑单条 1168.8s（约 19.5 分钟），是全场的首要长尾。也就是说，Q67 的问题本质不是"会不会执行失败"——它没执行失败，靠 spill 扛了下来——而是"太慢"：物化整个窗口既吃内存、又吃时间。

真正能把它降下来的是一条已经在 Presto C++ Worker 中支持了的计算优化，这属于**另一层的问题**：本文讲的内存弹性执行，解决的是"资源不够时查询会不会挂"；Native C++ Worker 中则通过 TopNRanking 优化（参见 PR prestodb/presto#24138，`optimizer.optimize-top-n-rank=true`）把 `rk <= 100` 下推进窗口算子、转成流式 Top-N，不必物化整个窗口，时间与资源能够一并省下。该 PR 是由作者本人深度参与 review 并 approval；当前 Java worker 尚未应用这套优化，若后续有时间，我打算把它也移植到 Java worker。

一句话收束这两个典型：**Q78 是"内存不够"的典型，靠本文这套闸门扛了下来；Q67 是"算得太慢"的典型，闸门只能保它不挂，真正提速要引入新的优化规则**——前者是本文主线，后者是抬天花板的另一个话题。

---

## 四、反例：闸门摆错会怎样

理解了正解，再回头看几个典型反例，能更清楚地看到每条闸门各自兜住的是什么。

**反例 1：headroom 留大（回到默认 30%）。** 在单节点上，若 headroom 保留默认 19GiB，Presto 可记账只剩 44.8GB，`max-total-memory-per-node` 也压不到 54GB。**现象**：重查询的 user+system 更早撞上 total 限额，或更早触发 spill、变慢。**定位**：额度被 headroom 白白占掉（决策点 1）。**正解**：在保证 JVM 不 OOM 的前提下，headroom 能压多低、查询就能分多少。

**反例 2：revocable 配额设太小。** 把 `max-revocable-memory-per-node` 留在默认 16GB 甚至更小，重 join 的 build 侧还没被池水位逼去 spill，就先撞上了 revocable 配额。**现象**：不是慢，而是直接报 `Exceeded revocable memory limit` 被 kill。**定位**：revocable 超限 = kill，不是写盘（决策点 3）。**正解**：给足 revocable 配额，让它成为纯兜底、而不是提前触发的 kill 线。

**反例 3：集群级限额没调。** 只调了 per-node 限额，忘了 `query.max-memory` 还停在默认 20GB。**现象**：大查询在单个 worker 远未到 44GB per-node 限额、也远未触发 spill 时，就被 20GB 的集群总闸 kill 掉。**定位**：总闸抢在单节点闸门之前将整个 query kill 掉（决策点 3）。**正解**：集群级限额与 per-node 限额按 worker 数对齐（88GB / 108GB）。

**反例 4：没关 reserved pool。** 2 worker 场景下保留 reserved pool，等于为单个大查询预留 54GB——几乎等于整个可记账内存（54.4GB）。**现象**：本不该溢写的轻查询也被挤进近乎为零的内存、开始疯狂落盘。**定位**：预留与 general pool 的此消彼长（决策点 5）。**正解**：在资源受限的串行大查询场景下的性能测试中关掉预留池。

四个反例合起来是一句话：**每条闸门都对应一种"摆错"的失败模式**——headroom 错位是额度被浪费，revocable 错位是查询被 kill，集群级错位是总闸抢跑，reserved pool 错位是轻查询被误伤。

---

## 五、举一反三：一套可复用的调优方法论

把"本场景怎么调"抽象成"各种情况下怎么调"，才是这次实践真正的产出。先把方法立住，一条分析链贯穿始终：

> **运行现象 → 指标观察 → 内核机制定位 → 参数调整 → 结果验证**

不是看到报错就改参数，而是先定位"是哪条线被碰了"。同样是"查询失败"，报 `Exceeded revocable memory limit` 和报总内存超限，是两个相反的方向：前者要"放"（给足 revocable 配额），后者要"调 total"——spill 只能释放 revocable，动不了 user+system 这条硬线。认错症状、拧错方向，比不调还糟。

落到一张决策表：

| 现象 | 先看什么 | 大概率动哪个参数 | 机制依据 |
|:---|:---|:---|:---|
| 查询报 `Exceeded revocable memory limit` | revocable 用量 vs 配额 | 调大 `max-revocable-memory-per-node` | revocable 超限 = kill，非溢写（决策点 3） |
| 查询报总内存超限被 kill | user+system 用量 | 调大 `max-total-memory`（spill 只释放 revocable，动不了这条硬线） | 硬 kill 线（决策点 2/3） |
| 大查询在远未触 per-node 限额时被 kill | 集群级限额 | 同步上调 `query.max-memory` / `query.max-total-memory` | 总闸抢跑（决策点 3） |
| JVM OOM / 节点重启 | headroom 是否被吃穿 | 调大 headroom，或调小 total | 账本与 JVM 的边界（决策点 1） |
| 频繁 Full GC、查询慢 | 堆水位 | 堆大小、GC 选型，或放开 spill 让重查询落盘而非硬扛 | 贴悬崖运行的代价（决策点 5） |
| spill 吃满磁盘 / IO 打满 | spill 用量与吞吐 | spill 上限、压缩、路径、并发 | 泄压阀的物理通道（决策点 4） |
| 想提高并发 / 多查询共存 | 池水位与预留 | 关 reserved pool，收紧 per-query 配额 | general pool 与预留（决策点 5） |

调参时该盯的指标清单：revocable 用量与配额（看 revocable kill 线还剩多远）、spill 字节数与溢写吞吐（看泄压阀开多大）、Full GC 次数（看堆贴得多满）、pool blocked 状态（blocked 说明触发线已碰、spill 泄压没跟上、池被打满）。参数是"因"，这些指标是"果"——盯着果去调因，比背参数表可靠得多。

最后要强调适用范围：**前面的这套取值是本场景（2 worker、128GiB、单查询串行跑 SF1000）的产物，不是放之四海皆准的配置**。换集群规模、换并发模型、换工作负载，闸门的具体位置都要重新算——但"先看清账本、再摆对闸门、让触发线压过 kill 线"的判断逻辑不变。

---

## 结语

这篇文章想留下的不是「Presto 能在 128 GiB 下跑 TPC-DS SF1000」，而是一套关于内存和 Spill 的可复用的调参思维方法：**先看清账本（谁能溢、谁不能溢），再摆对闸门（触发线压过 kill 线），最后配好通道（溢写与配套）**。

配合之前的两篇文章——《[集群资源管理机制解析](https://hantangwangd.github.io/zh/posts/2026-07-24-resource-management-mechanisms.html)》讲账本与阻塞模型，《[Spill-to-Disk 执行](https://hantangwangd.github.io/zh/posts/2026-08-27-spill-to-disk-execution.html)》讲内存压力如何一步步变成溢写——这篇文章把这条链路接到最后一步：落到实例和参数上。

总结起来，只有一句话：下次再遇内存问题，先别急着加内存，先去看账本水位、触发线位置和溢写吞吐——多数时候，问题的答案不在"给多少"，而在"闸门摆在哪"。


---

## 欢迎交流

本文基于作者当前的理解与实践经验整理而成，难免存在疏漏或值得进一步探讨之处。

如果您对文中的观点有不同看法，发现任何问题，或有相关实践经验，欢迎通过 [GitHub Issue](https://github.com/hantangwangd/hantangwangd.github.io/issues/new) 与作者交流讨论。

期待与更多同行围绕数据基础设施相关技术展开交流，分享实践经验，共同学习、共同进步。
