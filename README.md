# Hi, I'm Dong Wang 👋

PrestoDB Committer | Presto-Iceberg Code Owner | Apache Iceberg Contributor

My work focuses on distributed query engines and lakehouse architectures, with a growing interest in AI data infrastructure.

This site shares my insights and deep dives into the architecture and implementation of modern data systems, including ongoing deep-dive series on query engine internals, lakehouse architectures, and distributed execution.

---

## Articles & Perspectives

- **[能力联邦：Presto的一种可能演进方向](./zh/posts/2026-07-08-capability-federation.md)** — *Ability Federation: A Potential Evolution Path for Presto*

- **[Presto 0.297 Release 解读：从查询引擎到下一代 Lakehouse 执行层](./zh/posts/2026-04-15-release0.297-deep-dive.md)** — *Presto 0.297 Release Deep Dive: From Query Engine to Next-Generation Lakehouse Execution Layer*

- **[Presto vs Spark：执行范式差异如何决定响应速度与数据规模上限](./zh/posts/2026-07-23-presto-spark-paradigm-comparison.md)** — *Presto vs. Spark: How Execution Paradigm Divergence Determines Responsiveness and Scalability Ceilings*

## Presto Query Engine Kernel Deep Dive

- **[Presto 查询引擎内核详解：整体架构与查询执行流程](./zh/posts/2026-08-04-whole-architecture-and-query-execution-flow.md)** — *Presto Query Engine Kernel Deep Dive: Overall Architecture and Query Execution Flow*

- **[Presto 查询引擎内核详解：分布式规划机制](./zh/posts/2026-08-10-distributed-planning-mechanism.md)** — *Presto Query Engine Kernel Deep Dive: Distributed Planning Mechanism*

- **[Presto 查询引擎内核详解：集群资源管理机制解析](./zh/posts/2026-07-24-resource-management-mechanisms.md)** — *Presto Query Engine Kernel Deep Dive: An Analysis of Cluster Resource Management Mechanisms*

- **[Presto 查询引擎内核详解：AddLocalExchanges——基于数据流属性约束的本地执行规划](./zh/posts/2026-07-27-add-local-exchanges.md)** — *Presto Query Engine Kernel Deep Dive: AddLocalExchanges — Local Execution Planning Through Dataflow Property Enforcement*

- **[Presto 查询引擎内核详解：Worker 本地执行模型——从物理计划到可调度执行单元](./zh/posts/2026-07-28-worker-local-execution-model.md)** — *Presto Query Engine Kernel Deep Dive: Worker Local Execution Model — From Physical Plans to Schedulable Execution Units*

- **[Presto 查询引擎内核详解：SQL Analyzer 语义分析机制——从 AST 到 Analysis](./zh/posts/2026-07-30-analyzer-from-ast-to-analysis.md)** — *Presto Query Engine Kernel Deep Dive: SQL Analyzer — From AST to Analysis*

- **[Presto 查询引擎内核详解：基于多级反馈队列思想的 Worker 调度模型](./zh/posts/2026-08-02-worker-scheduling-model-based-on-mlfq.md)** — *Presto Query Engine Kernel Deep Dive: Worker Scheduling Model Based on Multi-Level Feedback Queue Principles*

- **[Presto 查询引擎内核详解：Spill-to-Disk 执行](./zh/posts/2026-08-27-spill-to-disk-execution.md)** — *Presto Query Engine Kernel Deep Dive: Spill-to-Disk Execution*

- **[Presto 查询引擎内核详解：AddExchanges——基于物理属性的全局数据分布规划](./zh/posts/2026-08-28-add-exchanges.md)** — *Presto Query Engine Kernel Deep Dive: AddExchanges — Global Data Distribution Planning Based on Physical Properties*

- **[Presto 查询引擎内核详解：分布式调度模型](./zh/posts/2026-09-05-sql-query-scheduler.md)** — *Presto Query Engine Kernel Deep Dive: Understanding the Distributed Query Scheduling*

- **[Presto 查询引擎内核详解：RemoteTask——Coordinator 如何驱动分布式查询执行](./zh/posts/2026-09-19-remote-task.md)** — *Presto Query Engine Kernel Deep Dive: How the Coordinator Drives Distributed Execution*

- **[Presto 查询引擎内核详解：优化器体系与 CBO 框架](./zh/posts/2026-09-24-cbo-framework.md)** — *Presto Query Engine Kernel Deep Dive: Optimizer Architecture and the CBO Framework*

- **[Presto 查询引擎内核详解：Iceberg Connector 基于分区值元数据的聚合优化](./zh/posts/2026-11-01-iceberg-partition-based-metadata-optimizer.md)** — *Presto Query Engine Kernel Deep Dive: Partition-Based Aggregation Optimization in the Iceberg Connector*

- **[Presto 查询引擎内核详解：Iceberg Connector 基于文件统计信息的聚合下推](./zh/posts/2026-12-05-iceberg-file-statistics-based-aggregation-pushdown.md)** — *Presto Query Engine Kernel Deep Dive: File Statistics-Based Aggregation Pushdown in the Iceberg Connector*

- **[Presto 查询引擎内核详解：Coordinator 的异步并发模型](./zh/posts/2026-12-25-presto-coordinator-concurrency-model.md)** — *Presto Query Engine Kernel Deep Dive: The Coordinator's Asynchronous Concurrency Model*

- **[Presto 查询引擎内核详解：内存与 Spill 调参实战](./zh/posts/2027-01-02-presto-memory-spill-tuning.md)** — *Presto Query Engine Kernel Deep Dive: Memory and Spill Tuning in Extremely Resource-Constrained Environments*

---

## License

Unless otherwise noted, all articles on this site are licensed under
the [Creative Commons Attribution 4.0 International License](https://creativecommons.org/licenses/by/4.0/).