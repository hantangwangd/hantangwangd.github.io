# Presto 查询引擎内核详解：Iceberg Connector 基于文件统计信息的聚合下推

#### 将 Aggregation 折叠为常量：IcebergAggregationOptimizer 如何用 manifest 文件统计下推 min/max/count

> **摘要**：Iceberg manifest 为每个数据文件记录了 `record_count`、`value_counts`、`null_value_counts` 与列级上下界。本文记录作者本人提交合并的 PR [prestodb/presto#27085](https://github.com/prestodb/presto/pull/27085)：一个新增的优化器 `IcebergAggregationOptimizer`，其在逻辑优化阶段遍历当前快照的 `FileScanTask`，借助 Iceberg `AggregateEvaluator` 直接归约文件统计，把无 group-by 的 min/max/count 整体折叠成 `Project → Values` 单行常量。优化重点不在“少扫一些文件”，而在另一种执行模型：**聚合只依赖文件级统计信息，不再依赖行数据；执行期不再读取数据文件，也不再存在 Aggregation 与 partial/final Exchange。** 这种改写必须以统计信息的完整、精确、新鲜和可比较为前提，任何一项无法确保，都必须回退到原始计划。

---

## 引言

对于 `select count(*), min(a), max(a) from t` 这类的聚合查询，常规执行路径是扫描目标列、在各 Worker 上做 partial aggregation，再汇聚计算 final result。然而，Iceberg 在写入路径中已经为每个数据文件保存了行数、NULL 数和列级上下界。这样的话，既然全局 count/min/max 都能由文件级统计信息归约得到，就没有理由再为这三类聚合读取全部数据行。

这与上一篇《Iceberg Connector 基于分区值元数据的聚合优化》共享同一个出发点——**用可信元数据代替数据扫描**——但两者利用的代数性质不同。分区值优化枚举取值集合，因此可以回答 min/max/distinct，并要求相关列是 identity 分区列；文件级统计会记录行数与极值，因此天然补上 count，且不要求聚合列参与分区。代价也随之改变：identity 分区值的语义由写入路径直接保证，文件统计却可能缺失、被截断，或因行级删除而偏离于真实数据。

所以，这个 PR 的核心并不是简单复用 Iceberg 的 `AggregateEvaluator`，而是建立一条完整的等价改写链：**先证明计划语义可以被文件统计完整覆盖，再在 Coordinator 的逻辑优化阶段完成归约，最后把结果无损地折叠为 Presto 常量。**

---

## 一、优化本质：把行级聚合变成文件级归约

### 1.1 三类聚合都能按文件分解

设当前查询经过快照选择与过滤后，命中数据文件集合 `F`。三类全局聚合可以直接写成：

| 聚合 | 文件级归约公式 | 所需统计 |
|:---|:---|:---|
| `count(*)` | `Σ record_count(f)` | 每个文件的行数 |
| `count(c)` | `Σ (value_counts(f,c) - null_value_counts(f,c))` | 每列值数与 NULL 数 |
| `min(c)` / `max(c)` | 对所有文件的 `lower_bounds(f,c)` / `upper_bounds(f,c)` 再取最小 / 最大 | 每列上下界 |

这里发生了计算粒度的变化：普通执行以“行”为输入，文件统计下推以“文件”为输入。一个文件有一行还是一亿行，对归约而言都只是一份统计记录。

这也解释了为什么 `sum`/`avg` 不在支持范围内：文件级 min/max/count 不足以恢复逐行总和；`distinct` 需要的是取值集合，而不是极值。反过来，count 虽然属于上一篇所说的“基数敏感”聚合，但文件统计却正好保存了它需要的基数信息。

全 NULL 列也不是特例之外的漏洞：当 `value_counts` 与 `null_value_counts` 相等时，min/max 均为 NULL、`count(col)` 为 0；而 `count(*)` 仍会由 `record_count` 给出真实行数。空输入上的全局聚合同样会返回一行，而不是零行。

### 1.2 精确求值，而不是文件剪枝

文件统计在查询引擎里更常见的用途是剪枝：根据上下界判断某个文件“不可能包含匹配行”。剪枝允许保守估计，多保留一个文件不会影响结果；聚合下推则把统计值直接当作答案，任何缺失、截断或陈旧都会改变结果。

因此，两者对元数据的要求不在同一个层级：

> **剪枝只要求统计信息不会错误排除数据；聚合下推要求统计信息足以精确重建结果。**

这个区别贯穿了整个优化器的实现：`scan.filter()` 先精确确定谓词命中的文件集合，`AggregateEvaluator` 再在这个集合上完成归约。两者共同构成精确求值的两个步骤——前者划定正确的求值范围，后者真正替代执行期的数据扫描与聚合；任何一步退回到剪枝式的尽力而为，结果都会出错。

### 1.3 为什么只支持无 group-by 的全局聚合

当前实现把改写范围限定为无 group-by 的 min/max/count，而且聚合不能带 distinct 或 mask。一旦同一 `AggregationNode` 中混入其他函数，整个节点都放弃优化而保持不变。

这里的“全有或全无”也是一种有意的保守设计：只下推其中一部分聚合虽然理论可行，却会增加计划拼接和部分结果合并的复杂度，当前实现选择不做。

无 group-by 的限制使每个聚合最终只有一个标量结果，可以在规划期一次性求出。分组聚合则需要知道每组由哪些文件组成；仅凭全表文件统计无法恢复组边界。

但“只支持无 group-by”还有更深一层的考量。即使理论上在满足某些条件时分组也能下推——例如 group-by 列恰好是分区列，能借分区值恢复组边界——分组下推仍要为每个分组维护一份计算状态，而这份归约发生在 Coordinator 的优化阶段；当分组的实际个数较大时，为每个分组维护状态并在 Coordinator 端完成归约所带来的计算压力和资源占用，可能从全局上弊大于利。

---

## 二、实现链路：在逻辑优化阶段完成元数据聚合

### 2.1 入口：先限定计划形状，再读取统计信息

`IcebergAggregationOptimizer` 注册在 `IcebergFilterPushdown` 之后、`IcebergMetadataOptimizer` 之前，由 `iceberg.aggregate-push-down-enabled` 配置项控制，默认开启；会话中可使用 `iceberg.aggregate_push_down_enabled` 进行设置。

进入 `visitAggregation` 后，第一道判断不是查看统计，而是计划结构：

```text
AggregationNode
  └─ 零到多个 ProjectNode
       └─ TableScanNode
```

`findTableScan` 只允许穿过 Project，如果遇到其他诸如 Filter、Join、Union 等节点时就直接放弃。随后 `isReducible` 会检查并确认无 group-by、非空聚合，以及每个聚合均为非 distinct、无 mask 的 count 或单参数 min/max。函数识别基于 `FunctionHandle`，而不是函数名字符串。

此外，当前实现还要求 `pushdown_filter_enabled=false`。这看似限制了适用范围，实则把过滤正确性转化成了清晰的结构判断：

- 能被完整下推的过滤已经吸收进 TableScan 布局的 `validPredicate`，可转换为 Iceberg Expression 并交给 `scan.filter()`；
- 不能被完整下推的过滤仍以 `FilterNode` 留在 Aggregation 与 TableScan 之间，会被 `findTableScan` 直接拒绝。

优化器因此不必猜测“某个 Filter 是否已经体现在文件统计所覆盖的集合里”。**可下推的部分进入布局，不可下推的部分改变计划形状，两种情况都有确定答案。**

这个要求的根因是文件统计的粒度：`record_count`、`value_counts` 与列级上下界描述的都是整个 DataFile，只有查询命中的数据恰好是整文件时，这些统计才能直接当作答案；一旦只读取文件的部分行，基于统计算出的 min/max/count 就会出错。`pushdown_filter_enabled=false` 恰好保证了「命中整文件」——此时能被完全下推的过滤必然对齐分区边界，而同一文件的所有行都落在同一个分区，要么整文件命中、要么整文件排除；`pushdown_filter_enabled=true` 时 Presto 会无条件下推过滤，无论是否对齐分区边界（在 worker 读取端完成行级过滤），可能只读回一个文件的部分行，破坏「整文件」前提而得到错误结果。关于这条边界的说明，我在 issue [#28480](https://github.com/prestodb/presto/issues/28480) 的回复讨论中做过说明。

### 2.2 转换：变量名不是列名，assignments 才是桥梁

确定计划可改写后，`AggregateConverter` 把 Presto 聚合转换为 Iceberg 的 `countStar`、`count(column)`、`min(column)` 或 `max(column)` 表达式，再由 `Binder.bind` 绑定到表 schema。

这里有一个评审中暴露的典型问题：初版实现直接拿 `VariableReferenceExpression.getName()` 当物理列名，但规划器可能为重名列添加后缀，变量名并不必然等于 Iceberg 列名。最终版本改为沿 TableScan 的 assignments 查找：

```java
VariableReferenceExpression variable =
        (VariableReferenceExpression) getOnlyElement(aggregation.getArguments());
ColumnHandle columnHandle = tableScanAssignments.get(variable);
return ((IcebergColumnHandle) columnHandle).getName();
```

这一步把“计划变量 → Connector ColumnHandle → Iceberg 列名”的映射补全。若变量无法映射，或表达式无法绑定到 schema，就记录原因并放弃下推，而不是带着不确定的列引用继续求值。

### 2.3 求值：快照、过滤、文件任务与 AggregateEvaluator

转换完成后，核心求值过程非常紧凑：

```java
TableScan scan = table.newScan().includeColumnStats();
Snapshot snapshot = snapshotId.map(table::snapshot).orElseGet(table::currentSnapshot);
if (snapshot == null) {
    return node;
}
scan = scan.useSnapshot(snapshot.snapshotId()).filter(filter);

try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
    for (FileScanTask task : tasks) {
        if (!task.deletes().isEmpty()) {
            return node;
        }
        aggregateEvaluator.update(task.file());
    }
}
if (!aggregateEvaluator.allAggregatorsValid()) {
    return node;
}
```

这段代码包含四个不能省略的语义点：

1. **`includeColumnStats()`**：文件规划默认可能裁掉不需要的列统计，聚合求值必须显式保留；
2. **`useSnapshot()`**：time travel 查询必须在指定快照上归约，不能使用表的最新状态；
3. **`filter()`**：只统计查询真正覆盖的文件，过滤与聚合共享同一次文件规划结果；
4. **逐任务检查与更新**：任一任务带 delete file，或任一聚合器最终 invalid，都整体回退。

`planFiles()` 返回可关闭的惰性迭代器。评审中 tdcmeehan 指出，初版的 `copyOf` 会把整个扫描计划提前物化，大表下会增加 Coordinator 内存压力；最终改为直接遍历迭代器。惰性消费并不会减少 manifest I/O，但避免了额外的文件任务集合物化，也让发现 delete file 后可以立即停止。

`AggregateEvaluator` 在每个 `DataFile` 上更新所有聚合器，最后通过 `allAggregatorsValid()` 汇总有效性。它既完成归约，也承担运行时的第二道统计校验：缺上下界、含 NaN 等情况，不是仅靠表级配置预检查就能全部发现的，需要在实际遍历文件统计信息时才能发现。

### 2.4 回到计划：统计值还必须成为类型正确的常量

`AggregateEvaluator.result()` 返回 Iceberg Java 表示，不能原样塞进 Presto `ConstantExpression`。`IcebergUtil.getNativeValue` 负责最后一层表示转换：

| 类型 | 转换要点 |
|:---|:---|
| timestamp / time | 按 Presto 内部精度要求转换，当前实现为微秒转毫秒 |
| timestamp with time zone | 转为毫秒并归一到 UTC，再调用 `packDateTimeWithZone` |
| REAL | 使用 `floatToRawIntBits` 保留浮点原始位模式 |
| decimal | 短 decimal 取 `unscaledValue`，其他表示按 Presto decimal 编码处理 |
| Slice 类型 | 兼容 `byte[]`、`String`、`ByteBuffer`、`CharBuffer`、`BigDecimal` 等来源 |

REAL 的 raw bits 与 timestamp-tz 的 UTC 归一，都是评审中实际抓出的表示问题；`LiteralInterpreter` 同时补上 `TimestampWithTimeZoneType` 分支，保证新产生的常量能够在后续求值中被正确解释。

最后，优化器为每个原聚合输出变量构造对应的常量，生成一行 `ValuesNode`，其上增加 `LOCAL ProjectNode` 保持原输出映射。至此，聚合求值已经发生在 Coordinator 的逻辑优化阶段，后续 Worker 收到的只是字面量。

---

## 三、正确性边界：不是“有统计”，而是“统计足以回答这次查询”

这条优化可以拆成两层证明：**计划结构证明统计覆盖了正确的行集合，文件校验证明统计能够精确表达聚合结果。** 第二层至少包含以下四个方面：

| 方面 | 风险 | 实现中的处理 |
|:---|:---|:---|
| **可用性** | `none` 没有列统计，`counts` 没有极值，具体文件也可能缺字段 | 表级 metrics mode 预检查；`AggregateEvaluator` 再逐文件验证，缺统计则 invalid |
| **精确性** | Parquet 的 string/binary 上下界可能曾被 `truncate` 截断 | 两类列的 min/max 一律不下推，不受当前 mode 影响；count 不受此限制 |
| **新鲜度** | position/equality delete 改变了存活行，却不会重写原 DataFile 统计 | 任一 `FileScanTask.deletes()` 非空，整个聚合回退 |
| **可比较性** | NaN 的具体符号无法从统计中恢复，极值语义不可靠 | `MinAggregate` / `MaxAggregate` 检测 NaN 后置为 invalid；±Infinity 仍可正常下推 |

`count(*)` 不读取任何列的 metrics mode；`count(col)` 需要该列至少保留 counts 统计信息；min/max 需要可用且精确的上下界。表级 `metricsModeSupportsAggregatePushDown` 是前置筛选，逐文件 `hasValue` 与最终 `allAggregatorsValid` 才是完整性兜底，两者不能互相替代。

### 3.1 string/binary：为什么不能相信“当前是 full”

评审中，tdcmeehan 问是否也应把 binary 纳入截断处理。我顺着这个问题重新检查时，发现了比“当前 mode 是 truncate”更隐蔽的风险：

> **metrics mode 描述的是表的当前配置，而 manifest 记录的是数据写入时的统计。**

假设某列写入时使用的 metrics mode 为 `truncate(5)`，之后把表配置中该列的 metrics mode 改为 `full`。旧文件里的上下界仍是截断后的前缀，这个信息损失不可逆。如果优化器只看当前 `full` 就下推 min/max，就会把前缀当成真实极值，静默返回错误答案，单凭当前配置无法证明全部历史文件安全。

因此，最终实现对 string/binary 的 min/max 采取无条件禁用；而 count 只依赖计数，不受影响。这比按 `Truncate` 类型做一次分支更保守，却真正覆盖并兜底了历史配置变化可能引起的不一致。

这一问题也同样存在于 Iceberg 面向 Spark 的实现中。我随后给 Iceberg 社区提交了 [apache/iceberg#16320](https://github.com/apache/iceberg/pull/16320) 与 [apache/iceberg#16328](https://github.com/apache/iceberg/pull/16328)，分别修复 string 和 binary 的聚合下推边界。这个插曲也说明：**元数据优化最难的部分往往不是计算，而是识别元数据在时间与历史配置面前能承诺什么。**

### 3.2 回退不是异常路径，而是设计的一部分

这个 PR 在 `TestIcebergLogicalPlanner` 中增加了约 800 行测试，正例与反例围绕同一条边界展开：

- count/min/max、可完整下推的过滤、time travel、全 NULL、±Infinity 应成功折叠；
- 混入 sum、count distinct、group-by、复杂类型或残留数据过滤时，应保留原聚合树；
- `none`/`counts`、string/binary 历史截断、delete file、NaN 应触发回退；
- string/binary 测试还专门先从 `truncate` 改为 `full`，防止实现只检查当前配置。

此外，分布式 smoke test 对比开关两种模式的真实结果，benchmark 之外的类型测试则验证常量表示没有破坏 SQL 语义。优化器要证明的不只是“命中时计划更短”，还包括“不该命中时结果与计划都不被扰动”。

---

## 四、计划形态与成本：执行期为 O(1)，但端到端并非毫无代价

### 4.1 Aggregation 与 Exchange 一起消失

以包含 800 万行数据的表为例：

```sql
select min(v1), max(v1), count(v2), min(a), max(a) from t;
```

```text
优化前：                              优化后：
Aggregation(FINAL)                   Project: min_v1 := 1, max_v1 := 10170023,
  └─ Exchange(GATHER)                         count_v2 := 8000000,
       └─ Aggregation(PARTIAL)                min_a := 2, max_a := 8000037
            └─ TableScan               ──►     └─ Values（单行常量）
```

变化不只是 TableScan 被缩短，而是 `AggregationNode`、数据文件扫描以及 partial/final 之间的 Exchange 全部消失。若带 `where b > '1001'` 这类可完整下推的分区过滤，`validPredicate` 会先经 `scan.filter()` 缩小文件集合，再在匹配文件上折叠出对应常量；若是无法完整下推的非分区列过滤，则保留原来的 FilterNode 与聚合路径。

### 4.2 成本自变量从行数变为文件数

设文件规划阶段需要处理的文件任务数为 `F`、常规路径需要读取的数据量为 `N` 行：

- 原路径的主要成本随 `N` 增长，包括数据 I/O、Split 调度、列解码、聚合 CPU 与 Exchange；
- 新路径的规划期成本为 `O(F)`，执行期只剩一行常量，与 `N` 无关；
- 当 `F ≪ N` 时，收益来自文件元数据与真实数据之间巨大的体量差，而不只是少执行了一个 Aggregation 算子。

这里没有沿用分区值优化的 ValuesNode 行数阈值，因为输出永远只有一行，不存在把大量分区元组物化进计划的风险。但不能因此把规划期成本写成零：`includeColumnStats()` 与 `planFiles()` 仍需读取 manifest、遍历文件任务。它取代了常规执行原本也要进行的文件规划，而不是在完整扫描之外再附加一次同等工作；同时这项工作被提前到了 Coordinator 的优化阶段，并额外要求列统计，仍应视为真实成本。惰性迭代控制的是内存放大，而不是消除 `O(F)` 的元数据访问。

---

## 五、Benchmark：24.6 倍与 14.4 倍提升

PR 附带的 JMH benchmark 从 `tpch.sf1.lineitem` 建立按 `suppkey` 分区的 Iceberg 表（大约 600 万行数据），对同一条 `count(*), min(orderkey), max(orderkey), min(commitdate), max(commitdate)` 查询做四组对照，唯一功能变量是 `aggregate_push_down_enabled`：

| 场景 |                关闭聚合下推 |            开启聚合下推 | 加速比 |
|:---|----------------------:|------------------:|---:|
| 无过滤 | 1497.229 ± 557.160 ms | 60.886 ± 3.636 ms | 约 24.6× |
| `suppkey > 1000 and suppkey <= 9000` | 1273.857 ± 488.978 ms | 88.560 ± 1.729 ms | 约 14.4× |

每组均为 `avgt`、10 次测量。无过滤时，聚合下推消除了整表数据读取；带分区过滤时，两侧都先裁剪文件，省掉了未匹配文件的数据扫描与聚合。开启聚合下推后的误差范围也明显收窄，说明在该测试环境中，常量结果路径的耗时更加稳定。

这些数字证明的是该数据集、文件布局与查询形态下的收益量级，而不是所有表上的固定倍数。更一般的结论仍是上一节的成本模型：**行数相对文件数的比值越大，省掉行级扫描的价值越大；文件数本身则决定元数据归约的底线成本。**

---

## 六、两条元数据优化路径：互补，而非替代

至此，上一篇《Iceberg Connector 基于分区值元数据的聚合优化》与本文构成两种不同切入点的元数据聚合优化：

| 维度 | 分区值元数据（PR #22080）                        | 文件统计信息（PR #27085） |
|:---|:-----------------------------------------|:---|
| 基本输入 | identity 分区列的取值集合                        | DataFile 的行数、NULL 数与上下界 |
| 是否要求分区列 | 是                                        | 否 |
| 支持函数 | min/max/distinct/approx_distinct         | min/max/count/count(*) |
| group-by | 支持                                       | 当前仅支持无 group-by |
| 改写方式 | ValuesNode 替换 TableScan；部分 min/max 的常量折叠 | 整个全局聚合直接折叠为常量 |
| 主要正确性风险 | 分区值一致性、存在性、删除与分区演进                       | 统计缺失、历史截断、删除与 NaN |
| 计划规模保护 | 枚举分区元组需要阈值                               | 输出恒为一行，但仍有 `O(F)` 规划成本 |

分区值路径适合回答“有哪些值”，文件统计路径适合回答“有多少行、极值是什么”。前者支持 distinct 与分组，后者补上 count 并摆脱 identity 分区列限制；二者覆盖的查询集合有交集，却谁也包含不了谁。

更抽象地看，它们是在不同元数据上复用同一条优化原则：**把可从较小数据结构精确归约出的结果，提前到优化阶段计算；无法保证准确性的，就保留通用执行路径。** 所谓“下推”在这里也不是把 Worker 算子简单搬进社区 library，而是把原本属于执行期的计算，转化为一次受正确性约束的计划期常量折叠。

---

## 结语

`IcebergAggregationOptimizer` 的收益来自一个很直接的代数事实：全局 min/max/count 可以按文件分解，再按文件归约。它把这一事实落到 Presto 计划上，使数据扫描、Aggregation 与 partial/final Exchange 同时退出执行路径，从而在 PR benchmark 中获得约 24.6 倍和 14.4 倍的加速。

但真正实现这条优化，依靠的是另一组不那么显眼的工作：用计划结构保证过滤语义不丢失，用 TableScan assignments 恢复物理列引用，用快照固定统计版本，用 metrics mode 与逐文件校验约束统计可信度，用类型桥接保证常量表示不变，再用 delete file、NaN 与历史截断的反例把退路一一验证。

因此，这个 PR 最值得总结的不是“manifest 可以算聚合”，而是：**只有当元数据的语义、时效和表示都足够可靠时，执行期的计算才可以安全地被替换优化。**

（本文基于 [prestodb/presto#27085](https://github.com/prestodb/presto/pull/27085) 的合并实现与评审讨论整理；核心代码位于 `presto-iceberg/src/main/java/com/facebook/presto/iceberg/optimizer/IcebergAggregationOptimizer.java`，设计参考 Iceberg 面向 Spark 的 [apache/iceberg#5872](https://github.com/apache/iceberg/pull/5872)。）


---

## 欢迎交流

本文基于作者当前的理解与实践经验整理而成，难免存在疏漏或值得进一步探讨之处。

如果您对文中的观点有不同看法，发现任何问题，或有相关实践经验，欢迎通过 [GitHub Issue](https://github.com/hantangwangd/hantangwangd.github.io/issues/new) 与作者交流讨论。

期待与更多同行围绕数据基础设施相关技术展开交流，分享实践经验，共同学习、共同进步。
