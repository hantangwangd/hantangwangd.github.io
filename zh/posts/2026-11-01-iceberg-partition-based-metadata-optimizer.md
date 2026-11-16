# Presto 查询引擎内核详解：Iceberg Connector 基于分区值元数据的聚合优化

#### 从 TableScan 到 ValuesNode：IcebergMetadataOptimizer 如何用分区值折叠 min/max/distinct 聚合

> **摘要**：Iceberg 的分区值就存在元数据里，扫描之前就能知道存在哪些分区。本文记录作者本人提交合并的 PR [prestodb/presto#22080](https://github.com/prestodb/presto/pull/22080)：一个 connector 侧的逻辑优化器 `IcebergMetadataOptimizer`，它把「分区列上的 min/max/distinct/approx_distinct 聚合」从「扫全表再聚合」改写成「直接读分区值元数据」——核心是把 `TableScanNode` 替换成枚举所有分区元组的 `ValuesNode`；无 group-by 的纯 min/max 会更进一步，连 `AggregationNode` 一起折叠成 `LEAST`/`GREATEST` 常量。本文先抽象出「用元数据回答基数不敏感聚合」这一类优化的统一思想与正确性前提，再落到分区值元数据这一路的实现，最后给出成本模型、benchmark，并与后续姊妹篇——基于文件统计信息的聚合下推——作一简单对比。

---

## 引言

`select min(a), max(a) from t where b > 2 group by c` 或 `select distinct a from t` 这一类聚合查询在普通表上绕不开：引擎必须把整列读出来逐行比较、计算、聚合。但若过滤与聚合涉及的 `a`、`b`、`c` 都是分区列，取值在写入时就已确定、持久化在 Iceberg 的 manifest 里——那么回答 `min(a)/max(a)` 或 `distinct a` 根本不用碰数据文件，只需枚举分区。

这其实是一类可以抽象出来的优化，它的最外层思想是**用元数据回答聚合、省掉扫描**：只要聚合结果能从一个比数据文件便宜得多的来源——元数据——精确或可信地得到，聚合就能在扫描前完成。落到 Iceberg 上，这个整体思想有两条路径：**分区值元数据**（本篇）与**文件统计信息**（下一篇）。本篇聚焦前者——它回答的是「基数不敏感」的聚合（min/max/distinct/approx_distinct）：这类聚合的结果不依赖「每一行」，只依赖「列的取值集合」或「列的极值」，而 identity 分区值元数据恰好能**精确**给出这个集合。因此本文把它当作一个**整体思路**来概括，围绕三个问题展开：**思想**（什么聚合能被分区值元数据回答、统一模式与正确性边界是什么）、**实现**（代码如何把「元数据枚举」落成「计划改写」）、**价值**（成本模型变成了什么、它在更大优化谱系里的位置）。

---

## 一、整体思想：用分区值元数据回答「基数不敏感」的聚合

### 1.1 什么聚合能被分区值元数据回答

聚合函数按「结果是否依赖分组内行级信息」分两类：

| 类别 | 典型函数 | 结果由什么决定 | 仅凭分区值元数据能回答吗 |
|:---|:---|:---|:---|
| **基数敏感** | count、sum、avg | 行级信息：count 要行数，sum/avg 要每行的值 | 不能——分区值元数据只给出「存在哪些取值」，不含行数与每行的值 |
| **基数不敏感** | min、max、distinct、approx_distinct | 列的取值集合 | 能——分区值元数据能**精确**给出这个集合 |

关键在「精确」二字：min/max 只关心极值，distinct 只关心取值集合——只要分区值元数据精确枚举出这些取值，聚合结果就与「每个分区里有多少行」无关，这就是这类优化能绕开扫描的根本原因。反观基数敏感的一类则要拆开看：`count` 依赖行数，行数可从数据文件的统计信息得到，这正是下一篇要写的「基于文件统计信息的聚合下推」能支持 count 的原因；`sum`/`avg` 依赖每行的值，而无论分区值元数据还是文件统计信息（只含各列的 min/max/ndv 等聚合值）都给不出逐行取值，这类聚合终究绕不开读数据。

### 1.2 一条引理：identity 分区把「列」折叠成「取值集合」

> **identity 分区列上，每一行的列值都等于它所在分区的分区值。**

这条由写入路径保证的性质意味着：对 identity 分区列，「该列在当前快照下的全部取值」与「当前快照下全部分区的分区值集合」是**同一个集合**（忽略 NULL 语义后严格相等）。于是 `min(col)`/`max(col)` = 全部分区值的最小/最大，`distinct(col)` = 分区值集合本身——聚合从「遍历行」退化成了「遍历分区」。

### 1.3 统一模式：枚举 distinct 元组，替换 TableScan

无论元数据来自哪里，这条优化的骨架可以收敛成一句话：

> **如果优化器能通过元数据，精确枚举出「聚合键 + 分组键」所有列构成的 distinct 元组，且元组总数相对来说不是非常大，就可以把 `TableScanNode` 替换成 `ValuesNode`。**

三个限定词各承载一层含义：**「聚合键 + 分组键」**——决定结果的只有出现在聚合参数和 group-by 里的列，其余列可裁剪；**「distinct 元组」**——只有去重后的取值组合影响结果，同一个值出现一次还是一百次，min/max/distinct 结果一样；**「总数不大」**——枚举出的元组要物化进 ValuesNode，必须设上限，否则物化开销可能反过来吃掉优化收益。

替换成 ValuesNode 后还有一档进阶：若整个聚合**无 group-by 且是纯 min/max**，那么连 `AggregationNode` 也能折叠掉——取值直接折成 `LEAST`/`GREATEST` 常量，聚合从计划里彻底消失。

### 1.4 正确性不来自优化器，来自元数据的四条不变量

统一模式说完了「能做什么」，还没说「凭什么是对的」。1.2 的引理成立，依赖四条由存储层背书的不变量：

| 不变量 | 内容 | 由谁保证 | 破坏时怎么办 |
|:---|:---|:---|:---|
| **值一致性** | 每行的分区列值 = 其分区值 | identity 分区的写入路径 | 非 identity（bucket/truncate 等变换）→ 该列不可用 |
| **存在性** | 每个枚举出的分区元组，至少对应一行真实数据 | Iceberg 不可变文件模型：删除只能整文件删或写 delete file，不存在「空数据文件」 | 若被破坏，group-by 会冒出幽灵分组 |
| **时效性** | 分区值集合未被删除操作改写 | 快照内无 delete file | 有 delete file → 一票否决 |
| **演进性** | 分区演进后，取值口径仍一致 | 只有「当前仍按 identity 取值」的列可信 | 取不到固定值 → 放弃 |

由此揭示一个更深层次的设计原则：**优化器本身不创造正确性，它做的全部事情是逐条校验前提是否成立——成立则改写是恒等变换，任何一条存疑则宁可原样不动。** 后文会看到，代码里每一道「安全网」都精确对应这张表的某一行。

回到引言中描述的整体思想，本文落地的是其中**分区值元数据**这一路；本章的「枚举 distinct 元组」机制与「四条不变量」都是这一路专属的。另一路**文件统计信息**有它自己的机制与校验，两条路的对比留到第六章。

---

## 二、IcebergMetadataOptimizer：基于分区值元数据的聚合优化

### 2.1 两条改写路径

`IcebergMetadataOptimizer` 对「聚合 + 表扫描」的组合，提供了两种不同强度的改写：

| 路径 | 触发条件                                                                     | 动作 | 结果 |
|:---|:-------------------------------------------------------------------------|:---|:---|
| **替换 TableScan** | 有 group-by，或包含 distinct/approx_distinct，或聚合与 TableScan 间有 Project/Filter | TableScan 替换为枚举所有分区元组的 ValuesNode，**聚合仍由引擎计算** | `Aggregation → Values` |
| **折叠为常量** | 无 group-by、纯单参数 min/max、聚合直接坐落在 TableScan 上                              | 用 `LEAST`/`GREATEST` 折叠分区值，**同时消掉 AggregationNode 与 TableScanNode** | `Project → Values`（单行常量） |

公共前提：聚合键与分组键涉及的所有列，都必须是 identity 分区列，且分区值能被精确枚举。

### 2.2 函数白名单

```java
this.allowedFunctionsPredicates = ImmutableList.of(
        functionResolution::isMaxFunction,
        functionResolution::isMinFunction,
        functionResolution::isApproximateCountDistinctFunction);
```

即 `min`、`max`、`approx_distinct`，外加任何 `isDistinct()` 为真的聚合。`count`/`count(*)` 不在其中——分区值元数据给的是「每个分区有哪些 distinct 元组」而非行数，行数要落到数据文件的统计信息上（另外一篇的主题），此处也呼应了 1.1 的「基数敏感进不了白名单」。其中的判断逻辑基于函数句柄而非字符串，且「全有或全无」：一个 AggregationNode 要么整体可优化，要么整体不动。

### 2.3 优化规则的挂载位置与执行时机

`IcebergMetadataOptimizer` 被注册为**纯逻辑优化器**，排在 connector 自己的 `IcebergPlanOptimizer` 与 `IcebergFilterPushdown` 之后——**无论 filter pushdown 开关开或关，优化器看到的都是「过滤已被充分下推」之后的状态**，于是能用同一套谓词判定逻辑兼容两种形态。它产出的 `ValuesNode` 是逻辑节点，后续物理阶段会自然为其规划执行形态。

### 2.4 决策流

```
visitAggregation(node)
  ├─① 函数白名单 gate：每个聚合都是 min/max/approx_distinct 或 distinct？否则放弃优化
  ├─② findTableScan(source)：沿线性变换链找 TableScanNode，找不到则放弃。其核心作用是，确认在 TableScanNode 和 AggregationNode 之间只包含允许存在的若干个线性变换的计划节点
  ├─③ 取 ConnectorTableLayout，若其中不存在 discretePredicates 则说明没有通过元数据读取到有效的分区值，直接放弃本优化
  ├─④ 谓词安全网：过滤列⊆分区列、remainingPredicate==TRUE、聚合列⊆分区列
  ├─⑤ 若判断 isReducible 为 true，则执行 reduce()：进一步将整个聚合折叠为 LEAST/GREATEST 常量，从而形成 Values->Project 这样的计划树片段
  ├─⑥ 阈值 gate：判断，若 threshold==0 或 分区数>threshold 则直接放弃本优化。设置阈值的原因是：当分区数过大时 ValuesNode 可能会物化出成千上万行，如此一来，优化的收益可能会被物化开销吃掉
  └─⑦ 枚举分区元组，生成对应的 ValuesNode，然后通过 Replacer 替换 TableScan
```

### 2.5 分区值从哪来：DiscretePredicates

若 TableScan 尚未绑定布局（过滤未下推），就用 `Constraint.alwaysTrue()` 重取一次——**枚举全部匹配分区**。拿到布局后，关键在：

```java
Optional<DiscretePredicates> discretePredicates =
        partitions.flatMap(parts -> getDiscretePredicates(partitionColumns, parts));
```

`getDiscretePredicates` 把每个分区变成「固定值的 TupleDomain」（`TupleDomain.fromFixedValues`），于是 `DiscretePredicates` 的本质是：**一个懒加载的分区值迭代器，每个元素是「该分区所有分区列 → 固定值」的映射**——这正是后面枚举 ValuesNode 的原料。分区集合由 `PartitionSet`/`IcebergPartitionLoader` 惰性装载，首次访问才扫 manifest，并记录 `lazy_loading_count_*`、`lazy_loading_time_*` 两组运行时指标；分区数可能很大，所以是 Iterable 逐个构造而非一次性物化。

### 2.6 安全网：把不变量落成代码

1.4 的四条不变量，落到代码里是一组显式的「安全网」，任何一条不满足就直接执行 `defaultRewrite` 原样返回：

1. 聚合函数全部落在白名单（min/max/approx_distinct 或 distinct）；
2. 聚合源能沿一条**线性变换链**（MarkDistinct / Filter / Sort / 确定性 Project）追溯到 TableScanNode；
3. TableScan 的所有输出列都是 identity 分区列；
4. 布局能给出 `DiscretePredicates`——分区值可被精确枚举；
5. 过滤谓词不落在非分区列上；
6. 无下推不掉的残留谓词；
7. 分区数不超过阈值（默认 1000），或走折叠路径（折叠不受阈值限制）；
8. 表里不存在 delete file（否则分区值可能失真）。

其中第 8 条颇能体现这类优化的共性：delete file 会让分区枚举退化成 `TupleDomain.all()`，`extractFixedValues` 拿到空 map，于是「取不到固定值 → 放弃」——**不需要专门开关去「检测 delete file」，正确性由「元数据是否可信」这条底线自然兜住**。

第 5、6 条连同「聚合列必须全是分区列」，落在三道谓词安全网里：

```java
// ① 过滤谓词的列必须全是分区列
if (!discretePredicates.getColumns().containsAll(predicateColumns)) {
    return context.defaultRewrite(node);
}
// ② 下推后残留的谓词必须为空（或恒真）
if (remainingPredicate.isPresent() && !remainingPredicate.get().equals(TRUE_CONSTANT)) {
    return context.defaultRewrite(node);
}
// ③ 聚合涉及的列必须全是分区列
if (!discretePredicates.getColumns().containsAll(columns.values())) {
    return context.defaultRewrite(node);
}
```

三道网分别堵：过滤落在非分区列、下推不掉的残渣谓词、聚合列非分区列——合起来即「**过滤全在分区列上、聚合也全在分区列上才安全**」，是「值一致性」不变量对谓词的延伸。

第 2 条落在 `findTableScan`——单源线性节点（MarkDistinct / Filter / Sort）直接下钻，`ProjectNode` 则需要投影**全部确定性**（否则替换数据源后非确定表达式的求值次数会变），碰到 Join/Union/Window 则直接放弃；`FilterNode` 能被穿过，是因为谓词已被前序 filter pushdown 下推进了布局：

```java
private static Optional<TableScanNode> findTableScan(PlanNode source, DeterminismEvaluator determinismEvaluator)
{
    while (true) {
        if (source instanceof MarkDistinctNode || source instanceof FilterNode || source instanceof SortNode) {
            source = source.getSources().get(0);
        }
        else if (source instanceof ProjectNode) {
            ProjectNode project = (ProjectNode) source;
            if (!Iterables.all(project.getAssignments().getExpressions(), determinismEvaluator::isDeterministic)) {
                return Optional.empty();
            }
            source = project.getSource();
        }
        else if (source instanceof TableScanNode) {
            return Optional.of((TableScanNode) source);
        }
        else {
            return Optional.empty();
        }
    }
}
```

### 2.7 折叠路径：isReducible 与 evaluateMinMax

「可折叠」需满足：聚合列表非空、**无 group-by**、聚合源**直接就是 TableScanNode**、每个聚合都是单参数 min/max。其中「直接」解释了测试里的对照——`select min(a), max(b) from t` 能折叠成常量，隔着 `Project(concat(...))` 的查询只能走「替换」路径。

折叠执行的核心是 `evaluateMinMax` 逻辑：

```java
while (arguments.size() > 1) {
    List<RowExpression> reducedArguments = new ArrayList<>();
    // 每 100 个值折一次，因为 GREATEST/LEAST 有参数个数上限
    for (List<RowExpression> partitionedArguments : Lists.partition(arguments, 100)) {
        // max → greatestFunction；min → leastFunction（对称，此处略）
        FunctionHandle functionHandle;
        if (scalarFunctionName.equals("greatest")) {
            functionHandle = functionResolution.greatestFunction(partitionedArguments.stream().map(RowExpression::getType).collect(toImmutableList()));
        }
        ......
        RowExpression reducedValue = rowExpressionService.getExpressionOptimizer(connectorSession).optimize(
                new CallExpression(Optional.empty(), scalarFunctionName, functionHandle, returnType, partitionedArguments),
                Level.EVALUATED, connectorSession, variableReferenceExpression -> null);
        checkArgument(reducedValue instanceof ConstantExpression, "unexpected expression type: %s", ...);
        reducedArguments.add(reducedValue);
    }
    arguments = reducedArguments;
}
return getOnlyElement(arguments);
```

三处细节：**min/max 忽略 NULL**（收集分区值时显式跳过 NULL，空表则折出 NULL 常量）；**每 100 个值折一批**（`GREATEST`/`LEAST` 有 100 参数上限，n 个值折成 n/100 个常量再递归，也是评审里 n/100 复杂度的出处）；**借道引擎的常量折叠**——构造 `CallExpression` 交给 `ExpressionOptimizer` 在 `EVALUATED` 级别求值，复用类型系统、天然得到与执行期一致的语义。折叠完成后，`reduce()` 构造单行 ValuesNode 加一个 `LOCAL` ProjectNode 把输出映射到常量——**AggregationNode 从计划里消失**。

### 2.8 阈值、枚举与 Replacer

```java
if (rowsForMetadataOptimizationThreshold == 0
        || Iterables.size(discretePredicates.getPredicates()) > rowsForMetadataOptimizationThreshold) {
    return context.defaultRewrite(node);
}
```

`rows_for_metadata_optimization_threshold` 默认 1000（可以通过会话参数 `iceberg.rows-for-metadata-optimization-threshold` 来设置），0 表示禁用。**阈值只负责保护「枚举 ValuesNode」路径**——分区数过大时 ValuesNode 会物化出成千上万行，收益可能被物化开销吃掉；折叠是计划期元数据级开销，不受阈值限制。

通过阈值后逐个枚举分区：`TupleDomain.extractFixedValues` 取每个分区的固定值，逐列生成 `ConstantExpression` 拼成一行；任一列取不到固定值（如分区演进后旧文件没有新列的取值——「演进性」不变量的落点）就整体放弃。最后通过 `Replacer`（只重写 `visitTableScan`）把 TableScan 换成 ValuesNode：**AggregationNode 原样保留**，但底下的表扫描已变成只有 N 行分区元组的 ValuesNode。

---

## 三、优化前后的执行计划对比

以 `partitioning = ARRAY['a', 'b']`、四个分区 `(1,'1001') (2,'1001') (3,'1002') (4,'1002')` 的表为例。

### 3.1 带 group-by：替换 TableScan

```sql
select b, max(a), min(a) from metadata_optimize group by b;
```

```
优化前：                         优化后：
Aggregation (group by b)         Aggregation (group by b)
  └─ TableScan [a, b]   ──►        └─ Values [a, b]:
                                        (1,'1001'),(2,'1001'),
                                        (3,'1002'),(4,'1002')
```

数据源从「扫表」变成「4 个分区元组」，引擎在 4 行常量上算聚合，开销趋近于零。

### 3.2 无 group-by：折叠为常量

```sql
select min(a), max(b) from metadata_optimize;
```

```
优化前：                         优化后：
Aggregation: min(a), max(b)      Project: a := 1, b := '1002'
  └─ TableScan [a, b]   ──►        └─ Values (单行)
```

**AggregationNode 消失了**——`min(a)` 折成常量 `1`，`max(b)` 折成 `'1002'`。测试断言使用 `anyNot(AggregationNode.class, strictProject(..., anyTree(values())))` 声明「计划里不允许再出现 AggregationNode」。这是两条路径收益差别的直接体现：替换只是让聚合变便宜，折叠则连聚合带 partial/final 的 Exchange shuffle 一起删掉。

### 3.3 复杂查询：穿过 Project/Filter

```sql
with tt as (select a, b, concat(cast(a as varchar), b) as c
            from metadata_optimize where a > 1 and a < 4 order by b desc)
select min(a), max(b), approx_distinct(b), c from tt group by c;
```

```
优化后：
Aggregation (group by c): min(a), max(b), approx_distinct(b)
  └─ Project: c := concat(cast(a as varchar), b)
       └─ Values [a, b]: (2,'1001'), (3,'1002')
```

三件事同时发生：`where a > 1 and a < 4` 被下推裁剪出两个分区；`concat` 投影确定性所以被穿过；`approx_distinct` + group-by 使查询走「替换」而非「折叠」。

### 3.4 对照：不满足前提时，计划纹丝不动

```sql
select min(v1), count(v2), max(a) from metadata_optimize where v2 > '1004';
```

`where v2 > '1004'` 过滤非分区列，`count(v2)` 也不在白名单——计划保持原样：`Aggregation(FINAL) <- Exchange <- Aggregation(PARTIAL) <- TableScan`，测试断言明确期望一棵完整的 partial/final 聚合树。这组「应放弃」的对照用例与「应优化」用例一样多，原因见第五章。

---

## 四、价值：成本模型从 f(数据) 变成 f(分区)

### 4.1 三档收益

这个优化改写的不只是计划形状，而是查询的**成本自变量**：

| 档位 | 省掉什么 | 成本变为 |
|:---|:---|:---|
| 无优化 | —— | f(数据行数, 文件数, split 数, Exchange 数据量) |
| 替换 TableScan | 数据文件 IO、split 分发、大表扫描的 CPU | f(分区数)：聚合输入 ≤ 阈值（默认 1000）行 |
| 折叠 min/max | 上述全部，外加 Aggregation 算子与 partial/final exchange | O(1)：计划期即得常量，执行期只剩一行字面量 |

而优化自身的代价发生在**计划期、Coordinator 侧**：一次 manifest 枚举，被三层设计保护——懒加载（只在需要时扫 manifest）、阈值（分区数过大直接放弃）、可观测（`lazy_loading_count_*`/`lazy_loading_time_*`）。执行期越省，计划期越要克制，这是「元数据换计算」优化的通用账法。

### 4.2 benchmark：额外的「常量折叠」优化到底值不值

评审中 reviewer 提了一个问题：**「在优化器里直接算聚合结果，相比只替换 TableScan 让引擎去算，好处是什么？」** 为回答该问题，我专门写了一个 JMH benchmark，对比「引擎在 ValuesNode 上算 min/max」与「优化器内直接 LEAST/GREATEST 折叠」在不同取值数下的开销（`recordCount` 形如 `X * Y`，X 组聚合 × Y 个取值）。结果如下：

```text
Benchmark                                                (recordCount)  Mode  Cnt    Score    Error  Units
BenchmarkMinMaxWithLeastGreatest.testWithFurtherFlag             2 * 5  avgt   10   36.249 ±  1.835  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithFurtherFlag            2 * 50  avgt   10   36.407 ±  1.333  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithFurtherFlag           20 * 50  avgt   10   43.463 ±  0.607  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithFurtherFlag          200 * 50  avgt   10  191.785 ±  2.027  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithoutFurtherFlag          2 * 5  avgt   10   34.020 ±  0.798  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithoutFurtherFlag         2 * 50  avgt   10   34.072 ±  0.894  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithoutFurtherFlag        20 * 50  avgt   10   49.647 ±  1.118  ms/op
BenchmarkMinMaxWithLeastGreatest.testWithoutFurtherFlag       200 * 50  avgt   10  286.988 ± 72.066  ms/op
```

其中 `testWithFurtherFlag` 对应「常量折叠」这条进阶路径，`testWithoutFurtherFlag` 对应「只做常规 ValuesNode 替换、仍由引擎在 ValuesNode 上算 min/max」。

结果有三点。**其一，两者都不是常数开销，都随取值数增长**：折叠从约 36ms 涨到约 192ms，替换从约 34ms 涨到约 287ms。**其二，小规模下两者同量级**：取值数 10、100 时，折叠（约 36ms）只比替换（约 34ms）高约 2ms，这 2ms 来自构造 GREATEST/LEAST 并借道 ExpressionOptimizer 折叠的固定成本，在「省掉整表扫描 + 分布式聚合」的宏观收益前可忽略。**其三，规模越大折叠反而越快**：取值数 1000 时折叠 43ms 已反超替换的 50ms；取值数 10000 时折叠 192ms 对替换 287ms、快约三分之一，且替换的误差带（±72ms）远大于折叠（±2ms）、波动更不可控。这一反转源于两者增长点不同：替换要物化 ValuesNode 的 N 行、再由引擎在 N 行上算聚合，成本随行数线性增长；折叠只把 N 个值折成 1 个常量（n/100 批嵌套 GREATEST/LEAST），中间态更小、增长更慢。

结论是：**折叠的代价只在最小规模下比替换多约 2ms 的常数开销，规模越大反而越快**，换来的却是整个 AggregationNode 连同分布式 Exchange 一起被删除——计划形状的质变（从「小聚合」到「无聚合」）。而且折叠路径不受阈值 gate 限制（`isReducible` 判定在阈值检查之前，见 2.4 决策流），只取决于「无 group-by、纯 min/max」这一结构性条件。因此额外的常量折叠优化逻辑，在大规模的情况下会比只替换 TableScan 更省，值得引入。

---

## 五、正确性的另一半：每一张安全网都配一个反例测试

这个 PR 的测试改动（`TestIcebergLogicalPlanner` 新增的测试方法）与实现是镜像关系：**每一条安全网，都同时配一个「应优化」的正例和一个「应放弃」的反例**。

| 安全网 | 正例 | 反例                        |
|:---|:---|:--------------------------|
| 白名单 | min/max/distinct/approx_distinct | 混入 count → 放弃优化           |
| 分区列限定 | 聚合全在 identity 分区列上 | 聚合 v1、过滤 v2（非分区列）→ 放弃优化   |
| 阈值 | 分区数 4、阈值 4 → 优化 | 阈值 3 → 放弃优化（且懒加载次数如断言所料）  |
| delete file | 整分区删除（无 delete file 产生）→ 优化 | 行级删除产生 delete file → 放弃优化 |
| 分区演进 | 演进前已有的分区列 → 照常优化 | 演进后新加的 identity 列 → 放弃优化  |
| 空表 / 无匹配分区 | 枚举为空 → 空 ValuesNode | ——                        |

---

## 六、与基于文件统计信息的聚合下推的对比（及下一篇预告）

引言中描述的同一套基于元数据优化的思想还有另一路落点——**基于文件统计信息的聚合下推**。它参考了 Iceberg 社区为 Spark 做的聚合下推（issue #6622），在 Presto 中同样是由我实现，将作为姊妹篇单独成文：

| 维度 | 分区值元数据（本篇，PR #22080） | 基于文件统计信息的聚合下推（下一篇） |
|:---|:---|:---|
| 元数据来源 | identity 分区列的取值 | 数据文件的 min/max/count 统计 |
| 对列的要求 | 必须是 identity 分区列 | 不要求分区列，但须校验 stats 可信 |
| 支持 count | 不支持 | 支持 `count`/`count(*)` |
| 支持 distinct | 支持 | 不支持 |
| group-by | 有 / 无均可 | 先仅无 group-by，完全下推 |

两者的本质区别在于**信任什么元数据**：分区值元数据精确，但约束列必须是 identity 分区列；文件统计信息覆盖面广、能支持 count，但要为「stats 是否可信」（metrics mode、delete file 等）背上一整套校验——这正是 Spark 那套实现层层 check 的原因。正因这份「元数据可信度」的差异，两条路各有一块对方覆盖不到的区域，是互补而非替代。用本文的语言说：**它们共享的是同一条底线——「元数据必须可信」——但各自的不变量表和背书人并不相同**：本篇的四条不变量（值一致性、存在性、时效性、演进性）由 identity 分区写入路径与不可变文件模型背书，文件统计一路则由 stats 自身的校验（metrics mode、delete file 等）背书。

下一篇会完整展开基于文件统计信息的聚合下推的实现：它如何校验 stats、如何下推 count/min/max、与分区值元数据这条路在同一个优化器体系里如何分工。两篇合起来，才构成 Presto Iceberg「元数据聚合优化」的完整图景。

---

## 结语

`IcebergMetadataOptimizer` 做的事，一句话概括：**在「元数据能精确回答」的范围内，把聚合查询从「扫描」降级为「常量化」**。

它的价值不在某个单点技巧——`LEAST`/`GREATEST` 折叠、`ValuesNode` 枚举、`DiscretePredicates` 都不是新东西——而在于**把「元数据是否可信」这一正确性约束，显式地写成一组可校验的不变量与一一对应的安全网**，让优化只发生在「元数据一定正确」的窄域内，超出这个域宁可原样返回。

这也解释了它的设计风格：白名单硬编码、谓词校验三重冗余、阈值保守、反例测试与正例等重。对一个「省掉的是扫描与 shuffle」的优化而言，**正确性的边际成本远比省下的执行时间贵**。优化器可以激进地少做，但不能错做。

把视角拉高一层：这个优化器与下一篇的基于文件统计信息的聚合下推，其实是同一思想在不同元数据来源上的几次显影。想清楚了这个思想，具体到哪个 connector、用哪种元数据，就只是「守好正确性底线」之后的工程细节了。

（本文基于 [prestodb/presto#22080](https://github.com/prestodb/presto/pull/22080) 的提交内容与评审讨论整理，核心代码位于 `presto-iceberg/src/main/java/com/facebook/presto/iceberg/optimizer/IcebergMetadataOptimizer.java`。）


---

## 欢迎交流

本文基于作者当前的理解与实践经验整理而成，难免存在疏漏或值得进一步探讨之处。

如果您对文中的观点有不同看法，发现任何问题，或有相关实践经验，欢迎通过 [GitHub Issue](https://github.com/hantangwangd/hantangwangd.github.io/issues/new) 与作者交流讨论。

期待与更多同行围绕数据基础设施相关技术展开交流，分享实践经验，共同学习、共同进步。
