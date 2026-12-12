---
description: '工作负载调度文档'
sidebarTitle: '工作负载调度'
slug: /operations/workload-scheduling
title: '工作负载调度'
doc_type: 'reference'
---

当 ClickHouse 同时执行多个查询时，这些查询可能会使用共享资源 (CPU、内存和 IO) 。可以应用调度约束和策略，以规范不同工作负载之间资源的使用和共享。对于所有资源，都可以配置统一的调度层级结构。层级根节点表示共享资源，而叶子节点则是特定的工作负载，用于承载特定查询和后台活动的资源请求与分配。

## 资源 {#resources}

默认情况下，工作负载调度是禁用的。要启用它，需要创建用于调度的资源，以及至少一个工作负载。所有资源彼此独立，可以任意组合使用。

要启用 CPU 调度，需要为 MASTER 或 WORKER 线程创建 CPU 资源 (详见 [CPU scheduling](#cpu_scheduling)) ：

```sql
CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)
```

要为工作负载启用内存预留功能，您必须先创建 MEMORY 资源 (详见[内存预留](#memory-reservations)) ：

```sql
CREATE RESOURCE memory (MEMORY RESERVATION)
```

要启用查询槽位调度，必须先创建 QUERY 资源 (详情请参见[查询槽位调度](#query_scheduling)) ：

```sql
CREATE RESOURCE query (QUERY)
```

要为特定的磁盘启用 IO 调度，你必须为 WRITE 和 READ 访问创建读资源和写资源：

```sql
CREATE RESOURCE resource_name (WRITE DISK disk_name, READ DISK disk_name)
-- or
CREATE RESOURCE read_resource_name (READ DISK read_disk_name)
CREATE RESOURCE write_resource_name (WRITE DISK write_disk_name)
```

一个资源可用于任意数量的磁盘，可用于 READ、WRITE，或同时用于 READ 和 WRITE。还有一种语法可将一个资源用于所有磁盘：

```sql
CREATE RESOURCE all_io (READ ANY DISK, WRITE ANY DISK);
```

资源按共享模式分类：

* **时间共享资源** (CPU、IO、查询槽位) - 管理在调度层级结构叶子节点排队的资源请求。请求会按照层级中定义的策略和约束进行调度。当查询访问相应资源时，就会创建资源请求。例如，当查询从磁盘读取数据，或使用 CPU 进行处理时，系统会在每完成一个工作量子，或通过套接字发送或接收一定字节数时创建资源请求。
* **空间共享资源** (内存) - 管理调度层级结构叶子节点上的资源分配。分配可能处于运行中或待处理状态。待处理的分配会被阻塞，直到释放出足够空间，或其他分配被驱逐 (killed) 。相关决策基于层级中定义的限制和策略。分配与查询 (或后台活动) 之间是一一对应的关系。分配会在查询开始执行时创建，并在查询结束时释放。运行中的分配其大小可以动态增减。

## 工作负载层级结构 {#workloads}

ClickHouse 提供了便捷的 SQL 语法来定义调度层级结构。所有资源都分布在统一的 WORKLOAD 层级结构中。对于特定资源，分配规则的某些细节可以调整，但层级结构本身保持一致。每个 WORKLOAD 都会为每种资源维护必要的调度节点。可以在任意工作负载内创建子工作负载，从而构建出整个层级结构。ClickHouse 不会对工作负载层级结构强制规定任何特定或预定义的结构。没有父级 (即没有 `IN` 子句) 的工作负载即为根工作负载，层级结构中可以包含任意数量的根工作负载——例如，一棵树通过 SQL 定义，另一棵则从配置中加载。所有根工作负载都是一个隐式匿名根 (在 `system.scheduler` 中显示为路径 `/`) 的子级，因此它们之间会像同一棵树中的同级工作负载一样，依据各自的 `weight`、`priority` 和 `precedence` 设置进行调度。

下面是一个层级结构示例，它将所有资源分别分配给 &quot;user&quot; 和 &quot;system&quot; 工作负载，并分别保证 90% 和 10% 的资源份额。请注意，为工作负载定义的权重用于实现 最大最小公平原则，因此只能尽力提供下限保障 (而不是上限限制或配额) 。所有调度都是在每台主机上独立进行的，因此由 `max_*` 设置定义的限制都是按主机生效的。工作负载 &quot;user&quot; 会将其资源进一步细分给 &quot;development&quot; 和 &quot;production&quot; 工作负载，其中 &quot;production&quot; 获得的资源是 &quot;development&quot; 的 3 倍：

```sql
CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)
CREATE RESOURCE memory (MEMORY RESERVATION)
CREATE RESOURCE s3_read (READ DISK s3)
CREATE RESOURCE s3_write (WRITE DISK s3)
CREATE WORKLOAD all SETTINGS max_concurrent_threads_ratio_to_cores = 2, max_memory_ratio = 0.8, max_bytes_per_second = '2Gi'
CREATE WORKLOAD user IN all SETTINGS weight = 9
CREATE WORKLOAD system IN all
CREATE WORKLOAD development IN user
CREATE WORKLOAD production IN user SETTINGS weight = 3
```

```mermaid
graph LR
  subgraph Resources
    cpu["cpu"]
    mem["memory"]
    nr["s3_read"]
    nw["s3_write"]
    mem["memory"]
    oth["..."]
  end

  subgraph Workloads
    all["all"]
    usr["user"]
    sys["system"]
    wl1["..."]
    dev["development"]
    prd["production"]
    wl2["..."]
    all --> |≥90%| usr
    all --> |≥10%| sys
    all --> wl1
    usr --> |≥25%| dev
    usr --> |≥75%| prd
    usr --> wl2
  end

  cpu --> |2xCores| all
  mem --> |0.8xRAM| all
  nr --> |2GBps| all
  nw --> |2GBps| all
  oth --> all
```

无子级的叶子工作负载名称可在查询设置 `SETTINGS workload = 'name'` 中使用。详情请参阅 [工作负载标记](#workload-markup)。

如需自定义工作负载，可以使用以下设置：

* `priority` -  (仅限时间共享) 同级工作负载按静态值提供服务 (值越小，优先级越高) 。驱动抢占。
* `precedence` -  (仅限空间共享) 同级工作负载按静态值准入 (值越小，优先次序越高) 。驱动驱逐和准入。
* `weight` - 具有相同静态优先级或 优先次序 的同级工作负载按权重以公平方式共享资源。影响抢占、驱逐和准入。
* `max_io_requests` - 此工作负载中并发 IO 请求数量的上限。
* `max_bytes_inflight` - 此工作负载中并发请求的在途总字节数上限。
* `max_bytes_per_second` - 此工作负载的字节读取或写入速率上限。
* `max_burst_bytes` - 该工作负载在不被限流的情况下可处理的最大字节数 (对每种资源分别独立计算) 。
* `max_concurrent_threads` - 此工作负载中查询可使用的线程数量上限。
* `max_concurrent_threads_ratio_to_cores` - 与 `max_concurrent_threads` 相同，但会按可用 CPU 核心数进行归一化。
* `max_cpus` - 为此工作负载中的查询提供服务时可使用的 CPU 核心数量上限。
* `max_cpu_share` - 与 `max_cpus` 相同，但会按可用 CPU 核心数进行归一化。
* `max_burst_cpu_seconds` - 该工作负载在不因 `max_cpus` 而被限流的情况下可消耗的最大 CPU 秒数。
* `scheduler` - (仅限时间共享) 此工作负载内各查询之间采用的调度算法：`fifo` (默认，先到先服务) 、`fair` (加权公平排队) 、`las` (最少获得服务优先) 或 `priority` (严格按查询的 `workload_priority` 设置排序) 。请参阅 [查询感知调度](#query_aware_scheduling)。
* `max_memory` - 为此工作负载保留的总内存上限。
* `max_memory_before_spill` - 内存软限制：超过该值后，会在硬性 `max_memory` 限制强制执行驱逐之前，要求该工作负载的查询将可回收内存落盘。Experimental，请参阅 [溢写可回收内存](#spilling-reclaimable-memory)。
* `max_memory_to_spill_ratio` - 与 `max_memory_before_spill` 相同的软限制，但按此工作负载的 `max_memory` 进行归一化。若两者同时设置，则以计算得出的较小阈值为准。

通过工作负载设置指定的所有限制，对每种资源都是相互独立的。例如，设置了 `max_bytes_per_second = '10Mi'` 的工作负载，会对每个读取资源和写入资源分别应用 10 MB/s 的带宽限制。如果需要让读取和写入共用同一个限制，可以考虑对 READ 和 WRITE 访问使用同一个资源。

无法为不同资源指定不同的工作负载层级结构，但可以为特定资源指定不同的工作负载设置值：

```sql
CREATE OR REPLACE WORKLOAD all SETTINGS max_io_requests = 100, max_bytes_per_second = '1Mi' FOR network_read, max_bytes_per_second = '2Mi' FOR network_write
```

另请注意，如果某个工作负载或资源被其他工作负载引用，则无法将其删除。要更新工作负载的定义，请使用 `CREATE OR REPLACE WORKLOAD` 查询。

<Note>
  工作负载设置会被转换为一组相应的调度节点。如需了解更底层的细节，请参阅调度节点[类型和选项](#hierarchy)的说明。
</Note>

## 工作负载标记 {#workload-markup}

可以使用设置 `workload` 为查询打标，以区分不同的工作负载。如果未设置 `workload`，则使用值 &quot;default&quot;。请注意，也可以通过 profile 指定其他值。如果你希望某个用户的所有查询都使用固定的 `workload` 设置值进行标记，可以使用设置约束将 `workload` 固定为该值。

<Warning>
  查询设置 `workload` 只能引用叶子工作负载 (即没有子节点的工作负载) 。
</Warning>

```sql
SELECT count() FROM my_table WHERE value = 42 SETTINGS workload = 'production'
SELECT count() FROM my_table WHERE value = 13 SETTINGS workload = 'development'
```

也可以为后台活动分配 `workload` 设置。合并和变更分别使用 `merge_workload` 和 `mutation_workload` 服务器设置。这些值还可以通过 `merge_workload` 和 `mutation_workload` MergeTree 设置在特定表级别进行覆盖。

## CPU 调度 {#cpu_scheduling}

要为工作负载启用 CPU 调度，请创建 CPU 资源，并为并发线程数设置上限：

```sql
CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)
CREATE WORKLOAD all SETTINGS max_concurrent_threads = 100
```

当 ClickHouse server 使用[多个线程](/zh/reference/settings/session-settings/max-threads#max_threads)执行大量并发查询，且所有 CPU 插槽都被占用时，就会进入过载状态。在过载状态下，每个释放出的 CPU 插槽都会根据调度策略重新调度到相应的工作负载。对于共享同一工作负载的查询，插槽按 round robin 方式分配。对于属于不同工作负载的查询，插槽则按照为各工作负载指定的权重、priority和限制进行分配。

当线程未被阻塞且正在执行 CPU 密集型任务时，就会消耗 CPU 时间。出于调度需要，这里区分两类线程：

* Master thread — 开始执行查询或合并、变更等后台活动的第一个线程。
* 工作线程 — 可由 master 派生出的额外线程，用于执行 CPU 密集型任务。

为了获得更好的响应性，可能需要将 master 线程和工作线程使用的资源分开。当查询设置 `max_threads` 的值较高时，大量工作线程很容易独占 CPU 资源。这样一来，新到达的查询就只能阻塞，等待为其 master 线程分配一个 CPU 插槽后才能开始执行。为避免这种情况，可以使用以下配置：

```sql
CREATE RESOURCE worker_cpu (WORKER THREAD)
CREATE RESOURCE master_cpu (MASTER THREAD)
CREATE WORKLOAD all SETTINGS max_concurrent_threads = 100 FOR worker_cpu, max_concurrent_threads = 1000 FOR master_cpu
```

这将对 master 线程和工作线程分别设置限制。即使 100 个 worker CPU 插槽全都处于忙碌状态，只要还有可用的 master CPU 插槽，新查询就不会被阻塞。它们将先以单线程开始执行。之后，如果 worker CPU 插槽可用，此类查询就可以扩展并派生出工作线程。另一方面，这种方法不会将插槽总数限制在 CPU 处理器数量以内，而运行过多并发线程会影响性能。

限制 master 线程的并发度，并不会限制并发查询的数量。CPU 插槽可能会在查询执行过程中途被释放，然后被其他线程重新获取。例如，在 master 线程并发限制为 2 的情况下，4 个并发查询仍然可以全部并行执行。在这种情况下，每个查询将获得一个 CPU 处理器 50% 的处理能力。要限制并发查询的数量，应使用单独的逻辑，而工作负载目前尚不支持这一点。

可以为工作负载使用独立的线程并发限制：

```sql
CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)
CREATE WORKLOAD all
CREATE WORKLOAD admin IN all SETTINGS max_concurrent_threads = 10
CREATE WORKLOAD production IN all SETTINGS max_concurrent_threads = 100
CREATE WORKLOAD analytics IN production SETTINGS max_concurrent_threads = 60, weight = 9
CREATE WORKLOAD ingestion IN production
```

此配置示例为管理和生产环境分别提供了独立的 CPU 插槽池。生产池由分析和摄取共享。此外，如果生产池过载，在有需要时，释放的 10 个 slot 中有 9 个会被重新分配给分析查询。摄取查询在过载期间只会获得其中的 1 个 slot。这可能会改善面向用户的查询延迟。分析自身有 60 个并发线程的限制，因此始终至少会保留 40 个线程用于支持摄取。在不过载时，摄取可以使用全部 100 个线程。

要将某个查询排除在 CPU 调度之外，请将查询设置 [use&#95;concurrency&#95;control](/zh/reference/settings/session-settings/use#use_concurrency_control) 设为 0。

CPU 调度目前尚不支持合并和变更。

为了让工作负载获得公平的资源分配，需要在查询执行期间进行抢占和缩容。可通过 `cpu_slot_preemption` 服务器设置启用抢占。如果启用，每个线程都会定期续用其 CPU 插槽 (根据 `cpu_slot_quantum_ns` 服务器设置) 。如果 CPU 过载，这种续用可能会阻塞执行。当执行被阻塞较长时间时 (参见 `cpu_slot_preemption_timeout_ms` 服务器设置) ，查询会缩容，并且并发运行的线程数会动态减少。请注意，工作负载之间的 CPU 时间公平性可以得到保证，但在同一工作负载内部，不同查询之间的公平性在某些边缘情况下可能无法保证。

线程持有 CPU 插槽时并不总是在使用 CPU，但默认情况下，即使线程未在使用 CPU，插槽也会一直被占用——因此即便 CPU 处于空闲状态，其他查询也无法使用它。启用 `cpu_slot_parking` 服务器设置后，线程可以在某些不占用 CPU 的等待期间释放 (“停放”) 其 CPU 插槽，并在恢复 CPU 工作时重新获取插槽。这些等待包括：无任务可运行的空闲工作线程、等待远程或异步数据源的线程、正在从存储拉取数据的已缓存读取，以及因读取带宽限流而暂停的线程。并非所有非 CPU 等待都会释放插槽，例如普通的本地文件读取就不会。这样，在某个查询停滞期间，其他查询便可利用释放出来的 CPU 容量，从而在过载情况下提升 CPU 利用率并降低查询延迟。仅当 `cpu_slot_preemption` 已启用，且由单个 CPU 资源同时定义 `MASTER THREAD` 和 `WORKER THREAD` (如上文 `CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)` 示例所示) 时，停放机制才会生效；在其他配置下则不起作用。

<Warning>
  插槽调度提供了一种控制[查询并发度](/zh/reference/settings/session-settings/max-threads#max_threads)的方式，但除非将服务器设置 `cpu_slot_preemption` 设为 `true`，否则无法保证 CPU 时间的公平分配；此时，公平性仅基于竞争工作负载之间 CPU 插槽的分配次数来实现。这并不意味着各工作负载获得的 CPU 秒数相等，因为在没有抢占的情况下，CPU 插槽可能被无限期持有。线程在开始时获取插槽，并在工作完成后将其释放。
</Warning>

<Note>
  声明 CPU 资源后，[`concurrent_threads_soft_limit_num`](/zh/reference/settings/server-settings/settings/concurrent-threads#concurrent_threads_soft_limit_num) 和 [`concurrent_threads_soft_limit_ratio_to_cores`](/zh/reference/settings/server-settings/settings/concurrent-threads#concurrent_threads_soft_limit_ratio_to_cores) 设置将不再生效。此时，系统会改用工作负载设置 `max_concurrent_threads` 来限制分配给特定工作负载的 CPU 数量。若要实现之前的行为，请仅创建 WORKER THREAD 资源，将工作负载 `all` 的 `max_concurrent_threads` 设置为与 `concurrent_threads_soft_limit_num` 相同的值，并使用 `workload = "all"` 查询设置。此配置等同于将 [`concurrent_threads_scheduler`](/zh/reference/settings/server-settings/settings/concurrent-threads#concurrent_threads_scheduler) 设置为 &quot;fair&#95;round&#95;robin&quot;。
</Note>

## 查询感知调度 {#query_aware_scheduling}

`weight` 和 `priority` 工作负载设置用于在*各工作负载之间*调度资源。如需控制*单个工作负载内部*的各个查询如何共享时间共享资源，请为该工作负载选择 `scheduler`：

```sql
CREATE WORKLOAD all SETTINGS scheduler = 'fair'
```

* **`fifo`** (默认) — 先到先服务，保留原有行为。它不会导致饥饿，但不提供公平性，并且会忽略 `weight` 及相关的按查询设置。
* **`fair`** — 加权公平排队：每个查询按其 `weight` (一个查询设置，默认值为 `1`) 的比例获得资源份额，且不会有查询被饿死。
* **`las`** — 最少获得服务 (least-attained-service) ：迄今为止消耗该资源最少的查询优先获得服务 (按级别分桶，查询的消耗量每翻一倍就下降一个级别) 。在混合工作负载下，这能最大限度地降低短查询的延迟，但长时间运行的查询可能会因源源不断的短查询而被饿死——如果需要无饥饿保证，请优先使用 `fair`。
* **`priority`** — 按查询的 `workload_priority` 设置 (`Int64` 类型，数值越小优先级越高) 进行严格优先级调度。查询按优先级顺序获得服务，同一优先级内按 FIFO 处理。默认值 `0` 为中性基线；负值会使查询优先级高于默认级别，正值则使其低于默认级别。与所有严格优先级方案一样，它可能导致低优先级查询饥饿。

`scheduler` 仅适用于时间共享资源 (CPU 和 IO) ，并且可以通过 `FOR <resource>` 子句为每种资源单独设置。在现有工作负载上更改它会就地切换算法，不会中断其他资源。

对于 CPU 资源，`scheduler` 及下述按查询设置仅在启用 CPU 插槽抢占 (`cpu_slot_preemption = 1`，默认值) 时才有意义。未启用抢占时，CPU 插槽计入的是固定的单插槽开销，而非实际 CPU 时间，因此这些设置将无法反映实际的 CPU 消耗。

在 `fair` 调度器下，查询的有效权重可以**随运行逐步降低**，从而使较短或较新的查询获得更大的份额。这由以下按查询设置控制 (默认均为禁用) ：

| 查询设置                          | 作用                                                                                   |
| ----------------------------- | ------------------------------------------------------------------------------------ |
| `weight`                      | 查询的基础公平调度权重 (默认值为 `1.0`) 。                                                           |
| `weight_lowering_age_seconds` | 当查询的挂钟运行时长超过该值时，降低其权重。`0` 表示禁用。                                                      |
| `weight_lowering_cpu_seconds` | 当查询累计获得的 CPU 秒数达到该值时，降低其权重 (CPU 资源) 。`0` 表示禁用。                                       |
| `weight_lowering_io_bytes`    | 当查询累计获得的 IO 字节数达到该值时，降低其权重 (IO 资源) 。`0` 表示禁用。                                        |
| `weight_lowering_factor`      | 超过阈值时权重所乘的系数 (例如 `0.25`) 。最先触发的阈值即应用完整的降权；各阈值不会叠加。`1.0` 表示禁用降权。取值会被限制在 `[0, 1]` 范围内。 |

```sql
-- Enable fair scheduling for the workload (once):
CREATE OR REPLACE WORKLOAD all SETTINGS scheduler = 'fair';

-- Then, per query: keep full weight until it burns 10 CPU-seconds, after which it is de-prioritised.
SELECT ... SETTINGS workload = 'all', weight_lowering_cpu_seconds = 10, weight_lowering_factor = 0.1;
```

## 线程与 CPU {#threads_vs_cpus}

控制工作负载 CPU 消耗有两种方式：

* 线程数限制：`max_concurrent_threads` 和 `max_concurrent_threads_ratio_to_cores`
* CPU 限流：`max_cpus`、`max_cpu_share` 和 `max_burst_cpu_seconds`

<Warning>
  只有在启用 `cpu_slot_preemption` 服务器设置时，CPU 限流设置才会生效，否则会被忽略。
</Warning>

第一种方式允许根据当前服务器负载动态控制一个查询可以创建多少个线程。它实际上会降低查询设置 `max_threads` 所指定的上限。第二种方式则使用令牌桶算法对工作负载的 CPU 消耗进行限流。它不会直接影响线程数，而是限制该工作负载中所有线程的 CPU 总消耗。

使用 `max_cpus` 和 `max_burst_cpu_seconds` 的令牌桶限流含义如下：在任意长度为 `delta` 秒的时间间隔内，工作负载中所有查询的 CPU 总消耗都不能超过 `max_cpus * delta + max_burst_cpu_seconds` 个 CPU 秒。从长期来看，它将平均消耗限制在 `max_cpus`，但短期内可以超过这一限制。例如，给定 `max_burst_cpu_seconds = 60` 和 `max_cpus=0.001`，则可以在不被限流的情况下运行 1 个线程 60 秒、2 个线程 30 秒，或 60 个线程 1 秒。`max_burst_cpu_seconds` 的默认值为 1 秒。在并发线程很多时，较小的值可能会导致允许的 `max_cpus` 核心无法得到充分利用。

线程在持有 CPU 插槽时，可能处于以下三种主要状态之一：

* **Running:** 实际占用 CPU 资源。处于此状态的时间会计入 CPU 限流。
* **Ready:** 等待 CPU 可用。不计入 CPU 限流。
* **Blocked:** 正在执行 IO 操作或其他阻塞式系统调用 (例如等待互斥锁) 。不计入 CPU 限流。

下面来看一个同时结合 CPU 限流和线程数限制的配置示例：

```sql
CREATE RESOURCE cpu (MASTER THREAD, WORKER THREAD)
CREATE WORKLOAD all SETTINGS max_concurrent_threads_ratio_to_cores = 2
CREATE WORKLOAD admin IN all SETTINGS max_concurrent_threads = 2, priority = -1
CREATE WORKLOAD production IN all SETTINGS weight = 4
CREATE WORKLOAD analytics IN production SETTINGS max_cpu_share = 0.7, weight = 3
CREATE WORKLOAD ingestion IN production
CREATE WORKLOAD development IN all SETTINGS max_cpu_share = 0.3
```

这里，我们将所有查询的线程总数限制为可用 CPU 数量的 2 倍。Admin 工作负载最多只能使用两个线程，与可用 CPU 的数量无关。Admin 的优先级为 -1 (低于默认值 0) ，因此在需要时会优先获得任意 CPU 插槽。当 Admin 没有运行查询时，CPU 资源会在 production 和 development 工作负载之间分配。CPU 时间的保障份额基于权重 (4:1) ：production 至少获得 80% (如果有需要) ，development 至少获得 20% (如果有需要) 。权重决定的是保障份额，而 CPU throttling 决定的是上限：production 不受限制，可以占用 100%，而 development 的上限为 30%，即使没有其他工作负载的查询，这个上限也会生效。Production 工作负载不是叶子节点，因此它的资源会按权重 (3:1) 在 analytics 和 ingestion 之间拆分。这意味着 analytics 至少有 0.8 * 0.75 = 60% 的保障份额，并且根据 `max_cpu_share`，其总 CPU 资源上限为 70%。而 ingestion 至少有 0.8 * 0.25 = 20% 的保障份额，同时没有上限。

<Note>
  如果你希望最大化 ClickHouse server 的 CPU 利用率，请避免对根工作负载 `all` 使用 `max_cpus` 和 `max_cpu_share`。相反，应将 `max_concurrent_threads` 设置得更高。例如，在一个具有 8 个 CPU 的系统上，可设置 `max_concurrent_threads = 16`。这样一来，8 个线程可以运行 CPU 任务，同时另外 8 个线程可以处理 I/O 操作。额外的线程会制造 CPU 压力，从而确保调度规则得以执行。相比之下，设置 `max_cpus = 8` 永远不会产生 CPU 压力，因为 server 无法超过可用的 8 个 CPU。
</Note>

## 内存预留 {#memory-reservations}

<Note>
  内存预留调度目前处于 Experimental 阶段。只有在存在 `MEMORY RESERVATION` 资源时才会生效，其 SQL 接口和行为可能会在未来的发行版中发生变化。当前尚不支持合并和变更，对正在运行的查询进行驱逐也只是尽力而为：它会在查询的下一个内存同步点生效，而不是立即生效。
</Note>

要为工作负载启用内存预留，请创建 `MEMORY RESERVATION` 资源，并通过工作负载设置至少为总预留内存配置一个限制：

```sql
CREATE RESOURCE memory (MEMORY RESERVATION)
CREATE WORKLOAD all SETTINGS max_memory = '2Gi'
```

ClickHouse 会跟踪所有查询和后台活动的内存分配。已分配的字节数会沿调度层级逐级汇总到根节点。每个查询在其所属的叶子工作负载中都有一个对应的分配。如果查询的 `reserve_memory` 设置大于零，则该分配会以待处理 状态创建。处于待处理 状态的分配会在工作负载层级中预留所请求的内存量。如果没有足够的可用内存，该分配会一直保持待处理，直到释放出足够的内存，或者其他分配被逐出 (killed) 。当分配获准后，它会变为运行中。处于运行中 状态的分配会根据查询的内存消耗动态增大或缩小。分配的生命周期可以用下图的状态图表示：

```mermaid
stateDiagram-v2
    [*] --> Pending: init [reserve_memory > 0]
    [*] --> Running: init [reserve_memory == 0]

    Pending --> Running: admit

    state Running {
        %% Region 1: increase flow
        NotIncreasing --> Increasing: request
        Increasing --> NotIncreasing: approve

        --

        %% Region 2: decrease flow
        NotDecreasing --> Decreasing: request
        Decreasing --> NotDecreasing: approve
    }

    Running --> Killed: evict
    Running --> Released: finish
```

叶子工作负载的待处理分配按 FIFO 顺序准入。当多个工作负载都有待处理分配时，会根据优先次序和权重设置决定准入顺序。优先次序更高的工作负载会先获得分配。具有相同优先次序的同级工作负载会按权重以最大最小公平原则共享内存，这意味着归一化内存使用量更低的工作负载 (即当前使用量加上请求增加量后，再除以权重) 会先获得分配。在驱逐时则采用相反的逻辑。当需要释放内存时，优先次序较低且归一化内存使用量较高的工作负载会先被驱逐。

请注意，时间共享资源使用 priority，而空间共享资源使用 优先次序。它们是彼此独立的设置，可以设为不同的值。更高的 priority 表示非破坏性抢占 (延迟或节流) ，而更高的 优先次序 则可能意味着破坏性驱逐 (报错并停止) 。某个工作负载在 CPU 调度中可以具有较高的 priority，但在内存预留中采用相同的 优先次序，以避免驱逐其他工作负载并丢失它们已经完成的工作。

每个设置了 `max_memory` 限制的工作负载都会确保其子树中已分配的总内存不超过该限制。如果待处理分配或增长中的分配会超出该限制，则会启动驱逐流程来释放内存。驱逐流程会选择一个要被终止的目标。killer 和 victim 的最近公共祖先工作负载会在以下情况下阻止驱逐：

* 待处理分配不能驱逐同一工作负载中运行中的分配。 (killer 和 victim 工作负载相同) 。
* 优先次序较低的待处理分配绝不会终止优先次序较高的工作负载。
* 待处理分配不能终止优先次序相同的分配。请注意，优先次序相同的运行中分配可能会根据归一化内存使用量相互驱逐。
  如果驱逐被阻止，或者未能释放足够的内存，则新分配会被阻塞，直到有足够的内存被释放。这些规则允许查询在内存压力下排队等待，并提供了一种便捷方式来避免 MEMORY&#95;LIMIT&#95;EXCEEDED 错误。

<Note>
  工作负载限制独立于其他限制内存消耗的方法，例如查询设置 [max&#95;memory&#95;usage](/zh/reference/settings/session-settings/max-memory-usage#max_memory_usage)。它们可以结合使用，以更好地控制内存消耗。还可以基于用户 (而非工作负载) 设置独立的内存限制，但这种方式灵活性较差，也不提供内存预留和待处理查询排队等功能。参见 [Memory overcommit](/zh/concepts/features/configuration/settings/memory-overcommit)
</Note>

工作负载设置 `max_waiting_queries` 用于限制该工作负载的待处理分配数量。达到限制后，server 会返回错误 `SERVER_OVERLOADED`。请注意，`max_waiting_queries` 不会被子节点工作负载继承，并且仅对叶子工作负载有意义。

内存预留调度目前尚不支持合并和变更。

只有 `reserve_memory` 设置大于零的查询，才会在等待内存预留时被阻塞。不过，`reserve_memory` 为零的查询也会计入其工作负载的内存占用，必要时还可能被驱逐，以便为其他待处理或持续增长的内存分配释放内存。没有正确工作负载标记的查询不受内存预留调度的约束，也不能被调度器驱逐。

要为查询提供非弹性的内存预留，请将 `reserve_memory` 和 `max_memory_usage` 这两个查询设置设为相同的值。在这种情况下，查询会预留固定数量的内存，且无法动态增加其分配。请注意，在没有内存压力的情况下，弹性内存预留可以在不被终止的前提下，从 `reserve_memory` 增加到 `max_memory_usage`。但即使实际内存消耗更低，也不能减少到 `reserve_memory` 以下。

来看一个配置示例：

```sql
CREATE RESOURCE memory (MEMORY RESERVATION)
CREATE WORKLOAD all SETTINGS max_memory = '10Gi'
CREATE WORKLOAD system IN all SETTINGS weight = 1
CREATE WORKLOAD user IN all SETTINGS weight = 9
CREATE WORKLOAD production IN user SETTINGS precedence = 1, weight = 3
CREATE WORKLOAD staging IN user SETTINGS precedence = 1, weight = 1
CREATE WORKLOAD testing IN user SETTINGS precedence = 2
```

在此示例中，所有查询和后台活动保留的总内存不能超过 10 GiB。system 工作负载至少保证 1 GiB (10 GiB 的 10%) ，而 user 工作负载至少保证 9 GiB (10 GiB 的 90%) 。在 user 工作负载内部，production 和 staging 工作负载按权重 (3:1) 共享内存，且优先次序同为 1。testing 工作负载的优先次序为 2，低于 production 和 staging。因此，testing 工作负载只能使用 production 和 staging 未使用的内存。

如果出现内存压力，testing 工作负载的内存分配会最先被驱逐。随后，如果还需要释放更多内存，并且 staging 工作负载 和 production 工作负载 超过各自的保证值，则 staging 工作负载 的内存分配会先于 production 工作负载 的内存分配被驱逐。请注意，production 和 staging 中处于等待状态的查询可以驱逐 testing 工作负载 中正在运行的内存分配以释放内存，但它们彼此不能相互驱逐，因为它们具有相同的优先次序。在内存压力情况下，它们会在队列中等待，这使系统能够避免因并发执行的查询过多而导致的 MEMORY&#95;LIMIT&#95;EXCEEDED 错误。

请注意，system 工作负载的优先次序为 0 (default) ，高于 production、staging 和 testing 工作负载，但它们并不是同级工作负载。它们最近的共同祖先是工作负载 all，其两个子节点具有相同的优先次序。因此，处于等待状态的 system 工作负载 不能驱逐其中任何一个，反之亦然。这确保了 system 活动不容易被驱逐。

### 落盘可回收内存 {#spilling-reclaimable-memory}

除了硬性的 `max_memory` 限制之外，工作负载还可以定义一个更低的*软性*内存限制，在硬限制强制执行驱逐之前，先触发将可回收内存落盘到磁盘。可回收内存是指查询所分配的内存中，可由其运算符序列化到磁盘并按需重新加载的部分 (例如外部排序中已排序的连续序列，或中间聚合状态) ；与之相对的是必须保留在 RAM 中的不可回收内存。

软限制通过两个工作负载设置进行配置；若两者均已设置，则以计算得出的较小阈值为准：

```sql
CREATE RESOURCE memory (MEMORY RESERVATION)
-- Absolute soft limit:
CREATE WORKLOAD all SETTINGS max_memory = '10Gi', max_memory_before_spill = '7Gi'
-- Or as a fraction of this workload's own max_memory:
CREATE OR REPLACE WORKLOAD all SETTINGS max_memory = '10Gi', max_memory_to_spill_ratio = 0.7
```

当某个工作负载子树中已分配的内存超过其软限制时，调度器会要求持有可回收内存的查询将数据落盘。多个查询可以并发落盘，从而将内存使用量降至软限制以下。

超过软限制本身并不会阻塞或驱逐查询：落盘由选定的运算符在执行期间完成。请在软限制与硬限制之间留出一定差值，为落盘预留资源余量。如果该工作负载下没有任何可回收内存，则不会发出落盘请求，硬限制 `max_memory` 仍是唯一的兜底保障。请在涵盖所有待管控工作负载的上级工作负载上设置软限制。只有在单根层次结构中，根工作负载 `all` 上的限制才具有全局效力；同级的其他根不在其作用域内。嵌套的工作负载可以定义各自的软限制。

:::note
可回收内存的落盘是实验性功能，构建于内存预留调度之上 (后者本身也是实验性功能) 。已支持的运算符包括外部排序、聚合、可落盘的哈希连接、外部 `DISTINCT` 和 `LIMIT BY`，以及子查询 `IN` 集合。这些集合在构建和使用阶段均可落盘，即使已禁用单查询级别的外部集合阈值也不受影响。可回收的内存量取决于各运算符当前所处的执行阶段。低于查询设置 `min_bytes_to_spill` 的可回收内存估算值会被忽略。若未报告任何可回收内存，软限制将不起作用，其行为与仅使用硬限制 `max_memory` 时完全相同。
:::

## 查询槽位调度 {#query_scheduling}

要为 工作负载 启用查询槽位调度，请创建 QUERY 资源，并为并发查询数或每秒查询数设置上限：

```sql
CREATE RESOURCE query (QUERY)
CREATE WORKLOAD all SETTINGS max_concurrent_queries = 100, max_queries_per_second = 10, max_burst_queries = 20
```

工作负载设置 `max_concurrent_queries` 用于限制给定工作负载可同时运行的并发查询数。它相当于查询设置 [`max_concurrent_queries_for_all_users`](/zh/reference/settings/session-settings/max-concurrent#max_concurrent_queries_for_all_users) 和服务器设置 [max&#95;concurrent&#95;queries](/zh/reference/settings/server-settings/settings/max-concurrent#max_concurrent_queries)。异步 insert 查询以及某些特定查询 (如 KILL) 不计入此限制。

工作负载设置 `max_queries_per_second` 和 `max_burst_queries` 通过令牌桶限流器限制该工作负载的查询数量。它保证在任意时间间隔 `T` 内，新开始执行的查询数不会超过 `max_queries_per_second * T + max_burst_queries`。

工作负载设置 `max_waiting_queries` 用于限制该工作负载的等待中查询数。达到该限制时，服务器会返回错误 `SERVER_OVERLOADED`。请注意，`max_waiting_queries` 不会被子工作负载继承，并且仅对叶子工作负载有意义。

<Note>
  被阻塞的查询会无限期等待，并且在所有约束条件都满足之前，不会出现在 `SHOW PROCESSLIST` 中。
</Note>

## 服务器级限制 {#server_wide_limits}

服务器设置 `workloads_respect_server_cpu_limit` 和 `workloads_respect_server_memory_limit` 会通过工作负载调度器来应用服务器级限制 `concurrent_threads_soft_limit_num` 和 `max_server_memory_usage`。除非已为同一角色定义了资源，否则它们会创建资源 `__server_cpu__` (`MASTER THREAD, WORKER THREAD`) 和 `__server_memory__` (`MEMORY RESERVATION`) ，并设置根工作负载 (名称为空的工作负载) 的 `max_concurrent_threads` 和 `max_memory`，使所有工作负载共享同一份预算。

启用 `workloads_respect_server_memory_limit` 后，根工作负载还会获得一个内存软限制：其 `max_memory_to_spill_ratio` 会被设置为服务器设置 `workloads_server_memory_to_spill_ratio` 的值 (默认为 `0.8`，设为 `0` 则禁用) 。当所有工作负载合计预留的内存超过预算的这一比例时，系统会要求查询将可回收内存落盘，参见 [溢写可回收内存](#spilling-reclaimable-memory)。各工作负载仍可自行定义软限制。

<Note>
  请同时启用 `implicit_default_workload`，或定义一个 `default` 工作负载。只有被归入某个工作负载的查询才受这些预算约束。如果没有 `default` 工作负载，那么使用默认 `workload` 设置值的查询，以及默认工作负载中的合并与变更，将完全不受 CPU 限制，因为 CPU 一旦交由工作负载调度器调度，内置的并发度控制便不再生效。后台合并与变更不会从工作负载中预留内存，因此其内存占用不计入内存预算。
</Note>

## 工作负载和资源存储 {#workload_entity_storage}

所有工作负载和资源的定义都会以 `CREATE WORKLOAD` 和 `CREATE RESOURCE` 查询的形式持久化存储在磁盘上的 `workload_path` 或 ZooKeeper 中的 `workload_zookeeper_path`。为确保节点之间的一致性，建议使用 ZooKeeper 存储。或者，也可以将 `ON CLUSTER` 子句与磁盘存储配合使用。

创建和删除工作负载及资源需要 `CREATE WORKLOAD`、`CREATE RESOURCE`、`DROP WORKLOAD` 和 `DROP RESOURCE` 特权。这些特权不属于 `CREATE` 和 `DROP` 特权组，因此必须单独显式授予，或通过 `GRANT ALL` 授予。

## 基于配置的工作负载和资源 {#config_based_workloads}

除了基于 SQL 的定义外，还可以在服务器配置文件中预先定义工作负载和资源。这在云环境中很有用，因为有些限制受基础设施约束，而另一些限制则可由客户调整。基于配置的对象优先于通过 SQL 定义的对象，且不能使用 SQL 命令修改或删除。

### 配置格式 {#config_based_workloads_format}

```xml
<clickhouse>
    <resources_and_workloads>
        CREATE RESOURCE memory (MEMORY RESERVATION);
        CREATE RESOURCE s3disk_read (READ DISK s3);
        CREATE RESOURCE s3disk_write (WRITE DISK s3);
        CREATE WORKLOAD all SETTINGS max_memory = '2Gi', max_io_requests = 500 FOR s3disk_read, max_io_requests = 1000 FOR s3disk_write, max_bytes_per_second = '1280Mi' FOR s3disk_read, max_bytes_per_second = '3200Mi' FOR s3disk_write;
        CREATE WORKLOAD production IN all SETTINGS weight = 3;
    </resources_and_workloads>
</clickhouse>
```

该配置使用与 `CREATE WORKLOAD` 和 `CREATE RESOURCE` 语句相同的 SQL 语法。所有查询都必须是有效的。在配置中定义的工作负载，其父工作负载以及 `FOR` 所引用的资源也必须在配置中定义。由 SQL 定义的工作负载可以作为基于配置的工作负载的子工作负载。如果仍有由 SQL 定义的工作负载引用某个工作负载或资源，请勿将其从配置中移除，否则服务器将无法加载这些由 SQL 定义的工作负载。

### 使用建议 {#config_based_workloads_usage_recommendations}

对于云环境，典型的设置可能包括：

1. 在配置中定义根工作负载和网络 IO 资源，以设置基础设施限制
2. 设置 `throw_on_unknown_workload` 以强制执行这些限制
3. 创建 `CREATE WORKLOAD default IN all`，以自动将限制应用于所有查询 (因为 `workload` 查询设置的默认值是 &#39;default&#39;)
4. 允许用户在已配置的层级结构内创建其他工作负载

这样可以确保所有后台活动和查询都遵守基础设施限制，同时仍为用户特定的调度策略保留灵活性。

另一个用例是为异构集群中的不同节点使用不同的配置。

## 严格资源访问 {#strict_resource_access}

为了强制所有查询遵循资源调度策略，可以使用一个服务器设置：`throw_on_unknown_workload`。如果将其设置为 `true`，则每个查询都必须使用有效的 `workload` 查询设置，否则会抛出 `RESOURCE_ACCESS_DENIED` 异常。如果将其设置为 `false`，这类查询就不会使用资源调度器，也就是说，它将获得对任意 `RESOURCE` 的无限制访问。查询设置 `use_concurrency_control = 0` 允许查询绕过 CPU 调度器，并获得对 CPU 的无限制访问。要强制启用 CPU 调度，请创建一个设置约束，使 `use_concurrency_control` 保持为只读常量值。

<Note>
  除非已执行 `CREATE WORKLOAD default`，否则不要将 `throw_on_unknown_workload` 设置为 `true`。如果在启动期间执行了未显式设置 `workload` 的查询，可能会导致服务器启动问题。
</Note>

### 调度节点层级 {#hierarchy}

从调度子系统的角度看，每个资源都对应一个调度节点层级。ClickHouse 会根据 WORKLOAD 和 RESOURCE 的定义自动创建所有必需的调度节点。调度节点属于底层实现细节，可通过 [system.scheduler](/zh/reference/system-tables/scheduler) 表查看。

```sql
CREATE RESOURCE network_write (WRITE DISK s3)
CREATE RESOURCE memory (MEMORY RESERVATION)
CREATE WORKLOAD all SETTINGS max_io_requests = 100, max_memory = '2Gi'
CREATE WORKLOAD development IN all
CREATE WORKLOAD production IN all SETTINGS weight = 3
```

```mermaid
graph TD
    nw_root(["network_write"])
    -->nw_all{{"all"}}
    -->nw_semp[\"semaphore"/]
    -->|100 concurrent requests| nw_fair("p0_fair")
    -->|75% bandwidth| nw_prod{{"production"}}
    -->nw_prod_q["queue"]
    nw_fair
    -->|25% bandwidth| nw_dev{{"development"}}
    -->nw_dev_q["queue"]

    mem_root(["memory"])
    -->mem_all{{"all"}}
    -->mem_semp[\"limit"/]
    -->|2Gi RAM| mem_fair("p0_fair")
    -->|75% RAM| mem_prod{{"production"}}
    -->mem_prod_q["queue"]
    mem_fair
    -->|25% RAM| mem_dev{{"development"}}
    -->mem_dev_q["queue"]
```

**时间共享节点类型：**

* `inflight_limit` (constraint) - 如果并发进行中的请求数超过 `max_requests`，或其总成本超过 `max_cost`，则会阻塞；必须只有一个子节点。
* `bandwidth_limit` (constraint) - 如果当前带宽超过 `max_speed` (0 表示不受限制) ，或突发量超过 `max_burst` (默认为 `max_speed`) ，则会阻塞；必须只有一个子节点。
* `fair` (policy) - 按照最大最小公平原则，从其某个子节点中选择下一个要处理的请求；子节点可指定 `weight` (默认为 1) 。
* `priority` (policy) - 按照静态优先级，从其某个子节点中选择下一个要处理的请求 (值越小，优先级越高) ；子节点应指定 `priority` (默认为 0) 。
* `queue` - 层级结构中的叶节点，可容纳超出资源容量的请求。

**空间共享节点类型：**

* `limit` - 确保子节点的总分配量不超过限制；必要时会在子树中触发驱逐流程；必须只有一个子节点。
* `fair_allocation` - 按照最大最小公平原则执行驱逐；待处理分配绝不会驱逐正在运行的分配；子节点可指定 `weight` (默认为 1) 。
* `precedence_allocation` - 按照静态优先次序执行驱逐 (值越小，优先次序越高) ；高优先次序的待处理分配会驱逐低优先次序的分配；子节点应指定 `precedence` (默认为 0) 。
* `queue` - 层级结构中的叶节点，可容纳正在运行和待处理的分配。

## 备份和恢复 {#backup-restore}

可以将 SQL 定义的工作负载和资源包含在 ClickHouse 备份中：

```sql
BACKUP TABLE system.workloads, TABLE system.resources TO Disk('backups', 'wl_backup');
```

仅会备份由 SQL 定义的对象。基于配置的工作负载和资源 (在服务器配置文件中通过 `<resources_and_workloads>` 定义) 不包括在内——它们属于服务器配置，应另行备份。

始终在同一条命令中同时备份和恢复 `system.workloads` 与 `system.resources`。工作负载可以引用资源 (通过 `SETTINGS ... FOR <resource>`) 和父工作负载，而仅备份 `system.workloads` 不会一并备份所引用的资源定义。如果恢复的工作负载所引用的资源既不在备份中，也不存在于目标服务器上，恢复将失败。

要从备份中恢复工作负载和资源：

```sql
RESTORE TABLE system.workloads, TABLE system.resources FROM Disk('backups', 'wl_backup');
```

恢复需要 `CREATE WORKLOAD` 和 `CREATE RESOURCE` 特权。默认情况下，现有对象会保持不变 (即 `if not exists` 语义) ；下方的 `create_workloads_and_resources` 设置用于指定如何处理已存在的对象。如果服务器使用 ZooKeeper 存储 (`workload_zookeeper_path`) ，集群中仅有一个副本会创建各对象；其他副本会通过常规复制机制同步该变更。

对于复制部署，可以使用 `ON CLUSTER` 备份和恢复这两个表：

```sql
BACKUP TABLE system.workloads, TABLE system.resources ON CLUSTER '{cluster}' TO S3('https://...', 'key', 'secret');
RESTORE TABLE system.workloads, TABLE system.resources ON CLUSTER '{cluster}' FROM S3('https://...', 'key', 'secret');
```

:::note
`create_workloads_and_resources` 恢复设置用于指定在恢复过程中如何处理已存在的工作负载或资源 (它并不控制是否恢复这些对象) 。可取以下值：

* `if not exists` (默认) — 保持已存在的对象不变，仅创建缺失的对象；
* `create` — 若待恢复的对象中有任何一个已存在，则恢复失败；
* `replace` — 使用备份中的定义覆盖已存在的对象 (此选项还需要 `DROP WORKLOAD` / `DROP RESOURCE` 特权) 。
  :::

## 另请参阅 {#see-also}

* [CREATE WORKLOAD](/zh/reference/statements/create/workload)
* [CREATE RESOURCE](/zh/reference/statements/create/resource)
* [system.scheduler](/zh/reference/system-tables/scheduler)
* [system.workloads](/zh/reference/system-tables/workloads)
* [system.resources](/zh/reference/system-tables/resources)
* [merge&#95;workload](/zh/reference/settings/merge-tree-settings/merge#merge_workload) MergeTree 设置
* [merge&#95;workload](/zh/reference/settings/server-settings/settings/merge#merge_workload) 全局服务器设置
* [mutation&#95;workload](/zh/reference/settings/merge-tree-settings/other#mutation_workload) MergeTree 设置
* [mutation&#95;workload](/zh/reference/settings/server-settings/settings/other#mutation_workload) 全局服务器设置
* [workload&#95;path](/zh/reference/settings/server-settings/settings/workload#workload_path) 全局服务器设置
* [workload&#95;zookeeper&#95;path](/zh/reference/settings/server-settings/settings/workload#workload_zookeeper_path) 全局服务器设置
* [cpu&#95;slot&#95;preemption](/zh/reference/settings/server-settings/settings/cpu-slot#cpu_slot_preemption) 全局服务器设置
* [cpu&#95;slot&#95;quantum&#95;ns](/zh/reference/settings/server-settings/settings/cpu-slot#cpu_slot_quantum_ns) 全局服务器设置
* [cpu&#95;slot&#95;preemption&#95;timeout&#95;ms](/zh/reference/settings/server-settings/settings/cpu-slot#cpu_slot_preemption_timeout_ms) 全局服务器设置