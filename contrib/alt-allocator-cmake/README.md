# Alternative allocators, for benchmarks only

This directory lets ClickHouse be built with an allocator other than jemalloc, to compare allocators on the same code
(ClickBench: sequential runs and concurrent QPS). It is not meant for production builds: the heap profiler, the
`jemalloc`-specific system tables and metrics, and the purging commands are absent in such a build.

The sources of the allocators are not in the repository. Point `ALT_ALLOCATOR_SOURCE_DIR` to a checkout:

| Allocator | Version used | Repository |
|---|---|---|
| `mimalloc` | v3.7.2 | https://github.com/microsoft/mimalloc |
| `tcmalloc` | `0c30c0f90303` (the new one, with per-CPU caches) | https://github.com/google/tcmalloc |
| `snmalloc` | 0.7.6 | https://github.com/microsoft/snmalloc |
| `rpmalloc` | 2.0.1 | https://github.com/mjansson/rpmalloc |
| `fibmalloc` | `a7d1b6729e15` (branch `release`, 2026-12-15), with the `micron` library at `e9d603dae6c2` that it pins | https://github.com/rfgplk/fibmalloc |

```
cmake ... -DENABLE_JEMALLOC=0 -DALT_ALLOCATOR=<mimalloc|tcmalloc|snmalloc|rpmalloc|fibmalloc> -DALT_ALLOCATOR_SOURCE_DIR=<checkout>
          [-DALT_ALLOCATOR_DEFINES="A=1;B=2"]
```

fibmalloc is a set of C++23 headers inside the headers of `micron`: its `ALT_ALLOCATOR_SOURCE_DIR` is not the checkout but the
include tree that `patches/fibmalloc_clickhouse.py <checkout> <directory>` makes (it runs `scripts/standalone.py --headers-only`
of the checkout). The script is needed for the stock allocator too: with clang on AArch64 and `+crypto` a header of `micron`
uses builtins that clang does not have. `fibmalloc_shim.cpp` adapts the allocator to the interface.

The allocator is called through `include/alt_allocator.h` from `src/Common/AllocationInterceptors.h`, `src/Common/memory.h`
and `src/Common/malloc.cpp` in the same way as jemalloc: directly, with memory tracking around the calls.
`-DENABLE_JEMALLOC=0` without `ALT_ALLOCATOR` gives the allocator of the C library (musl).

## Patches

Out of the box every one of these allocators is 1.1 to 1.3 times slower than jemalloc on the hot runs of ClickBench
(geometric mean over the queries) and gives 0.43 to 0.54 of its QPS under concurrent load on a machine with two NUMA
nodes. The scripts in `patches/` remove the causes. Every change is behind a compile definition, so the same patched
sources also build the stock allocator; every script is idempotent and documents its gates in its header.

| Script | Apply to | Best configuration found |
|---|---|---|
| `mimalloc_clickhouse.py` | mimalloc checkout | `-DALT_ALLOCATOR_DEFINES="MI_CH_NO_REALLOC_TAIL_RESET=1;MI_CH_NUMA_STRICT=1;MI_CH_LIFO_FREE=1" -DALT_MIMALLOC_STATS=0` |
| `tcmalloc_clickhouse.py` | tcmalloc checkout | `-DALT_ALLOCATOR_DEFINES="TCMALLOC_INTERNAL_NUMA_AWARE=1;TCMALLOC_INTERNAL_CH_LARGE_CLASSES=1;TCMALLOC_INTERNAL_CH_TRANSFER_BYTES=34359738368;TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES=131072"`, environment `TCMALLOC_NUMA_AWARE=no-binding TCM_MAX_PER_CPU_CACHE_SIZE=67108864 TCM_PROFILE_SAMPLING_INTERVAL=0` |
| `musl_rseq_shared_abi.py` | `contrib/musl` | required for the per-CPU mode of tcmalloc; the patch is applied by hand, and `contrib/musl-cmake` passes the definition that enables it when `ALT_ALLOCATOR=tcmalloc` |
| `snmalloc_clickhouse.py` | snmalloc checkout | `-DALT_ALLOCATOR_DEFINES="SNMALLOC_CH_NUMA=1;SNMALLOC_CH_SHARD_CPUS=8;SNMALLOC_CH_DECOMMIT_MIN_BITS=26;SNMALLOC_CH_LOCAL_CACHE_BITS=16"` |
| `rpmalloc_clickhouse.py` | rpmalloc checkout | `-DALT_ALLOCATOR_DEFINES="RPMALLOC_CH_NUMA=1;RPMALLOC_CH_PAGE_POOL=8192;RPMALLOC_CH_PAGE_FREE_SHIFT=4;RPMALLOC_CH_COLLECT=1;HUGE_CACHE_SLOT_COUNT=128;HUGE_CACHE_COMMITTED_LIMIT=4294967296ULL;HUGE_CACHE_ENTRY_LIMIT=1073741824ULL;HUGE_CACHE_EPOCH_MS=5000"` |
| `jemalloc_last_thd_option.py` | `contrib/jemalloc` | not a tuning: adds the run-time option `percpu_arena_last_thd:true`, which restores the "last thread" shortcut of the per-CPU arena selection that upstream jemalloc removed, so that one binary can be measured both ways (see "The C++ port and the C fork") |

## Results

ClickBench, 2026-12-14, all builds from the same commit without PGO. Ratios to jemalloc (the C fork with ClickHouse's
configuration).
Hot: the best of tries 2 to 5 of every query on one server, geometric mean of the ratios (lower is better).
QPS: 10 connections with a new connection per query, and 32 persistent HTTP connections (higher is better).
RSS: average under the load of 10 connections.

`c8g.metal-48xl` (192 cores, two NUMA nodes):

| Allocator | Hot, stock | Hot, patched | QPS 10, stock | QPS 10, patched | QPS 32 HTTP, patched | RSS, patched |
|---|---|---|---|---|---|---|
| jemalloc (the C fork) | 1.000 | | 1.000 (48.0) | | 1.000 (69.1) | 28.3 GiB |
| jemalloc, `thp:always,dirty_decay_ms:1000` | | 0.996 | | 1.056 | 0.998 | 20.8 GiB |
| mimalloc | 1.211 | 0.959 | 0.449 | 0.973 | 1.030 | 23.9 GiB |
| tcmalloc | 1.284 | 1.015 | 0.437 | 0.869 | 0.976 | 25.5 GiB |
| snmalloc | 1.137 | 0.965 | 0.517 | 0.868 | 1.017 | 25.7 GiB |
| rpmalloc | 1.091 | 0.992 | 0.546 | 0.965 | 0.954 | 74.8 GiB |

With persistent connections the patched allocators are within 3% of jemalloc, except rpmalloc, which also takes 2.6 times
the memory with 10 connections and 1.5 times with 32. What remains with a new connection per query is in the creation
and the exit of threads, not in the execution of queries.

`c6a.metal` (96 cores, 192 threads, four NUMA nodes); mimalloc without `MI_CH_LIFO_FREE`, snmalloc and rpmalloc were
not measured stock:

| Allocator | Hot, stock | Hot, patched | QPS 10, stock | QPS 10, patched | RSS, patched |
|---|---|---|---|---|---|
| jemalloc (the C fork) | 1.000 | | 1.000 (31.7) | | 22.3 GiB |
| jemalloc, `thp:always,dirty_decay_ms:1000` | | 0.992 | | 1.015 | 15.7 GiB |
| mimalloc | 1.173 | 1.002 | 0.707 | 0.975 | 21.7 GiB |
| tcmalloc | 1.450 | 1.298 | 0.351 | 0.461 | 23.0 GiB |
| snmalloc | | 0.971 | | 0.879 | 25.2 GiB |
| rpmalloc | | 1.022 | | 1.061 | 81.6 GiB |

tcmalloc is far behind on this machine because its NUMA-aware mode has two partitions (`kNumaPartitions`), and a node
belongs to the partition `node % 2`: of the four nodes, 0 and 2 share their memory, and so do 1 and 3. With the server
confined to two nodes by `numactl`, the patched tcmalloc has 0.85 of the QPS of jemalloc on the nodes 0 and 1 (as on
the machine with two nodes), and 0.54 on the nodes 0 and 2; the sums of its hot runs are 1.14 and 1.94 times those
of jemalloc. jemalloc is the same on both pairs.

How far the numbers can be trusted: two byte-identical binaries differ by up to 0.7% in QPS (means of 3 to 5 rounds of 60 s)
and by 1.2% in the sum of the hot runs (4 rounds). The first QPS test of a run is 3 to 4% faster than the same binary
later in the run (25 runs on three machines, and also with persistent connections; the cause is not known: the CPU time
per query is the same, and a pause of
150 s brings the bonus back). The baseline was the first in every run, so that test is left out of the numbers above.

## Harness

`bench/` is what produced the numbers. It expects the layout `/work/bench` (a copy of `bench/`), `/work/bin/clickhouse-<name>`
(the binaries), `/work/data` (the ClickBench `hits` table loaded once, and the Parquet files for the load test), and
writes `/work/results/<run>.jsonl`.

| Script | Purpose |
|---|---|
| `setup.sh <builder image tag>`, `checkout.sh <ref> <sha>`, `data.sh` | one-time setup of a machine: packages and the builder image, a shallow checkout with submodules into `/work/ch`, the ClickBench Parquet files into `/work/data` |
| `build.sh <name> [cmake arguments]` | configure and build a variant inside the `clickhouse/binary-builder` image |
| `bench.py --run <run> --variants a,b --tests seq,hot,qps,qpsh,load` | the tests; variants (a binary, an environment, a command to start the server with, such as `numactl`) are in `variants.json` and `variants.d/*.json`; the order of the variants is rotated between the rounds; `--clean-logs` drops the system log tables before every test, otherwise the startup time grows with every restart and the cold runs of later variants are slower; a discarded QPS test is run before the first one |
| `report.py --run <run>` | sums, geometric means of ratios, QPS, CPU time, page faults, RSS; leaves out the first QPS test of a run recorded without the discarded test |
| `idle.py <variant> <label>` | memory of an idle server after a load; `KHUGE_FAST=1` makes khugepaged scan the process continuously, `KHUGE_MAX_PTES_NONE=0` sets its threshold for the time of the test |
| `profq.py`, `aview.py`, `acmp.py` | a system-wide profile of the QPS test with hardware counters, and a comparison of two profiles by symbol |
| `prof.sh <variant> <label> <loops> <query>...`, `hotq.py <run>...` | a system-wide profile of hot runs of the given queries with hardware counters (cycles, instructions, cache misses, TLB walks) and the counts of the memory system calls; `PROF_EVENT=dtlb_walk` samples on a hardware event instead of the time (compare with `ACMP_FREQ=100 acmp.py`); `hotq.py` lists the hot time of every query by variant, to choose the queries |
| `qoffcpu.sh <variant> <label>`, `offcpu.py` | where the threads of the server are blocked under the QPS load (`sched:sched_switch` with call chains): the blocked time by reason, such as a futex of ClickHouse, the address space lock of the kernel in a mapping call or in a page fault, preemption |
| `qsys.sh <variant> <label>`, `sysdur.py` | how long `mmap`, `munmap`, `mprotect`, `madvise` and `mremap` take under the QPS load: calls per second, time inside the calls per second of wall time, the longest calls with their sizes |
| `sysusers.py <kernel frame regex>` | which user code is behind the samples of a profile that are inside the kernel functions matching the pattern |
| `fibstat.sh`, `fibstats.py` | the counters of a fibmalloc built with `FIB_CH_STATS` (large allocations by size: from a cache, mapped, freed by the owner or by another thread, unmapped; `realloc` kept or moved); the server also prints them when it exits |
| `memq.py --run <run> --variants a,b`, `memq_report.py <run>` | the peak RSS and the page faults of every query separately on a long-lived server: the peak is reset before every try (`/proc/<pid>/clear_refs`); `--extra=--max_threads=N` passes a setting to the client |
| `memts.py --run <run> --variant a --mode hot\|load\|qps:<s>\|q:<n>`, `memts_report.py <run> [--summary]` | time series over one test: the RSS, the allocator statistics (`system.jemalloc_stats`, parsed by `jstats.py`: allocated, active, dirty, metadata, thread caches, and how the memory is spread over the arenas), the server metrics; what the peak consists of |
| `migr.sh <variant>` | how often the scheduler moves threads between CPUs during the hot queries (`MIGR_EXTRA=--max_threads=N` for another number of query threads) |
| `vmq.py <run> <variant> <round> <seconds>` | the concurrent QPS test with the counters of the automatic NUMA balancing of the kernel (`/proc/vmstat`: hinting faults, migrated pages) |

## What makes the difference

The code of an allocator takes about 2% of the CPU time of ClickBench under concurrent load. The differences between the
allocators come from where the memory they return is located and from how they give memory back to the OS:

- **NUMA locality.** jemalloc with `percpu_arena:percpu` returns memory that was last used on the same CPU, so on the
  same NUMA node. An allocator with caches per thread or one global pool returns memory of another node after a thread
  migrates or after another thread frees the block: the same instructions take 1.5 times more cycles. jemalloc with
  `percpu_arena:disabled` loses in the same way. Every patch script has a gate for this, and it is the largest factor
  for all four allocators. The NUMA-aware mode of tcmalloc tells two groups of nodes apart, not more, so it is enough
  on a machine with two nodes only.
- **Eager release of memory** on the path of the query: `madvise` for the tail of a block shrunk by `realloc`
  (mimalloc; ClickHouse shrinks every filtered column), for every large block returned to the global pool (snmalloc),
  for free pages above a small threshold per thread (rpmalloc). jemalloc purges in background threads after a delay.
- **A global lock for large allocations**: the page heap of tcmalloc serves everything above 256 KiB under one lock;
  ClickHouse allocates blocks of 256 KiB to 4 MiB all the time.
- **The rseq area**: musl registers its own rseq area for every thread, so the registration of tcmalloc fails and it
  silently falls back to caches per thread.
- **Transparent huge pages**: mimalloc and snmalloc ask for them, the default configuration of jemalloc does not.
  `thp:always` with a shorter decay gives jemalloc 2 to 7% of QPS and 15 to 30% less memory under the load, but
  khugepaged then makes the purged pages resident again in an idle server, unless
  `/sys/kernel/mm/transparent_hugepage/khugepaged/max_ptes_none` is 0: see `thp:auto` in `base/allocator/README.md`.
- **Reuse order** (mimalloc): a freed block goes to a separate list and is reused only after the free list of the
  page is exhausted, so the next allocation touches a block that left the CPU cache long ago. `MI_CH_LIFO_FREE` reuses
  the last freed block first.

## The C++ port and the C fork

With the same options, the allocator of `base/allocator` (the C++ port of the fork in `contrib/jemalloc`) is at parity
with the fork on the hot runs, 1 to 3% behind in QPS, and uses less memory: the peak RSS of the hot runs on
`c6a.metal` is 17 to 21% lower, and the average RSS under the concurrent load is 4 to 8% lower on both machines. None
of it comes from the port as such. `contrib/jemalloc` was synced with upstream jemalloc on 2026-11-17 (283 upstream
commits), the port mirrors the fork before the sync, and the fork before the sync differs from the fork after it the
way the port differs from the fork. On `c6a.metal` (the first pair is the tree of 2026-11-17 built right before and
right after the sync, without Rust, ISA-L and HDFS; the second pair is the current tree; compare inside a pair):

| | fork before the sync | fork after the sync | port | fork |
|---|---|---|---|---|
| Hot runs: peak RSS | 9.4 GiB | 11.3 GiB | 8.6 GiB | 10.6 GiB |
| Hot runs: page faults | 8.9 M | 10.7 M | 7.7 M | 9.3 M |
| Hot runs: sum of the times | 2.475 s | 2.490 s | 2.097 s | 2.054 s |
| QPS, 10 connections | 29.6 | 30.4 | 31.2 | 32.2 |
| Average RSS under the load | 23.6 GiB | 24.9 GiB | 21.2 to 21.4 GiB | 22.6 GiB |
| Thread caches under the load | 0.19 GiB | 0.31 GiB | 0.18 to 0.20 GiB | 0.23 to 0.25 GiB |
| Load test: peak RSS | 64.6, 64.7 GiB | 63.0, 59.6 GiB | 60.3 to 65.8 GiB | 60.1 to 65.8 GiB |

Two changes of upstream account for it, and each was switched alone: the port has the option
`percpu_arena_follow_cpu`, `patches/jemalloc_last_thd_option.py` adds the opposite option to the fork
(`bench/variants.d/arena.json`), and the second change was reverted in the fork.

**The "last thread" shortcut of the per-CPU arena selection.** With per-CPU arenas, jemalloc used to read the current
CPU only if another thread had used the arena of the thread since, so a thread that the scheduler moved to another CPU
kept its arena while no other thread used it. Upstream removed the shortcut ("Remove last-thread shortcut from per-CPU
arena selection"): a thread now moves to the arena of its CPU at once. The port still has the shortcut.

| | `c6a.metal`: peak RSS, hot | page faults, hot | QPS | `c8g.metal-48xl`: peak RSS, hot | QPS |
|---|---|---|---|---|---|
| fork (follows the CPU) | 10.6 GiB | 9.25 M | 32.2 | 13.6 GiB | 47.9 |
| fork with the shortcut | 9.0 GiB | 8.12 M | 31.2 | 13.7 GiB | 46.1 |
| port (has the shortcut) | 8.6 GiB | 7.66 M | 31.2 | 13.4 GiB | 46.4 |
| port that follows the CPU | 10.5 GiB | 9.20 M | 32.0 | 13.3 GiB | 47.6 |

Hot: 3 rounds of 43 queries, 5 tries each, on one server. The times do not depend on the policy: the sums differ by
0.0 to 1.3%, in both directions (two identical binaries differ by 1.2%). QPS: 7 rounds of 60 s with 10 connections, in
two runs. On `c8g` every round of a variant that follows the CPU is above every round of the same implementation with
the shortcut; on `c6a.metal` the ranges overlap slightly.

So the shortcut is a trade. In sequential runs on `c6a.metal` it gives 15 to 18% less peak memory and 12 to 17% fewer
page faults, and nothing on `c8g`; under the concurrent load it costs about 3% of QPS on both machines (1 to 5% in
single runs), and the average RSS is 1 to 5% lower.

The QPS cost depends on the automatic NUMA balancing of the kernel (`kernel.numa_balancing`, which is 1 on both
machines). QPS of the fork / of the port, the setting switched between the runs:

| `kernel.numa_balancing` | `c6a.metal` | `c8g.metal-48xl` |
|---|---|---|
| 1 | 32.30 / 31.65 | 49.28 / 47.03 |
| 0 | 32.90 / 32.62 | 50.35 / 50.43 |
| 1 | 32.32 / 31.48 | 48.77 / 46.53 |
| 0 | 32.40 / 32.30 | 50.48 / 50.70 |

The four variants of the table above with the balancing off (3 rounds): 33.04, 32.51, 32.58, 32.97 on `c6a.metal`;
50.23, 49.95, 50.17, 50.58 on `c8g`. Without the balancing the cost of the shortcut is within 1% on `c8g` and is 0.3
to 1.6% on `c6a.metal`, and every variant is faster: on `c6a.metal` by 0.2 to 3.0% if its threads follow the CPU and
by 2.6 to 4.6% with the shortcut, on `c8g` by 2 to 6% and by 7 to 9%. What the shortcut saves in the hot runs stays
(the peak RSS on `c6a.metal`: 10.2, 9.0, 8.7, 9.8 GiB). On `c6a.metal` the balancing migrates more pages between the
nodes with the shortcut: 2.1 to 2.4 M per test of 60 s against 1.6 to 1.7 M (`vmq.py`, 3 rounds; the number of
hinting faults is the same). On `c8g` the numbers are within the noise (0.77 to 0.84 M against 0.70 M), so the
migration of pages is not all of it. The cost is also not visible with a system-wide `perf record` attached (2 runs
of every variant; not explained).

Where the memory goes: between the queries nearly all of the RSS is freed memory that waits for the decay (dirty
pages). When the threads follow the CPU it is spread over more arenas: on `c6a.metal` 136 to 139 arenas hold at least
1 MiB of it (the median over a pass of the hot queries), against 113 to 118 with the shortcut; on `c8g` it is 192 to
193 either way. Less of it is reused by the next query, which takes fresh pages instead. Two things are needed for
this: the scheduler moves threads often, and some CPUs have no query thread, so a thread that was moved gets an arena
that no thread of the query is using. The largest peak RSS of a query (`memq.py`: the peak is reset before every
query), following the CPU / with the shortcut, and how many times threads were moved to another CPU during two passes
of the 43 queries (`migr.sh`):

| Query threads | `c6a.metal`, GiB | moves | `c8g.metal-48xl`, GiB | moves |
|---|---|---|---|---|
| 48 | 9.02 / 8.57 | 11.2 k | 10.50 / 10.52 | 1.1 k |
| 96 (the default of `c6a.metal`: its physical cores) | 8.83 / 8.18 | 12.0 to 12.7 k | 11.22 / 11.28 | 2.8 k |
| 192 (the default of `c8g`) | 9.19 / 9.15 | 17.7 k | 12.15 / 12.32 | 9.6 to 10.0 k |
| 96, the server on one logical CPU of every core | 8.00 / 8.01 | 13.8 k | | |
| 48, the server on one logical CPU of every core | 8.78 / 8.52 | 11.2 k | | |

`c8g` moves threads rarely unless all of its cores are busy, and then no arena is spare. SMT is not what matters: with
the server confined to one logical CPU of every core the picture is the same. The machines differ in the size of the
cache domain inside which the scheduler places a thread that wakes up (the L3 cache is shared by 8 cores on
`c6a.metal` and by the 96 cores of a socket on `c8g`); whether this is why `c6a.metal` moves threads more often was
not tested.

**The thread caches.** Upstream replaced their garbage collection ("Adapt tcache fill and retention": fill and
retention targets per size class, instead of flushing 3/4 of the items that were not used since the previous
collection). The port has the previous one, and its thread caches hold a fifth to a third less memory, with either
arena policy. The last column is the fork with that commit reverted (the conflicts of the revert are in the lists of
options only):

| Thread caches | fork | port | fork, reverted |
|---|---|---|---|
| `c6a.metal`, after a pass of the hot queries | 0.24 to 0.25 GiB | 0.18 to 0.20 | 0.19 |
| `c6a.metal`, average under the load of 10 connections | 0.23 to 0.25 GiB | 0.18 to 0.20 | 0.16 |
| `c8g`, after a pass of the hot queries | 0.87 to 0.91 GiB | 0.60 to 0.63 | 0.61 |
| `c8g`, average under the load of 10 connections | 1.33 to 1.55 GiB | 0.88 to 0.96 | 0.93 |

The RSS of the server after the hot queries differs by the same amount (`c8g`: 2.1 to 2.2 GiB for the port and for
the fork with the revert, 2.4 to 2.6 GiB for the fork).

The smaller caches cost nothing measurable. With the same arena policy the QPS of the port is within 0.7% of the fork
(the table of the shortcut), which is the difference between two identical binaries. The fork with the revert has the
QPS of the fork (4 rounds: 32.00 against 32.26 on `c6a.metal`, 47.41 against 47.69 on `c8g`, the ranges overlap) with
a lower average RSS in every round (21.3 against 21.8 GiB, 26.2 against 27.8 GiB); on `c8g` this is nearly all of the
difference in RSS between the port and the fork under the load.

**The page size on AArch64.** The commit that synced the fork also made the page size of jemalloc on AArch64 dynamic:
taken from the kernel at startup, which is 4 KiB on these machines, instead of the 64 KiB that are compiled in. Two
weeks later it was fixed at compile time again (64 KiB by default, `JEMALLOC_AARCH64_PAGE_SIZE_KIB`), because a page
size that is not a constant costs about 4 ns per `realloc` and `free`. So on `c8g` the two builds around the sync
differ in the page size as well, and that is the larger effect by far:

| `c8g.metal-48xl`, the tree of 2026-11-17 | Hot: sum | peak RSS | QPS | average RSS | Thread caches after the hot queries |
|---|---|---|---|---|---|
| fork before the sync, 64 KiB pages | 1.683 s | 15.5 GiB | 45.65 | 28.9 GiB | 0.57 GiB |
| fork after the sync, 4 KiB pages (as committed) | 1.688 s | 11.7 GiB | 45.59 | 21.0 GiB | 0.35 GiB |
| another run: fork before the sync, 64 KiB pages | 1.710 s | 15.6 GiB | 45.06 | 29.5 GiB | 0.57 GiB |
| fork after the sync, 64 KiB pages compiled in | 1.693 s | 15.9 GiB | 45.33 | 30.2 GiB | 0.88 GiB |
| fork after the sync, 64 KiB pages chosen at startup (`lg_page:16`) | 1.693 s | 16.1 GiB | 45.91 | 30.8 GiB | 0.89 GiB |

With 64 KiB pages on both sides the sync changes on `c8g` what the port and the fork differ in there: the thread
caches (and the RSS under the load with them), and little in the peaks of the queries (the largest per-query peak:
13.2 and 13.8 GiB).

**The load test** does not separate the port from the fork (the first table), and the allocators in general only
with care: the first load test of a run had a peak RSS that was 15 to 35 GiB higher, with 4 to 7 M more page faults,
in four runs of nine (78.9, 88.5 and 89.6 GiB on `c8g`, 79.4 on `c6a.metal`, against 53 to 56 and 60 to 66 GiB in the
other positions). The fork was the first variant in all four, and it is not there in the other five (four with a
fork first, one with the port first), nor after a new `prepare`. The cause is not found. At the peak of a normal load
the live allocations are 46 GiB; the rest is freed memory that waits for the decay.
