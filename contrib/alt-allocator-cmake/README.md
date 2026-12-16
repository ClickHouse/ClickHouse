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

Out of the box mimalloc, tcmalloc, snmalloc and rpmalloc are 1.1 to 1.3 times slower than jemalloc on the hot runs of
ClickBench (geometric mean over the queries) and give 0.44 to 0.55 of its QPS under concurrent load on a machine with
two NUMA nodes; fibmalloc is 2.6 times slower and gives 0.07 of the QPS. The scripts in `patches/` remove the causes.
Every change is behind a compile definition, so the same patched sources also build the stock allocator; every script
is idempotent and documents its gates in its header.

| Script | Apply to | Best configuration found |
|---|---|---|
| `mimalloc_clickhouse.py` | mimalloc checkout | `-DALT_ALLOCATOR_DEFINES="MI_CH_NO_REALLOC_TAIL_RESET=1;MI_CH_NUMA_STRICT=1;MI_CH_LIFO_FREE=1" -DALT_MIMALLOC_STATS=0` |
| `tcmalloc_clickhouse.py` | tcmalloc checkout | `-DALT_ALLOCATOR_DEFINES="TCMALLOC_INTERNAL_NUMA_AWARE=1;TCMALLOC_INTERNAL_CH_LARGE_CLASSES=1;TCMALLOC_INTERNAL_CH_TRANSFER_BYTES=34359738368;TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES=131072"`, environment `TCMALLOC_NUMA_AWARE=no-binding TCM_MAX_PER_CPU_CACHE_SIZE=67108864 TCM_PROFILE_SAMPLING_INTERVAL=0` |
| `musl_rseq_shared_abi.py` | `contrib/musl` | required for the per-CPU mode of tcmalloc; the patch is applied by hand, and `contrib/musl-cmake` passes the definition that enables it when `ALT_ALLOCATOR=tcmalloc` |
| `snmalloc_clickhouse.py` | snmalloc checkout | `-DALT_ALLOCATOR_DEFINES="SNMALLOC_CH_NUMA=1;SNMALLOC_CH_SHARD_CPUS=8;SNMALLOC_CH_DECOMMIT_MIN_BITS=26;SNMALLOC_CH_LOCAL_CACHE_BITS=16"` |
| `rpmalloc_clickhouse.py` | rpmalloc checkout | `-DALT_ALLOCATOR_DEFINES="RPMALLOC_CH_NUMA=1;RPMALLOC_CH_PAGE_POOL=8192;RPMALLOC_CH_PAGE_FREE_SHIFT=4;RPMALLOC_CH_COLLECT=1;HUGE_CACHE_SLOT_COUNT=128;HUGE_CACHE_COMMITTED_LIMIT=4294967296ULL;HUGE_CACHE_ENTRY_LIMIT=1073741824ULL;HUGE_CACHE_EPOCH_MS=5000"` |
| `fibmalloc_clickhouse.py <checkout> <output directory>` | fibmalloc checkout; writes the include tree | `-DALT_ALLOCATOR_DEFINES="FIB_CH_DIRECT_CACHE_SLOTS=8;FIB_CH_DIRECT_SHARED=1;FIB_CH_DIRECT_SHARED_BYTES=34359738368;FIB_CH_NUMA=1;FIB_CH_NUMA_ARENAS=1;FIB_CH_MADVISE_RELEASE=1;FIB_CH_NO_EXTERNAL=1;FIB_CH_INBOX_SLOTS=1024;FIB_CH_REALLOC_IN_PLACE=1;MICRON_ABC_VA_RESERVE_SIZE=17592186044416;FIBMALLOC_RETAIN_BYTES_PER_WORKER=25165824"` (see "fibmalloc") |
| `jemalloc_last_thd_option.py` | `contrib/jemalloc` | not a tuning: adds the run-time option `percpu_arena_last_thd:true`, which restores the "last thread" shortcut of the per-CPU arena selection that upstream jemalloc removed, so that one binary can be measured both ways (see "The C++ port and the C fork") |

## Results

ClickBench, all builds from the same commit without PGO. Ratios to jemalloc (the C fork with ClickHouse's
configuration) in the same run.
Hot: the best of tries 2 to 5 of every query on one server, geometric mean of the ratios (lower is better);
2026-12-14, fibmalloc 2026-12-16 (3 rounds).
QPS: 10 connections with a new connection per query, and 32 persistent HTTP connections (higher is better);
2026-12-16, 2 rounds of 60 s, on other machines of the same two types than the hot runs of 2026-12-14. All the
patched allocators and two copies of jemalloc were in one run, and the ratios are to the mean of the two copies; the
stock allocators were in another run.
RSS: average under the load of 10 connections.

`c8g.metal-48xl` (192 cores, two NUMA nodes):

| Allocator | Hot, stock | Hot, patched | QPS 10, stock | QPS 10, patched | QPS 32 HTTP, patched | RSS, patched |
|---|---|---|---|---|---|---|
| jemalloc (the C fork) | 1.000 | | 1.000 (49.2) | 1.000 (50.5) | 1.000 (70.7) | 29.4 GiB |
| jemalloc, `thp:always,dirty_decay_ms:1000` | | 0.996 | | 1.007 | 0.980 | 20.8 GiB |
| mimalloc | 1.211 | 0.959 | 0.488 | 0.957 | 1.015 | 24.9 GiB |
| tcmalloc | 1.284 | 1.015 | 0.441 | 1.013 | 0.990 | 27.4 GiB |
| snmalloc | 1.137 | 0.965 | 0.536 | 1.022 | 1.036 | 26.8 GiB |
| rpmalloc | 1.091 | 0.992 | 0.549 | 0.956 | 0.978 | 89.4 GiB |
| fibmalloc | 2.627 | 1.044 | 0.071 | 0.983 | 0.936 | 49.4 GiB |

`c6a.metal` (96 cores, 192 threads, four NUMA nodes); the hot runs of mimalloc are without `MI_CH_LIFO_FREE`, and
those of the stock snmalloc and rpmalloc were not measured:

| Allocator | Hot, stock | Hot, patched | QPS 10, stock | QPS 10, patched | QPS 32 HTTP, patched | RSS, patched |
|---|---|---|---|---|---|---|
| jemalloc (the C fork) | 1.000 | | 1.000 (32.6) | 1.000 (33.1) | 1.000 (35.2) | 23.6 GiB |
| jemalloc, `thp:always,dirty_decay_ms:1000` | | 0.992 | | 0.990 | 0.984 | 16.0 GiB |
| mimalloc | 1.173 | 1.002 | 0.756 | 0.978 | 0.953 | 22.8 GiB |
| tcmalloc | 1.450 | 1.298 | 0.353 | 0.490 | 0.445 | 25.6 GiB |
| snmalloc | | 0.971 | 0.840 | 1.064 | 1.094 | 27.0 GiB |
| rpmalloc | | 1.022 | 0.765 | 1.004 | 0.992 | 100.4 GiB |
| fibmalloc | 1.931 | 1.035 | 0.118 | 0.998 | 1.002 | 37.5 GiB |

With the patches and without the memory sampler (below), mimalloc, tcmalloc, snmalloc, rpmalloc and fibmalloc have
0.96 to 1.02 of the QPS of jemalloc with 10 connections on `c8g`, and 0.98 to 1.06 on `c6a.metal`, where tcmalloc
stays at a half. snmalloc is the only one ahead of jemalloc in every QPS test: by 2 and 4% on `c8g`, by 6 and 9% on
`c6a.metal`. rpmalloc needs 3 to 4 times the memory of jemalloc for its QPS, fibmalloc 1.6 to 1.7 times, and
fibmalloc is 6% behind with 32 connections on `c8g`. On the hot runs mimalloc and snmalloc are 3 to 4% faster than
jemalloc on `c8g`, and fibmalloc is 4% slower on both machines. `thp:always` with a decay of 1 s takes 30% from the
memory of jemalloc and does not change its QPS (0.98 to 1.01). The 2 to 7% of QPS that it had in the tables of
2026-12-14 came with the sampler, which costs the default configuration 5% on `c8g` and this one 2%.

tcmalloc is far behind on `c6a.metal` because its NUMA-aware mode has two partitions (`kNumaPartitions`), and a node
belongs to the partition `node % 2`: of the four nodes, 0 and 2 share their memory, and so do 1 and 3. With the server
confined to two nodes by `numactl`, the sums of the hot runs of the patched tcmalloc are 1.14 times those of jemalloc
on the nodes 0 and 1 (as on the machine with two nodes) and 1.94 times on the nodes 0 and 2. jemalloc is the same on
both pairs.

How far the numbers can be trusted: two byte-identical binaries differ by up to 0.7% in QPS (means of 3 to 5 rounds of 60 s)
and by 1.2% in the sum of the hot runs (4 rounds); the two copies of jemalloc in the runs of the QPS columns differ by
0.8 and 0.9% with 10 connections and by 0.5 and 1.2% with 32 (2 rounds). The first QPS test of a run is 3 to 4% faster
than the same binary later in the run (25 runs on three machines, and also with persistent connections; the cause is
not known: the CPU time per query is the same, and a pause of 150 s brings the bonus back; every test of those runs
was sampled, see below). `bench.py` runs a discarded test first.

### The memory sampler

During a QPS test `bench.py` takes a sample of the memory of the server once per second, and until 2026-12-16 a
sample included a read of `/proc/<pid>/smaps_rollup` (for `AnonHugePages`). The kernel answers it by walking all the
mappings of the process with the lock of its address space held for reading. ClickHouse does not read this file. The
hot runs, the load and the sequential runs were never sampled. Now the sampler leaves the read out, unless a variant
has `"sample_rollup": true` or `BENCH_SAMPLE_ROLLUP=1` is set, to measure what such a reader costs. The QPS columns
above are of tests without it (`"no_rollup": true`, `BENCH_NO_ROLLUP=1`: no read at all, also not before and after a
test): the run of the patched allocators had no sampled test, the run of the stock allocators had every second test
sampled.

The same binary with and without the read in one run, the order rotated between the rounds (QPS; 3 rounds of 60 s
for the patched allocators with 10 connections, 2 rounds otherwise; fibmalloc without its last two gates; the tuned
jemalloc is from another run, in which jemalloc had 48.02 and 48.14, 69.38 and 65.43 on `c8g`, 31.84 and 32.48, 36.23
and 34.08 on `c6a.metal`):

| | `c8g`, 10 connections: with | without | 32 HTTP: with | without | `c6a`, 10 connections: with | without | 32 HTTP: with | without |
|---|---|---|---|---|---|---|---|---|
| jemalloc | 48.06 | 48.86 | 69.17 | 66.33 | 32.19 | 32.76 | 36.63 | 34.16 |
| jemalloc, `thp:always,dirty_decay_ms:1000` | 49.73 | 50.17 | 66.46 | 67.28 | 32.22 | 32.47 | 34.86 | 34.34 |
| mimalloc, patched | 46.66 | 48.88 | 69.83 | 69.90 | 31.55 | 32.49 | 33.56 | 33.44 |
| tcmalloc, patched | 41.65 | 49.54 | 61.17 | 66.73 | 14.08 | 15.92 | | |
| snmalloc, patched | 40.32 | 50.08 | 65.28 | 68.71 | 27.15 | 34.71 | 35.87 | 38.00 |
| rpmalloc, patched | 46.23 | 44.69 | 52.34 | 60.10 | 33.03 | 32.73 | 35.11 | 34.67 |
| fibmalloc, patched | 48.50 | 48.64 | 63.54 | 65.30 | 32.41 | 32.46 | 34.80 | 34.58 |
| mimalloc, stock | 21.11 | 23.98 | | | 22.02 | 24.68 | | |
| tcmalloc, stock | 20.48 | 21.70 | | | 10.78 | 11.51 | | |
| snmalloc, stock | 24.23 | 26.33 | | | 22.10 | 27.42 | | |
| rpmalloc, stock | 26.05 | 27.02 | | | 24.71 | 24.95 | | |
| fibmalloc, stock | 3.56 | 3.47 | | | 3.92 | 3.85 | | |

With 10 connections the read takes 20% of the QPS of the patched snmalloc (22% on `c6a.metal`), 16% of the patched
tcmalloc, 3 to 5% of the patched mimalloc, and 1 to 19% of the stock allocators. The tables of 2026-12-14 in this file
were measured with it. There the patched snmalloc and tcmalloc had 0.87 of the QPS of jemalloc with 10 connections on
`c8g`, and the difference to the test with persistent connections was put down to the creation and the exit of
threads: it was the sampler.

How long one read takes under the load of 10 connections does not tell which allocator loses. On `c8g`: 0.26 s with
mimalloc, 0.39 s with snmalloc, 0.58 s with tcmalloc, 0.91 s with jemalloc, 1.8 s with fibmalloc (160 thousand
mappings) and 3.3 s with rpmalloc; on `c6a.metal` 0.43, 0.80, 1.6, 1.3 and 3.4 s for the first five. What the read
does was looked at for the patched snmalloc on `c6a.metal` (`qoffcpu.sh`, `qsys.sh`): with it the threads of the
server wait 2.0 s per second of wall time for the lock of the address space inside mapping calls and 0.3 s in page
faults (0.01 and 0.00 s without it), and 29 s per second more in the futexes of ClickHouse. The calls that wait are
the `mmap` and the `munmap` of thread stacks (180 and 130 per second, up to 375 ms each): they come from the creation
and the exit of threads, not from the allocator.

jemalloc is not spared, and in a run of `bench.py` that has sampled tests the tests without the read are slower too.
All the QPS tests of jemalloc in the runs of `bench.py` of 2026-12-15 and 2026-12-16, by the kind of the run (the
range, and the number of tests):

| jemalloc | `c8g`, 10 connections | 32 HTTP | `c6a`, 10 connections | 32 HTTP |
|---|---|---|---|---|
| no test of the run is sampled | 50.2 to 51.1 (8) | 69.7 to 71.4 (9) | 32.8 to 33.7 (8) | 34.9 to 35.7 (9) |
| not sampled, in a run with sampled tests | 48.1 to 49.3 (7) | 64.9 to 66.4 (4) | 32.1 to 32.9 (7) | 33.9 to 34.3 (4) |
| sampled | 46.4 to 49.8 (30) | 65.9 to 72.0 (9) | 30.9 to 33.0 (26) | 34.8 to 37.2 (11) |

So with 10 connections the sampler costs jemalloc 5% on `c8g` and 3% on `c6a.metal` (means), which a comparison inside
one run does not show, because there the test without the read is slower as well. Why it is slower is not known. The
order unsampled, unsampled, sampled, unsampled, unsampled with 32 connections on `c8g` gave 70.4, 70.8, 69.4, 70.0
and 69.4 QPS with a process of the harness per test (`vmq.py`), and 70.9, 70.3, 70.7, 69.5 and 64.6 inside one
process (`seqp.py`), the last test with 20% more system time: one observation. The difference has the size of the
bonus of the first QPS test of a run (above), which was found when every test was sampled.

With 32 persistent connections, where nearly all of the 192 CPUs are busy, the sampled jemalloc is faster than the one
without the read next to it: by 5.5% on `c6a.metal` in the order sampled, not, not, sampled (36.93, 35.03, 34.70,
36.62), with 8% less user CPU time. One part of it is the automatic NUMA balancing of the kernel, which the read
keeps from scanning: 6.1 and 6.3 million hinting faults and 1.3 and 1.5 million migrated pages in the sampled tests,
13.0 and 11.3 million and 3.3 and 3.2 million in the others. With `kernel.numa_balancing=0` the difference is 3.8%
(37.08, 35.65, 35.68, 36.95); that rest is not explained.

With the stock fibmalloc a read takes longer than the test: the sampler got one sample per test, and the average RSS
came out as 5.9 GiB on `c8g` and 3.9 GiB on `c6a.metal`; it is 27.9 and 25.3 GiB.

The QPS numbers of "The C++ port and the C fork" below were measured with the read. They compare jemalloc with
jemalloc in the same run.

## Harness

`bench/` is what produced the numbers. It expects the layout `/work/bench` (a copy of `bench/`), `/work/bin/clickhouse-<name>`
(the binaries), `/work/data` (the ClickBench `hits` table loaded once, and the Parquet files for the load test), and
writes `/work/results/<run>.jsonl`.

| Script | Purpose |
|---|---|
| `setup.sh <builder image tag>`, `checkout.sh <ref> <sha>`, `data.sh` | one-time setup of a machine: packages and the builder image, a shallow checkout with submodules into `/work/ch`, the ClickBench Parquet files into `/work/data` |
| `build.sh <name> [cmake arguments]` | configure and build a variant inside the `clickhouse/binary-builder` image |
| `bench.py --run <run> --variants a,b --tests seq,hot,qps,qpsh,load` | the tests; variants (a binary, an environment, a command to start the server with, such as `numactl`) are in `variants.json` and `variants.d/*.json`; the order of the variants is rotated between the rounds; `--clean-logs` drops the system log tables before every test, otherwise the startup time grows with every restart and the cold runs of later variants are slower; a discarded QPS test is run before the first one; the once-per-second memory sampler of a QPS test reads `/proc/<pid>/smaps_rollup` only with `"sample_rollup": true` in a variant or `BENCH_SAMPLE_ROLLUP=1` (see "The memory sampler"); `"no_rollup": true` or `BENCH_NO_ROLLUP=1` also leaves out the reads before and after a test |
| `report.py --run <run>` | sums, geometric means of ratios, QPS, CPU time, page faults, RSS; leaves out the first QPS test of a run recorded without the discarded test |
| `idle.py <variant> <label>` | memory of an idle server after a load; `KHUGE_FAST=1` makes khugepaged scan the process continuously, `KHUGE_MAX_PTES_NONE=0` sets its threshold for the time of the test |
| `profq.py`, `aview.py`, `acmp.py` | a system-wide profile of the QPS test with hardware counters, and a comparison of two profiles by symbol |
| `prof.sh <variant> <label> <loops> <query>...`, `hotq.py <run>...` | a system-wide profile of hot runs of the given queries with hardware counters (cycles, instructions, cache misses, TLB walks) and the counts of the memory system calls; `PROF_EVENT=dtlb_walk` samples on a hardware event instead of the time (compare with `ACMP_FREQ=100 acmp.py`); `hotq.py` lists the hot time of every query by variant, to choose the queries |
| `qoffcpu.sh <variant> <label>`, `hoffcpu.sh <variant> <label> <loops> <query>...`, `offcpu.py` | where the threads of the server are blocked under the QPS load, or during hot runs of the given queries (`sched:sched_switch` with call chains): the blocked time by reason, such as a futex of ClickHouse, the address space lock of the kernel in a mapping call or in a page fault, preemption |
| `qsys.sh <variant> <label>`, `sysdur.py` | how long `mmap`, `munmap`, `mprotect`, `madvise` and `mremap` take under the QPS load: calls per second, time inside the calls per second of wall time, the longest calls with their sizes |
| `smapsdur.sh <variant> <label>` | how long one read of `/proc/<pid>/smaps_rollup` of the server takes under the QPS load, the number of its mappings and the largest ones |
| `sysusers.py <kernel frame regex>` | which user code is behind the samples of a profile that are inside the kernel functions matching the pattern |
| `fibstat.sh`, `fibstats.py` | the counters of a fibmalloc built with `FIB_CH_STATS` (large allocations by size: from a cache, mapped, freed by the owner or by another thread, unmapped; `realloc` kept or moved); the server also prints them when it exits |
| `memq.py --run <run> --variants a,b`, `memq_report.py <run>` | the peak RSS and the page faults of every query separately on a long-lived server: the peak is reset before every try (`/proc/<pid>/clear_refs`); `--extra=--max_threads=N` passes a setting to the client |
| `memts.py --run <run> --variant a --mode hot\|load\|qps:<s>\|q:<n>`, `memts_report.py <run> [--summary]` | time series over one test: the RSS, the allocator statistics (`system.jemalloc_stats`, parsed by `jstats.py`: allocated, active, dirty, metadata, thread caches, and how the memory is spread over the arenas), the server metrics; what the peak consists of |
| `migr.sh <variant>` | how often the scheduler moves threads between CPUs during the hot queries (`MIGR_EXTRA=--max_threads=N` for another number of query threads) |
| `seqp.py <run> <connections> <variant>...` | QPS tests over persistent HTTP connections in the given order inside one process, as `bench.py` runs them, without a discarded test: to tell what a test leaves in the process of the harness from what it leaves in the system (`vmq.py` runs one test per process) |
| `vmq.py <run> <variant> <round> <seconds> [connections] [http]` | the concurrent QPS test (`http`: over persistent HTTP connections) with the counters of the automatic NUMA balancing of the kernel (`/proc/vmstat`: hinting faults, migrated pages) |

## What makes the difference

The code of an allocator takes about 2% of the CPU time of ClickBench under concurrent load. The differences between the
allocators come from where the memory they return is located and from how they give memory back to the OS:

- **NUMA locality.** jemalloc with `percpu_arena:percpu` returns memory that was last used on the same CPU, so on the
  same NUMA node. An allocator with caches per thread or one global pool returns memory of another node after a thread
  migrates or after another thread frees the block: the same instructions take 1.5 times more cycles. jemalloc with
  `percpu_arena:disabled` loses in the same way. Every patch script has a gate for this, and it is the largest factor
  for mimalloc, tcmalloc, snmalloc and rpmalloc. The NUMA-aware mode of tcmalloc tells two groups of nodes apart, not
  more, so it is enough on a machine with two nodes only. fibmalloc needs it twice: for the pool of large blocks and
  for the arenas, which belong to threads for their whole life.
- **Eager release of memory** on the path of the query: `madvise` for the tail of a block shrunk by `realloc`
  (mimalloc; ClickHouse shrinks every filtered column), for every large block returned to the global pool (snmalloc),
  for free pages above a small threshold per thread (rpmalloc). jemalloc purges in background threads after a delay.
- **A global lock for large allocations**: the page heap of tcmalloc serves everything above 256 KiB under one lock;
  ClickHouse allocates blocks of 256 KiB to 4 MiB all the time.
- **A mapping per large block** (fibmalloc): every block above 256 KiB is mapped when it is allocated and unmapped
  when it is freed, with one freed mapping kept per thread and power of two. Most of these blocks are freed by another
  thread than the one that allocated them, so a cache per thread does not see them again. It is the system calls,
  the page faults, and the lock of the address space of the process, which every thread of the server shares.
- **A global lock on the way of `delete`** (fibmalloc): ClickHouse asks the allocator for the size of a block on every
  `delete` without a size, and the query of fibmalloc takes one spin lock for the whole process.
- **The rseq area**: musl registers its own rseq area for every thread, so the registration of tcmalloc fails and it
  silently falls back to caches per thread.
- **Transparent huge pages**: mimalloc and snmalloc ask for them, the default configuration of jemalloc does not.
  `thp:always` with a shorter decay gives jemalloc 15 to 30% less memory under the load at the same QPS (0.98 to
  1.01 of the default configuration without the memory sampler of the harness; 1.02 to 1.07 with it), but
  khugepaged then makes the purged pages resident again in an idle server, unless
  `/sys/kernel/mm/transparent_hugepage/khugepaged/max_ptes_none` is 0: see `thp:auto` in `base/allocator/README.md`.
- **Reuse order** (mimalloc): a freed block goes to a separate list and is reused only after the free list of the
  page is exhausted, so the next allocation touches a block that left the CPU cache long ago. `MI_CH_LIFO_FREE` reuses
  the last freed block first.

## fibmalloc

fibmalloc was measured on 2026-12-15 and 2026-12-16, with jemalloc in every run.

**How it works**, as far as it matters here. A thread owns an arena for its whole life. A block of up to 256 KiB is a
run of 4 KiB units inside a window of 2 MiB of the arena; a new window is made resident at once
(`MADV_POPULATE_WRITE`). A larger block is a mapping of its own: a slice, a multiple of 2 MiB, of one address space
reservation of 256 GiB, made accessible with `mprotect` and given back by mapping the slice inaccessible again. A
thread keeps one freed mapping per power of two. A block freed by another thread waits in the inbox of the arena it
came from; the owner of the arena takes one or two entries from the inbox per call of its own.

ClickHouse allocates blocks of 256 KiB to a few MiB all the time, and another thread frees most of them: 84 to 92% of
the blocks of 256 to 512 KiB. Nearly all of those are the blocks of `PartitionedRecordBuffer`, up to 14 thousand per
query: they have exactly 256 KiB and an alignment of 64 bytes, and fibmalloc takes the size plus the alignment plus 16
bytes for an aligned request, which is above the limit. Stock fibmalloc makes 4500 `mmap` calls and takes 350 thousand
page faults per query under the concurrent load on `c8g.metal-48xl`: 14.1 s of system time per query against 2.2 s of
user time.

Ratios to jemalloc in the same run; "best" is the configuration of the table in "Patches":

| | `c8g.metal-48xl`: stock | best | `c6a.metal`: stock | best |
|---|---|---|---|---|
| Hot runs, geometric mean (3 rounds) | 2.627 | 1.044 | 1.931 | 1.035 |
| QPS, 10 connections (2 rounds of 60 s) | 0.071 | 0.983 | 0.118 | 0.998 |
| QPS, 32 persistent HTTP connections (2 rounds) | 0.07 | 0.936 | 0.15 | 1.002 |
| Load of 100 Parquet files, time (2 rounds) | 1.390 | 0.962 | 1.531 | 1.040 |
| Sequential run: hot, geometric mean | 2.233 | 1.008 | 1.970 | 1.017 |
| Sequential run: sum of the cold runs | 1.81 | 1.08 | 2.09 | 1.37 |
| Average RSS with 10 connections | 0.96 (27.9 GiB) | 1.68 (49.4 GiB) | 1.10 (25.3 GiB) | 1.59 (37.5 GiB) |
| Peak RSS of the load | 0.73 (57.1 GiB) | 0.85 (67.3 GiB) | 0.85 (56.4 GiB) | 1.14 (83.7 GiB) |

The QPS is without the memory sampler of the harness (see "The memory sampler"), except for the stock allocator with
32 connections, which was measured with it only.

The steps, each on top of the previous ones (QPS with 10 connections and the hot runs, ratios to jemalloc; one round
per step, or the range of several runs; 3 rounds for the first row and for the rows from the arenas on, 2 rounds for
the QPS of the last two). The steps up to `FIB_CH_MADVISE_RELEASE` were measured with the memory sampler on, which
takes 5% from the QPS of jemalloc on `c8g` and 3% on `c6a.metal`, and less than 2% from that of these configurations:
compare those rows with each other. The last two rows are from another run, without the sampler, in which the row
before them had 0.972 and 1.084 on `c8g`, 0.987 and 1.043 on `c6a`:

| Step | Definitions | `c8g`: QPS | hot | `c6a`: QPS | hot |
|---|---|---|---|---|---|
| stock | | 0.076 | 2.63 | 0.126 | 1.93 |
| a thread keeps 256 freed mappings per power of two; `realloc` keeps a block that is large enough; a reservation of 16 TiB | `FIB_CH_DIRECT_CACHE_SLOTS=256`, `FIB_CH_REALLOC_IN_PLACE`, `MICRON_ABC_VA_RESERVE_SIZE` | 0.397 | 1.17 | 0.397 | 1.07 |
| 8 mappings per thread, and a pool of 32 GiB for all threads | `FIB_CH_DIRECT_CACHE_SLOTS=8`, `FIB_CH_DIRECT_SHARED`, `FIB_CH_DIRECT_SHARED_BYTES` | 0.547 | 1.22 | 0.882 | 1.06 |
| the size of a block without the global lock | `FIB_CH_NO_EXTERNAL` | 0.627 | 1.18 | 0.902 | 1.05 |
| a pool per NUMA node | `FIB_CH_NUMA` | 0.87 to 0.91 | 1.07 to 1.12 | 0.96 to 1.02 | 1.03 to 1.06 |
| arenas per NUMA node | `FIB_CH_NUMA_ARENAS` | 1.005 | 1.065 | 1.025 | 1.038 |
| slices given back with `madvise` | `FIB_CH_MADVISE_RELEASE` | 1.028 | 1.070 | 1.016 | 1.044 |
| an inbox of 1024 entries | `FIB_CH_INBOX_SLOTS=1024` | 0.988 | 1.056 | 1.002 | 1.035 |
| a thread keeps 24 MiB of empty windows | `FIBMALLOC_RETAIN_BYTES_PER_WORKER=25165824` (the stock value on x86-64) | 0.980 | 1.044 | | |

What it was:

- **A system call per large block.** With 256 cached mappings per thread instead of one, the system time of the hot
  runs on `c8g` goes from 3451 s to 82 s (jemalloc: 63 s).
- **The reservation runs out.** A mapping takes at least 2 MiB of the reservation, and the cached ones keep theirs.
  After 256 GiB a mapping is made outside of it, with three system calls and an entry in an index under a global spin
  lock: 21.7% of the CPU time of the server was the loop of that lock.
- **Blocks freed by another thread** do not reach the cache of the thread that allocates, and the owner takes them
  from its inbox too slowly: a pool for all threads. It has to be large: with 8 GiB instead of 32 the QPS is 0.44
  instead of 0.55 of jemalloc on `c8g`, and 0.63 instead of 0.88 on `c6a.metal`. It has no decay.
- **A global spin lock on the way of `delete`.** `abc::query_size` looks into a list of external ranges under one
  spin lock, and ClickHouse asks for the size of a block on every `delete` without a size: 463 s of CPU time per minute
  of the load on `c8g`, 28 s on `c6a.metal`.
- **`realloc` copies.** The `realloc` that fibmalloc exports for C always takes a new block; about half of the calls
  for 16 KiB and more fit into the block they have.
- **NUMA, the pool.** A mapping from a pool has its pages on the node of the thread that used it before. The hot runs
  executed the same number of instructions as with jemalloc in 1.63 times the cycles, and in 1.13 times with a pool
  per node. With the server on one node (`numactl`) fibmalloc without any NUMA gate had the QPS of jemalloc.
- **NUMA, the arena.** A thread keeps its arena for life, and with it the windows whose pages it touched first where
  it ran then; the scheduler moves the threads of the pools between the nodes. With pools per node the hot runs
  on `c8g` still took 677 to 687 s of user CPU time against 623 s of jemalloc, and 607 against 604 s on one node. With
  an arena per node (a thread asks where it runs once in 256 calls and changes the arena when it was moved) it is
  626 s. `kernel.numa_balancing=0` changes nothing for fibmalloc.
- **The lock of the address space.** Under the load of 10 connections on `c8g` the threads of the server spend
  16 s per second of wall time inside mapping calls (jemalloc: 0.4 s): 1400 `mprotect` calls per second of 4.2 ms on
  average, 900 `mmap` calls of 5.9 ms that make a slice inaccessible, single calls of 80 ms. With
  `FIB_CH_MADVISE_RELEASE` a slice stays accessible and is given back with `madvise`. With 10 connections this does not
  change the QPS; with 32 persistent connections on `c8g` the QPS without it is 0.56 to 0.68 of jemalloc, with twice
  the system time. The guard after a block is not guaranteed any more.
- **The inbox overflows.** It has 64 entries; a free that finds it full goes to a list under a spin lock of the arena.
  ClickHouse frees the closures of the jobs of a pipeline in the threads that ran them, and one thread allocated them
  all: 1.7% of the CPU samples of the hot runs on `c8g` were in the loop of that lock, all of them under the
  destruction of a job of the thread pool. With 1024 entries they are gone (11 samples of 126 thousand), and the hot
  runs on `c8g` go from 1.084 to 1.056 of jemalloc.
- **No empty windows are kept on AArch64.** Above its first nine windows a thread keeps 24 MiB of empty ones on
  x86-64 and none elsewhere. With 24 MiB kept on `c8g`, under the load of 10 connections `MADV_POPULATE_WRITE` is
  called 500 times per second instead of 1085, and the threads spend 5.8 s per second inside mapping calls instead of
  7.6 s; the hot runs go from 1.056 to 1.044 of jemalloc (from 1.084 to 1.056 without the larger inbox), the QPS with
  32 connections from 0.92 to 0.94, for 3 to 5 GiB of RSS.

Tried, and not in the script, because there was no gain (QPS with 10 connections on `c8g`, ratio to jemalloc, with
and without the change):

- one accessible mapping for the whole reservation instead of `mprotect` per slice: the same as
  `FIB_CH_MADVISE_RELEASE`, which changes less; and with something that reads `/proc/<pid>/smaps_rollup` once per
  second the QPS falls to 0.56 (the read lets go of the lock only between two mappings);
- a level of the pool per CPU: 0.878 against 0.895;
- `realloc` that grows a mapping in place: 0.23 against 0.40 (0.35 against 0.40 on `c6a`);
- the owner of a mapping takes over the mappings that other threads free: 0.594 against 0.627;
- different offsets of the large blocks inside their slices (cache colors): 0.895 against 0.906;
- the aligned blocks of 256 KiB as runs inside windows: 0.54, and 0.81 with 256 MiB of empty windows kept per
  thread, at 145 GiB of RSS;
- 64 entries of the inbox taken per call instead of two: no change;
- the number of TLB walks is not the cost: a configuration with the walks of jemalloc had the cycles of the one
  without.

What remains:

- the hot runs are 4% slower than with jemalloc on both machines; on `c6a.metal` it is 5% more user CPU time, on
  `c8g` the CPU time is the same, and fibmalloc makes three times the `mmap` calls and ten times the `mprotect` calls
  of jemalloc (10.6 against 3.7 thousand and 7.8 against 0.8 thousand in 30 runs of five queries);
- the memory under the load of 10 connections is 1.6 to 1.7 times that of jemalloc: the pool has no decay, and a
  window is made resident as a whole. With 32 connections it is the same as with jemalloc;
- the sum of the cold runs of the sequential test is 1.08 of that of jemalloc on `c8g` and 1.37 on `c6a.metal`, which
  was not looked into;
- with 32 persistent connections on `c8g` the QPS is 0.94 of that of jemalloc (two runs); with 10 connections the
  threads still spend 5.8 s per second of wall time inside mapping calls (jemalloc: 0.4 s), and 5 s per second
  blocked on the lock of the address space;
- a `getcpu` system call per large allocation and once per 256 calls of a thread (the patch asks the kernel directly);
- the page size is a compile-time constant in `micron`, 64 KiB on AArch64, whatever the kernel has.

Reported to the authors on 2026-12-16, each with a small program that shows it on the unpatched allocator:

- https://github.com/rfgplk/fibmalloc/issues/6: the spin lock for the whole process in `abc::query_size`, which every
  `realloc` takes too (6 µs of CPU time per call with 16 threads, 17 ns with one);
- https://github.com/rfgplk/fibmalloc/issues/7: two or more large blocks alive per thread (300 KiB: 3.6 µs per block
  one at a time, 36 µs two at a time, 244 µs with 16 threads);
- https://github.com/rfgplk/fibmalloc/issues/8: aligned requests are padded although the plain block would have the
  alignment (a page aligned to a page takes three; 256 KiB aligned to 64 bytes becomes a mapping);
- https://github.com/rfgplk/fibmalloc/issues/9: two kernel mappings per large block, so `malloc` returns null after
  about 32 thousand of them with the default `vm.max_map_count`, and the reservation holds 131072 of them;
- https://github.com/rfgplk/fibmalloc/issues/10: the C `realloc` always moves the block, also to the same size;
- https://github.com/rfgplk/fibmalloc/issues/11: the spin lock behind a full inbox (7 µs per `free` with 16 threads
  that free the blocks of a waiting thread, 42 ns with one);
- https://github.com/rfgplk/fibmalloc/issues/12: no empty windows are kept on AArch64;
- https://github.com/rfgplk/micron.cpp/issues/2: the build with clang on AArch64 when AES is enabled.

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
