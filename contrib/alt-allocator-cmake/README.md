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

```
cmake ... -DENABLE_JEMALLOC=0 -DALT_ALLOCATOR=<mimalloc|tcmalloc|snmalloc|rpmalloc> -DALT_ALLOCATOR_SOURCE_DIR=<checkout>
          [-DALT_ALLOCATOR_DEFINES="A=1;B=2"]
```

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
