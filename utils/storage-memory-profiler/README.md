# Storage memory profiler

`clickhouse-examples storage_memory_profiler` measures live jemalloc allocations while executing a stateful sequence of SQL files.
Unlike `parser_memory_profiler`, which isolates AST allocations for individual queries, this profiler keeps one ClickHouse context alive and records a checkpoint after each storage scenario.

Run it with a release build compiled with jemalloc profiling:

```bash
MALLOC_CONF=prof:true,prof_active:true,lg_prof_sample:0 \
  ./clickhouse-examples storage_memory_profiler \
  --file utils/storage-memory-profiler/scenarios/01_create_table.sql \
  --file utils/storage-memory-profiler/scenarios/02_insert_data.sql \
  --output-dir profiles \
  --path data
```

The command writes a tab-separated checkpoint summary to standard output and one jemalloc heap dump for the initial state and after every SQL file. The CI job runs the whole sequence twice per binary and compares each checkpoint transition of the second pass only, so that one-time process initialization is not charged to a scenario. A scenario must therefore leave no object behind after `09_cleanup.sql`; if it does, the second pass fails and the profiler exits non-zero. Allocations made while a thread joins or leaves a thread group are excluded from the comparison: they are per-thread accounting state that lives until the pool thread exits, so a scenario would otherwise be charged for whichever background threads happened to serve it. The profiler also reserves the job queue of the global thread pool before the first heap dump: the queue keeps the capacity of the longest backlog it has held, and how long a backlog gets depends on thread wake-up timing, so a measured pass could otherwise reach a new maximum. Once nothing merges or mutates a table any more, the scenarios stop its merges, so that a background merge-selection pass running at a heap dump is not charged to one checkpoint and credited back at the next. The inserted timestamps are fixed, so that the partition layout of the scenarios does not depend on the date of the run. It reuses the parser-memory check's batch symbolization, stable stack canonicalization, cross-version diff, and flamegraph report helpers, but publishes a separate storage-scenario report.

The scenarios are ordered by their numeric filename prefix and intentionally share state. They cover table creation, inserts, indexes, projections, dictionaries, multiple tables, many parts, system metadata, and cleanup.
