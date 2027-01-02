#!/usr/bin/env bash
# Tags: no-tsan, no-asan, no-msan, no-ubsan, no-fasttest, no-debug
#       ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
# NOTE: jemalloc is disabled under sanitizers

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ncpus="$(getconf _NPROCESSORS_ONLN)"

# The allocator must accept these options and keep the per-CPU arenas even with `abort_conf:true`.
# NOTE: abort:false for compatibility with debug builds.

# `timer_scale` multiplies the time-based thresholds (decay, thread cache GC, background thread sleep).
MALLOC_CONF=abort_conf:true,abort:false,timer_scale:2 ${CLICKHOUSE_LOCAL} -q 'SELECT 1' 2>&1

# `phycpu` under a restricted affinity mask: the CPU-to-arena map is built from the allowed CPU ids and the core
# topology, so a single CPU with a non-zero id must not disable the per-CPU arenas.
MALLOC_CONF=abort_conf:true,abort:false,percpu_arena:phycpu taskset --cpu-list $((ncpus-1)) ${CLICKHOUSE_LOCAL} -q 'SELECT 1' 2>&1
MALLOC_CONF=abort_conf:true,abort:false,percpu_arena:phycpu ${CLICKHOUSE_LOCAL} -q 'SELECT count() FROM numbers_mt(10000000) SETTINGS max_threads = 16' 2>&1
