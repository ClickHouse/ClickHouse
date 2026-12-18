#!/usr/bin/env bash
# Tags: no-asan, no-msan, no-tsan
# Tag no-asan: jemalloc is disabled in asan builds (contrib/jemalloc-cmake/CMakeLists.txt), so there is no dirty page decay to adjust
# Tag no-msan: jemalloc is disabled in msan builds, see above
# Tag no-tsan: jemalloc is disabled in tsan builds, see above

# While the resident memory stays above the purge threshold for `memory_worker_decay_adjustment_period_ms`
# (src/Core/ServerSettings.cpp), the background memory worker sets jemalloc's dirty page decay period to 0;
# while it stays below the threshold for that period, the worker writes the default period back.
#
# What this test asserts is the allocator value itself, not a message about it: `system.jemalloc_stats`
# prints `arenas.dirty_decay_ms: <n>`, the value that `setDirtyDecayForAllArenas` writes. The value is
# sampled once before the pressure, then repeatedly while a 400 MiB table holds the pressure, then
# repeatedly after that table has been dropped. A sample is evidence of a *completed* update, so the test
# needs neither a message nor a wait for a point in time; both sampling windows are bounded, so a
# transition that never happens produces a wrong row instead of blocking the test.
#
# Each window spans at least 2s, which is twice the 1s recovery timeout that the worker's
# `purge_dirty_pages_cv.wait_for` uses (src/Common/MemoryWorker.cpp) when it misses a notification: even in
# that worst case the requested adjustment is applied well inside the window that follows the request.
#
# The result row states that some sample taken under pressure read 0 and that some sample taken afterwards
# read exactly the starting value again. Removing the `setDirtyDecayForAllArenas(0)` of the disabling
# branch leaves the value at its default and turns the second column into 0; removing the
# `setDirtyDecayForAllArenas(default_dirty_decay_ms)` of the re-enabling branch leaves it at 0 and turns
# the third column into 0.
#
# `max_server_memory_usage` * `memory_worker_purge_total_memory_threshold_ratio` puts the threshold at
# 128 MiB, well above the idle resident memory of this process, and the ballast is one block of 400 rows
# of 1 MiB so that the resident memory crosses the threshold once and then holds until the drop.
# `memory_worker_dynamic_hard_limit` is 0 so that the threshold does not depend on the machine.
#
# A system with less than 4 GiB is a documented exception (src/Common/MemoryWorker.cpp:1413): there the
# worker zeroes the default period at startup, so a starting value of 0 is correct behaviour. The test
# recognises that case from the message the worker prints when it applies that policy, and accepts it in
# the first column instead of failing.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CONFIG_FILE="${CLICKHOUSE_TMP}/memory_worker_decay_config.xml"
LOG_FILE="${CLICKHOUSE_TMP}/memory_worker_decay_console.log"
OUT_FILE="${CLICKHOUSE_TMP}/memory_worker_decay_observations.tsv"

cat > "${CONFIG_FILE}" <<'EOF'
<clickhouse>
    <max_server_memory_usage>2Gi</max_server_memory_usage>
    <memory_worker_dynamic_hard_limit>0</memory_worker_dynamic_hard_limit>
    <memory_worker_period_ms>10</memory_worker_period_ms>
    <memory_worker_decay_adjustment_period_ms>1</memory_worker_decay_adjustment_period_ms>
    <memory_worker_use_cgroup>0</memory_worker_use_cgroup>
    <memory_worker_purge_dirty_pages_threshold_ratio>0</memory_worker_purge_dirty_pages_threshold_ratio>
    <memory_worker_purge_total_memory_threshold_ratio>0.0625</memory_worker_purge_total_memory_threshold_ratio>
    <logger>
        <async>0</async>
        <console>1</console>
        <level>information</level>
    </logger>
</clickhouse>
EOF

SAMPLE="extract(stats, 'arenas[.]dirty_decay_ms: ([0-9]+)') FROM system.jemalloc_stats"

# One sampling window: 10 paced samples, 0.2s apart, so the window covers at least 2s of wall clock.
# The pacing is not a wait for a transition - every window always runs to its end and the assertions are
# `min`/`max` over its samples, so they do not depend on when inside the window the worker acts. The length
# is chosen from the worker itself: a request needs one worker period (10 ms) plus the pinned adjustment
# period (1 ms) to be raised, and at most the 1s condition-variable timeout to be served.
window() {
    for _ in $(seq 10); do
        echo "SELECT sleepEachRow(0.2) FROM numbers(1) FORMAT Null;"
        echo "INSERT INTO observations SELECT $1, ${SAMPLE};"
    done
}

# The console log goes to a file so that the standard error of the test stays empty.
${CLICKHOUSE_LOCAL} --config-file "${CONFIG_FILE}" --log-level information --multiquery "
CREATE TEMPORARY TABLE observations (moment UInt8, dirty_decay_ms UInt64) ENGINE = Memory;

-- Before the pressure: the default decay period that the memory worker started with.
INSERT INTO observations SELECT 0, ${SAMPLE};

CREATE TEMPORARY TABLE ballast ENGINE = Memory AS SELECT repeat('x', 1000000) AS s FROM numbers(400);
$(window 1)
DROP TABLE ballast;
$(window 2)

SELECT
    (SELECT dirty_decay_ms FROM observations WHERE moment = 0),
    (SELECT min(dirty_decay_ms) FROM observations WHERE moment = 1),
    (SELECT max(dirty_decay_ms) FROM observations WHERE moment = 2),
    (SELECT sumIf(value, event = 'MemoryAllocatorPurge') FROM system.events);
" > "${OUT_FILE}" 2> "${LOG_FILE}"

LOW_MEMORY=$(grep -c 'Low memory system detected' "${LOG_FILE}" || true)

# decay_enabled_at_start, decay_disabled_under_pressure, decay_restored_after_pressure, pages_were_purged.
# A failing statement leaves no row at all, and then nothing is printed here either.
awk -v low="${LOW_MEMORY}" 'BEGIN { OFS = "\t" }
    { print ($1 + 0 > 0 || low + 0 > 0), ($2 + 0 == 0), ($3 + 0 == $1 + 0), ($4 + 0 > 0) }' "${OUT_FILE}"

rm -f "${CONFIG_FILE}" "${LOG_FILE}" "${OUT_FILE}"
