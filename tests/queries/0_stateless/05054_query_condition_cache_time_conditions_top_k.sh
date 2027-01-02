#!/usr/bin/env bash
# Tags: no-parallel, no-parallel-replicas, no-random-detach
# no-parallel: drops the (instance-wide) query condition cache
# no-parallel-replicas: the query condition cache is populated per replica
# Tag no-random-detach: the test checks that a query reuses an entry of the query condition cache written by an
#   earlier query, and `ATTACH` of a `MergeTree` table clears the whole query condition cache

# Tests the query condition cache for conditions involving the current time in TopK reads, i.e.
# `ORDER BY ... LIMIT n` with dynamic filtering: they reuse the entries written by plain reads, but
# do not write entries under the derived condition themselves.
#
# Like 04931, the reuse check runs in a retry loop: the derived cache key intentionally rotates once
# per grid cell (once per day for a `today() - 100` constant), so a run straddling midnight can lose
# the entry between the priming query and the probing query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# query_plan_max_limit_for_top_k_optimization = 1000: `clickhouse-test` randomizes it, and a value below the
# `LIMIT` disables TopK dynamic filtering, turning the TopK reads into plain reads.
settings="use_query_condition_cache = true, use_query_condition_cache_for_time_conditions = true, use_query_condition_cache_for_top_k = true, use_top_k_dynamic_filtering = true, query_plan_max_limit_for_top_k_optimization = 1000"

# The same shape as in 04931: a single part mixing 'old' rows (matched by no current-time condition)
# with recent rows, with the old rows filling whole granules of their own so that they can be pruned
# granule-wise by the query condition cache.
${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS tab;
    CREATE TABLE tab (time DateTime, x UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 8192;
    INSERT INTO tab
    SELECT if(number < 1_000_000, toDateTime('2000-01-01 00:00:00') + (number % 86400), now() - (number % 3600)), number
    FROM numbers(2_000_000)
    SETTINGS max_insert_threads = 1, max_block_size = 2_000_000, min_insert_block_size_rows = 2_000_000, min_insert_block_size_bytes = 0;
"

# `ORDER BY time DESC` is not the table's order, so the read goes through TopK dynamic filtering.
# Such a read must not write entries under the derived condition: the granules it skips depend on
# the top rows matching its own condition, and a later query whose condition maps onto the same grid
# point may match fewer rows, so its top rows may lie in the skipped granules.
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CONDITION CACHE"
${CLICKHOUSE_CLIENT} --query "
    SELECT x FROM tab WHERE time >= today() - 100 ORDER BY time DESC LIMIT 5
    SETTINGS ${settings}, optimize_move_to_prewhere = false FORMAT Null"
echo -n "top k, entries cached: "
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.query_condition_cache"

# A TopK read must also be able to reuse the entries primed by a plain `SELECT ... WHERE`, which are
# keyed on the derived condition of the predicate alone (the predicate-only reuse hash). The plain
# read writes them from `WHERE` if the predicate stays there, or from `PREWHERE` if it is moved there
# (the default): the derived condition hashes the same in both, so the TopK read reuses either.
check_reuse()
{
    local move_to_prewhere=$1
    ${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CONDITION CACHE"
    for _ in 1 2 3; do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT sum(x) FROM tab WHERE time >= today() - 100
            SETTINGS ${settings}, optimize_move_to_prewhere = ${move_to_prewhere} FORMAT Null"
        ${CLICKHOUSE_CLIENT} --query "
            SELECT x FROM tab WHERE time >= today() - 100 ORDER BY time DESC LIMIT 5
            SETTINGS ${settings}, optimize_move_to_prewhere = ${move_to_prewhere} FORMAT Null -- probe reuse ${move_to_prewhere}"
        ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
        reuse=$(${CLICKHOUSE_CLIENT} --query "
            SELECT ProfileEvents['QueryConditionCacheHits'] > 0
            FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600
                AND type = 'QueryFinish'
                AND current_database = currentDatabase()
                AND endsWith(query, '-- probe reuse ${move_to_prewhere}')
            ORDER BY event_time_microseconds DESC
            LIMIT 1")
        if [ "${reuse}" == "1" ]; then
            break
        fi
        ${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CONDITION CACHE"
    done
}
check_reuse false
echo "plain WHERE entries reused by top k: ${reuse}"
check_reuse true
echo "plain PREWHERE entries reused by top k: ${reuse}"

# The same with an explicit `PREWHERE`: the TopK read composes `__topKFilter` into it, so it probes the
# plain entries under the derived condition of the user `PREWHERE` alone. A multi-conjunct `PREWHERE`
# is flattened into `and(__topKFilter(...), a, b)`, so the TopK read rebuilds the `and(a, b)` key. It
# has a `WHERE` too: otherwise the `WHERE` probe (whose filter DAG then holds the `PREWHERE` alone)
# would hit the entry under the same key and hide a miss of the `PREWHERE` probe.
check_explicit_prewhere_reuse()
{
    local condition=$1
    local tag=$2
    ${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CONDITION CACHE"
    for _ in 1 2 3; do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT sum(x) FROM tab PREWHERE ${condition}
            SETTINGS ${settings} FORMAT Null"
        ${CLICKHOUSE_CLIENT} --query "
            SELECT x FROM tab PREWHERE ${condition} ORDER BY time DESC LIMIT 5
            SETTINGS ${settings} FORMAT Null -- probe reuse ${tag}"
        ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
        reuse=$(${CLICKHOUSE_CLIENT} --query "
            SELECT ProfileEvents['QueryConditionCacheHits'] > 0
            FROM system.query_log
            WHERE event_date >= yesterday() AND event_time >= now() - 600
                AND type = 'QueryFinish'
                AND current_database = currentDatabase()
                AND endsWith(query, '-- probe reuse ${tag}')
            ORDER BY event_time_microseconds DESC
            LIMIT 1")
        if [ "${reuse}" == "1" ]; then
            break
        fi
        ${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CONDITION CACHE"
    done
}
check_explicit_prewhere_reuse "time >= today() - 100" "explicit prewhere"
echo "plain explicit PREWHERE entries reused by top k: ${reuse}"
check_explicit_prewhere_reuse "time >= today() - 100 AND x != 7 WHERE x != 9" "explicit multi-conjunct prewhere"
echo "plain explicit multi-conjunct PREWHERE entries reused by top k: ${reuse}"
echo -n "explicit PREWHERE top k, same result as without the cache: "
${CLICKHOUSE_CLIENT} --query "
    SELECT (SELECT groupArray(x) FROM (SELECT x FROM tab PREWHERE time >= today() - 100 ORDER BY time DESC, x LIMIT 5 SETTINGS ${settings}))
        = (SELECT groupArray(x) FROM (SELECT x FROM tab PREWHERE time >= today() - 100 ORDER BY time DESC, x LIMIT 5 SETTINGS use_query_condition_cache = 0))"

# With the setting disabled, a TopK read of a condition involving the current time is not cached.
${CLICKHOUSE_CLIENT} --query "SYSTEM CLEAR QUERY CONDITION CACHE"
${CLICKHOUSE_CLIENT} --query "
    SELECT x FROM tab WHERE time >= today() - 100 ORDER BY time DESC LIMIT 5
    SETTINGS use_query_condition_cache = true, use_query_condition_cache_for_time_conditions = false,
        use_top_k_dynamic_filtering = true, query_plan_max_limit_for_top_k_optimization = 1000, optimize_move_to_prewhere = false FORMAT Null"
echo -n "disabled, entries cached: "
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM system.query_condition_cache"

${CLICKHOUSE_CLIENT} --query "DROP TABLE tab"
