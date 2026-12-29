#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Lazy materialization reads the deferred columns of the rows left by `LIMIT` in a second pass. The main read has
# already counted these rows, so the second pass must add only the bytes of its columns.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_lazy (k UInt64, v UInt64, d UInt32) ENGINE = MergeTree ORDER BY k
    SETTINGS ratio_of_defaults_for_sparse_serialization = 1;
    INSERT INTO t_lazy SELECT number, number, number FROM numbers(10000);

    CREATE TABLE t_lazy_final (key UInt64, version UInt64, category UInt8, payload String)
    ENGINE = ReplacingMergeTree(version) ORDER BY key
    SETTINGS index_granularity = 64, index_granularity_bytes = 10485760, add_minmax_index_for_numeric_columns = 0;
    SYSTEM STOP MERGES t_lazy_final;
    INSERT INTO t_lazy_final SELECT number, 1, number < 50, 'x' FROM numbers(3200);
    INSERT INTO t_lazy_final SELECT number * 10, 2, number < 5, 'x' FROM numbers(320);

    CREATE TABLE t_lazy_projection (id UInt64, k UInt64, payload String, PROJECTION p (SELECT id, k, _part_offset ORDER BY id))
    ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 128, index_granularity_bytes = 10485760;
    INSERT INTO t_lazy_projection SELECT number % 400, number, 'x' FROM numbers(4000);
"

# Without these, the randomized values turn lazy materialization off or make the counters vary from run to run.
SETTINGS="query_plan_max_limit_for_lazy_materialization = 0, enable_parallel_replicas = 0, use_top_k_dynamic_filtering = 0,
    merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability = 0"

# Prints `read_rows read_bytes total_rows_to_read` of the query.
function counters()
{
    ${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&wait_end_of_query=1" -d "$1 SETTINGS $2, $SETTINGS" \
        | grep -i '^X-ClickHouse-Summary' \
        | sed -E 's/.*"read_rows":"([0-9]+)".*"read_bytes":"([0-9]+)".*"total_rows_to_read":"([0-9]+)".*/\1 \2 \3/'
}

# The main read of the lazy query returns `v` and `_part_offset` of all rows, 160000 bytes. The second pass adds `d` of 100 rows.
for lazy in 0 1; do
    read -r rows bytes total < <(counters "SELECT d FROM t_lazy ORDER BY v LIMIT 100" "query_plan_optimize_lazy_materialization = $lazy")
    echo "lazy = $lazy: $rows of $total rows, $bytes bytes"
done

# The second pass of the lazy `FINAL` read: from a pool with several streams, in order with one. The read of the keys takes
# all 3520 rows, the read of the last versions takes one granule of 64 rows of each part. The second pass reads these 128 again.
for threads in 1 4; do
    read -r rows _ total < <(counters "SELECT payload, key FROM t_lazy_final FINAL WHERE category = 1" "max_threads = $threads, query_plan_optimize_lazy_final = 1")
    echo "FINAL, max_threads = $threads: $rows of $total rows"
done

# The main read takes one granule of 128 rows of the projection, and the other side of the join has 4000 rows. The second pass
# reads 5 granules of the parent part, which nothing has counted yet, so here it counts its rows.
read -r rows _ total < <(counters "SELECT t.payload FROM t_lazy_projection AS t JOIN numbers(4000) AS r ON t.k = r.number WHERE t.id = 200 ORDER BY t.k LIMIT 5" "optimize_use_projections = 1, query_plan_optimize_lazy_materialization = 1")
echo "projection: $rows of $total rows"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_lazy, t_lazy_final, t_lazy_projection"
