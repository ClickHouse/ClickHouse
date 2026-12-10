#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-parallel
# Tag no-fasttest, no-msan: the Vortex format is not included in the fast test and MSan builds.
# Tag no-parallel: asserts `QueryConditionCacheHits` on the instance-wide query condition cache,
# which a parallel sibling test can wipe at any moment (see 04498_query_condition_cache_local_files).

# The query condition cache for Vortex files. The reader divides a file into buckets of 65536 rows and
# reports the buckets that returned no row, so that a later query with the same condition does not read
# them (`VortexScanSkippedBuckets`). The results must not change.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_DATABASE}_vortex_query_condition_cache"
mkdir -p "${USER_FILES_PATH:?}/${DATA_DIR}"

# 16 buckets, the last one shorter.
function write_file()
{
    ${CLICKHOUSE_CLIENT} --query "
        INSERT INTO FUNCTION file('${DATA_DIR}/data.vortex', Vortex)
        SELECT number + $1 AS n, toString(n) AS s FROM numbers(1000000)
        SETTINGS engine_file_truncate_on_insert = 1"
    # Backdate the file, so that its version token has settled and the cache engages.
    touch -d "$2" "${USER_FILES_PATH}/${DATA_DIR}/data.vortex"
}
write_file 0 '2020-01-01 00:00:00'

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS t_vortex_query_condition_cache"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_vortex_query_condition_cache (n UInt64, s String)
    ENGINE = File(Vortex, '${DATA_DIR}/data.vortex')"

SETTINGS="use_query_condition_cache = 1, use_top_k_dynamic_filtering = 1, query_plan_max_limit_for_top_k_optimization = 1000"

function run()
{
    ${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_TEST_UNIQUE_NAME}_$1" --query "$2 SETTINGS ${SETTINGS}${3:-}"
}

# Per query: whether it found entries in the cache, and how many buckets the reader skipped.
function events()
{
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    for name in "$@"
    do
        ${CLICKHOUSE_CLIENT} --query "
            SELECT '${name}', ProfileEvents['QueryConditionCacheHits'] > 0, ProfileEvents['VortexScanSkippedBuckets']
            FROM system.query_log
            WHERE query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}' AND current_database = currentDatabase() AND type = 'QueryFinish'"
    done
}

echo "--- a condition on one bucket"
run one_1 "SELECT count(), sum(n) FROM t_vortex_query_condition_cache WHERE n BETWEEN 300000 AND 300002"
run one_2 "SELECT count(), sum(n) FROM t_vortex_query_condition_cache WHERE n BETWEEN 300000 AND 300002"
# Another projection with the same condition uses the same entry, and the row numbers stay those of the file.
run one_rows "SELECT _row_number, n, s FROM t_vortex_query_condition_cache WHERE n BETWEEN 300000 AND 300002 ORDER BY n"
events one_1 one_2 one_rows

echo "--- a condition on the first and the last bucket"
run two_1 "SELECT n FROM t_vortex_query_condition_cache WHERE n IN (5, 999999) ORDER BY n"
run two_2 "SELECT n FROM t_vortex_query_condition_cache WHERE n IN (5, 999999) ORDER BY n"
events two_1 two_2

echo "--- a condition that the scan does not take: every bucket returns rows, none is skipped"
run modulo_1 "SELECT count() FROM t_vortex_query_condition_cache WHERE n % 1000000 = 300000"
run modulo_2 "SELECT count() FROM t_vortex_query_condition_cache WHERE n % 1000000 = 300000"
events modulo_1 modulo_2

echo "--- ORDER BY ... LIMIT"
# Only the last bucket has a row of the result, whatever the other buckets returned before the threshold got tight.
run top_k_1 "SELECT n FROM t_vortex_query_condition_cache ORDER BY n DESC LIMIT 3"
run top_k_2 "SELECT n FROM t_vortex_query_condition_cache ORDER BY n DESC LIMIT 3"
# The entries of the TopK must reach neither a TopK read in the other direction nor a plain read.
run top_k_asc "SELECT n FROM t_vortex_query_condition_cache ORDER BY n LIMIT 3"
run top_k_plain "SELECT count(), sum(n) FROM t_vortex_query_condition_cache"
run top_k_where_1 "SELECT n, s FROM t_vortex_query_condition_cache WHERE n % 2 = 0 ORDER BY n DESC LIMIT 3"
run top_k_where_2 "SELECT n, s FROM t_vortex_query_condition_cache WHERE n % 2 = 0 ORDER BY n DESC LIMIT 3"
events top_k_1 top_k_2 top_k_asc top_k_plain top_k_where_1 top_k_where_2

echo "--- the file is rewritten"
run rewrite_1 "SELECT count() FROM t_vortex_query_condition_cache WHERE n = 1000000"
run rewrite_2 "SELECT count() FROM t_vortex_query_condition_cache WHERE n = 1000000"
# Now the last row matches: the entry of the old version must not skip its bucket.
write_file 1 '2020-01-02 00:00:00'
run rewrite_3 "SELECT count() FROM t_vortex_query_condition_cache WHERE n = 1000000"
run rewrite_4 "SELECT count() FROM t_vortex_query_condition_cache WHERE n = 1000000"
events rewrite_1 rewrite_2 rewrite_3 rewrite_4

echo "--- the file table function, in the order of the file"
run ordered_1 "SELECT n FROM file('${DATA_DIR}/data.vortex', Vortex) WHERE n IN (6, 70000, 999999)" ", input_format_vortex_preserve_order = 1"
run ordered_2 "SELECT n FROM file('${DATA_DIR}/data.vortex', Vortex) WHERE n IN (6, 70000, 999999)" ", input_format_vortex_preserve_order = 1"
events ordered_1 ordered_2

${CLICKHOUSE_CLIENT} --query "DROP TABLE t_vortex_query_condition_cache"
rm -rf "${USER_FILES_PATH:?}/${DATA_DIR}"
