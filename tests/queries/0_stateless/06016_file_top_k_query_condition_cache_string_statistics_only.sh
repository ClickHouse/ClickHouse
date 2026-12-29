#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: writes and reads Parquet files

# `WHERE s != '' ORDER BY s LIMIT n` over Parquet with a `String` sort column filters by statistics only (without
# `use_top_k_dynamic_filtering_for_variable_length_types`), and it writes TopK entries of the query condition cache all
# the same: a rerun reads only the row groups that can hold a row of the result. Every row group holds an empty string,
# so its minimum never skips it: the condition on the sort column is moved to PREWHERE (pinned with
# `optimize_move_to_prewhere = 1`), so the best value of a row group is taken among the rows that pass it. A row group
# with NULLs has no range of the sort column, so it is read again. The files are in a directory of this test's database,
# so the first runs miss the cache. Every file of a glob decides the threshold, so a glob with a file whose version token
# is not settled yet (an mtime less than 3 s ago) uses no TopK entries. The strings of `06016_long.parquet` share their
# first 8 bytes, so their order is decided after them. A filter on a column with a `DEFAULT` expression, which can depend
# on the query (here on a custom setting), uses no TopK entries.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

SETTINGS="use_query_condition_cache = 1, use_query_condition_cache_for_top_k = 1, use_top_k_dynamic_filtering = 1,
    use_top_k_dynamic_filtering_for_variable_length_types = 0, query_plan_max_limit_for_top_k_optimization = 1000,
    input_format_parquet_filter_push_down = 1, input_format_parquet_preserve_order = 0, optimize_move_to_prewhere = 1,
    max_threads = 1, max_parsing_threads = 1"
WRITE="output_format_parquet_row_group_size = 1000, output_format_parquet_row_group_size_bytes = 536870912,
    output_format_parallel_formatting = 0, max_threads = 1, max_insert_threads = 1"
DATA="if(number % 7 = 0, '', concat(char(97 + intDiv(number, 7000) % 26), toString(number)))"
DIR="${CLICKHOUSE_DATABASE}_06016"

mkdir -p "${USER_FILES_PATH:?}/${DIR}"
${CLICKHOUSE_CLIENT} --query "
    DROP TABLE IF EXISTS t_06016;
    CREATE TABLE t_06016 (s String, n UInt64) ENGINE = File(Parquet, '${DIR}/06016.parquet')
        SETTINGS output_format_parquet_row_group_size = 1000, output_format_parquet_row_group_size_bytes = 536870912,
            output_format_parquet_max_dictionary_size = 1048576;
    INSERT INTO t_06016 SELECT ${DATA}, number FROM numbers(100000) SETTINGS ${WRITE};
    INSERT INTO FUNCTION file('${DIR}/06016_nulls.parquet', Parquet, 's Nullable(String), n UInt64')
        SELECT if(number % 10 = 9, NULL, ${DATA}), number FROM numbers(100000)
        SETTINGS ${WRITE}, output_format_parquet_max_dictionary_size = 1048576;
    INSERT INTO FUNCTION file('${DIR}/06016_plain.parquet', Parquet, 's String, n UInt64')
        SELECT ${DATA}, number FROM numbers(100000) SETTINGS ${WRITE}, output_format_parquet_max_dictionary_size = 0;
    INSERT INTO FUNCTION file('${DIR}/06016_long.parquet', Parquet, 's String, n UInt64')
        SELECT if(number % 7 = 0, '', concat('prefix__', ${DATA})), number FROM numbers(100000) SETTINGS ${WRITE};
    INSERT INTO FUNCTION file('${DIR}/06016_sorted.parquet', Parquet, 's String, n UInt64')
        SELECT concat('prefix__', leftPad(toString(number), 6, '0')), number FROM numbers(12000) SETTINGS ${WRITE};
    INSERT INTO FUNCTION file('${DIR}/06016_ties.parquet', Parquet, 's String, n UInt64')
        SELECT if(number < 20000, 'a', 'z'), number FROM numbers(100000) SETTINGS ${WRITE};
    DROP TABLE IF EXISTS t_06016_defaults;
    CREATE TABLE t_06016_defaults (s String, n UInt64, d UInt64 DEFAULT if(getSettingOrDefault('custom_06016_shift', 0) = 0, n, 11999 - n))
        ENGINE = File(Parquet, '${DIR}/06016_sorted.parquet');"
# An mtime in the past, so that the query condition cache trusts the version token of the file.
touch -d '2020-01-01 00:00:00' "${USER_FILES_PATH:?}/${DIR}"/*.parquet

# Two files for a glob. An mtime in the future keeps the version token of the second one unsettled until it is touched below.
cp "${USER_FILES_PATH:?}/${DIR}/06016.parquet" "${USER_FILES_PATH:?}/${DIR}/06016_peer_a.parquet"
${CLICKHOUSE_CLIENT} --query "
    INSERT INTO FUNCTION file('${DIR}/06016_peer_b.parquet', Parquet, 's String, n UInt64')
        SELECT concat('z', toString(number)), number FROM numbers(10) SETTINGS ${WRITE}"
touch -d '2020-01-01 00:00:00' "${USER_FILES_PATH:?}/${DIR}/06016_peer_a.parquet"
touch -d 'tomorrow' "${USER_FILES_PATH:?}/${DIR}/06016_peer_b.parquet"

# $1: name, $2: query, $3: extra settings of the reruns (optional)
run_case() {
    local first reference result expected
    first=$(${CLICKHOUSE_CLIENT} --query "$2 SETTINGS ${SETTINGS}, use_query_condition_cache = 0")
    reference=$(${CLICKHOUSE_CLIENT} --query "$2 SETTINGS ${SETTINGS}${3:+, $3}, use_query_condition_cache = 0")
    # One session: the server writes the TopK entries of a query when it destroys its pipeline, before it reads the next one.
    # Three reruns: a concurrent test that attaches a MergeTree table clears the whole query condition cache.
    result=$(${CLICKHOUSE_CLIENT} --query "
        $2 SETTINGS ${SETTINGS}, log_comment = '06016_$1_1';
        $2 SETTINGS ${SETTINGS}${3:+, $3}, log_comment = '06016_$1_2';
        $2 SETTINGS ${SETTINGS}${3:+, $3}, log_comment = '06016_$1_2';
        $2 SETTINGS ${SETTINGS}${3:+, $3}, log_comment = '06016_$1_2';")
    expected=$(echo "${first}"; for _ in 1 2 3; do echo "${reference}"; done)
    [ "${result}" = "${expected}" ] && echo "$1: same results" || echo "$1: different results"
}

for query in \
    "asc|SELECT s FROM t_06016 WHERE s != '' ORDER BY s LIMIT 10" \
    "desc|SELECT s FROM t_06016 WHERE s != '' ORDER BY s DESC LIMIT 10" \
    "offset|SELECT s, n FROM t_06016 WHERE notEmpty(s) ORDER BY s, n LIMIT 5 OFFSET 20" \
    "nullable|SELECT s FROM file('${DIR}/06016.parquet', Parquet, 's Nullable(String), n UInt64') WHERE s != '' ORDER BY s DESC LIMIT 10" \
    "lowcardinality|SELECT s FROM file('${DIR}/06016.parquet', Parquet, 's LowCardinality(String), n UInt64') WHERE s != '' ORDER BY s LIMIT 10" \
    "lowcardinality_desc|SELECT s FROM file('${DIR}/06016.parquet', Parquet, 's LowCardinality(String), n UInt64') WHERE s != '' ORDER BY s DESC LIMIT 10" \
    "lowcardinality_nullable|SELECT s FROM file('${DIR}/06016.parquet', Parquet, 's LowCardinality(Nullable(String)), n UInt64') WHERE s != '' ORDER BY s DESC LIMIT 10" \
    "plain|SELECT s FROM file('${DIR}/06016_plain.parquet') WHERE s != '' ORDER BY s LIMIT 10" \
    "long_prefix_desc|SELECT s FROM file('${DIR}/06016_long.parquet') WHERE s != '' ORDER BY s DESC LIMIT 10" \
    "nulls|SELECT s FROM file('${DIR}/06016_nulls.parquet') WHERE s != '' ORDER BY s LIMIT 10" \
    "nulls_first|SELECT s FROM file('${DIR}/06016_nulls.parquet') ORDER BY s DESC NULLS FIRST LIMIT 10" \
    "poison|SELECT s FROM t_06016 WHERE s > 'c' ORDER BY s LIMIT 10" \
    "nofilter_desc|SELECT s FROM t_06016 ORDER BY s DESC LIMIT 10" \
    "ties|SELECT s FROM file('${DIR}/06016_ties.parquet') ORDER BY s LIMIT 10"
do
    run_case "${query%%|*}" "${query#*|}"
done

PEERS="SELECT s FROM file('${DIR}/06016_peer_*.parquet', Parquet, 's String, n UInt64') WHERE s != '' ORDER BY s LIMIT 10"
run_case unsettled_peer "${PEERS}"
touch -d '2020-01-01 00:00:00' "${USER_FILES_PATH:?}/${DIR}/06016_peer_b.parquet"
run_case settled_peers "${PEERS}"
run_case defaults "SELECT s, n FROM t_06016_defaults WHERE d < 10 ORDER BY s LIMIT 3" "custom_06016_shift = 1"

# The reruns of the `poison` query read only the row groups that its TopK entry kept, so they must not write an entry of
# its predicate, which would drop the other row groups for every read with that predicate.
${CLICKHOUSE_CLIENT} --query "
    SELECT 'count with the cache', count() FROM t_06016 WHERE s > 'c' SETTINGS ${SETTINGS}, use_query_condition_cache = 1;
    SELECT 'count without the cache', count() FROM t_06016 WHERE s > 'c' SETTINGS ${SETTINGS}, use_query_condition_cache = 0;"

# A rerun skips the row groups through the cache, and reads a few of the 100 row groups, except over the file with
# NULLs, where no row group has a range of the sort column, over the glob with an unsettled file, and with a filter on a
# column with a `DEFAULT`. The reruns of `ties` still visit the 20 row groups equal to the threshold: overlapping runs
# may keep different ones of them, and would together exclude them all. Only the queries above: the test runner gives
# the other queries of this test its file name as log_comment, which starts with 06016_ as well.
${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT log_comment, max(ProfileEvents['QueryConditionCacheHits'] > 0), max(ProfileEvents['ParquetReadRowGroups'] < 10)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND event_date >= yesterday()
        AND match(log_comment, '^06016_(asc|desc|offset|nullable|lowcardinality|lowcardinality_desc|lowcardinality_nullable|plain|long_prefix_desc|nulls|nulls_first|poison|nofilter_desc|ties|unsettled_peer|settled_peers|defaults)_[12]\$')
    GROUP BY log_comment
    ORDER BY log_comment;
    DROP TABLE t_06016;
    DROP TABLE t_06016_defaults;"
rm -rf "${USER_FILES_PATH:?}/${DIR}"
