#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `deduplicate_strings_on_read`, the repeated values of a String column are found only if the query
# does something with the column that wins the time of finding them back: calculates a costly function of it,
# or has it as the only key of GROUP BY, DISTINCT or LIMIT BY.
# A regular expression is costly if it has to run on every value: a pattern that is anchored to the beginning
# of the value, or that has no literal to search the values for first. The profile event `StringDeduplicationValuesRead` tells how many values were looked up.
# It also tells that the values of the rows that an earlier step of PREWHERE has filtered out are not looked up,
# and that a key is read as usual when PREWHERE has left only a few rows.

# What the events depend on besides the query: the columns cache keeps the columns ordinary, a search of a substring
# may be done during the scan instead, every replica reads its own share of the table, and several streams
# try a column that does not deduplicate at the same time.
# The conditions stay where the queries have them, so that it is known which step reads the column.
# Every query runs twice, and the second run must not skip the granules where the first one found no rows.
# A filter by the threshold of ORDER BY ... LIMIT would make the key a column of PREWHERE, which is read first.
SETTINGS="deduplicate_strings_on_read_min_compression_ratio = 0, use_columns_cache = 0, apply_string_filters_during_scan = 0, enable_parallel_replicas = 0, max_threads = 1, optimize_aggregation_in_order = 0, optimize_move_to_prewhere = 0, use_query_condition_cache = 0, use_top_k_dynamic_filtering = 0, use_top_k_dynamic_filtering_for_variable_length_types = 0"

$CLICKHOUSE_CLIENT --query "
    DROP TABLE IF EXISTS t;

    CREATE TABLE t (id UInt64, repeated String, unique String) ENGINE = MergeTree ORDER BY id;

    INSERT INTO t SELECT number, 'value_' || toString(number % 37), 'unique_' || toString(number) FROM numbers(100000);
"

# All queries go to the server in one session: a session takes a second in the builds with sanitizers.
QUERIES=""

# name, the setting `deduplicate_strings_on_read_unconditionally`, query
function run()
{
    local name=$1
    local unconditionally=$2
    local query=$3

    for deduplicate in 0 1
    do
        QUERIES+="
            $query
            SETTINGS deduplicate_strings_on_read = $deduplicate, deduplicate_strings_on_read_unconditionally = $unconditionally,
                $SETTINGS, log_comment = '$name $deduplicate';"
    done
}

run costly_function 0 "SELECT count() FROM t WHERE match(repeated, '^value_3\\\\d?\$')"
run costly_function_in_prewhere 0 "SELECT count() FROM t PREWHERE match(repeated, '^value_3\\\\d?\$')"
run function_of_costly_function 0 "SELECT upper(replaceRegexpOne(repeated, '^value_(\\\\d)', 'v-\\\\1')) AS k, count() FROM t GROUP BY k ORDER BY k LIMIT 3"
run only_key 0 "SELECT repeated, count() FROM t GROUP BY repeated ORDER BY repeated LIMIT 3"
run only_key_and_constant 0 "SELECT repeated, 1 AS one, sum(id) FROM t GROUP BY repeated, one ORDER BY repeated LIMIT 3"
run only_key_unique 0 "SELECT count() FROM (SELECT unique FROM t GROUP BY unique)"
run only_distinct_column 0 "SELECT count() FROM (SELECT DISTINCT repeated FROM t)"
run only_limit_by_column 0 "SELECT count() FROM (SELECT repeated FROM t LIMIT 1 BY repeated)"
run one_of_keys 0 "SELECT repeated, id % 2 AS parity, count() FROM t GROUP BY repeated, parity ORDER BY repeated, parity LIMIT 3"
run cheap_function 0 "SELECT sum(cityHash64(repeated)), count() FROM t WHERE repeated LIKE '%_3%'"
run pattern_with_literal 0 "SELECT count() FROM t WHERE match(repeated, 'value_3\\\\d?\$')"
run pattern_is_literal 0 "SELECT sum(length(replaceRegexpOne(repeated, 'value_', 'v-'))) FROM t"
run function_of_two_columns 0 "SELECT count() FROM t WHERE match(concat(repeated, unique), '^value_3\\\\d?unique')"
run no_use 0 "SELECT repeated FROM t FORMAT Null"
run no_use_unconditionally 1 "SELECT repeated FROM t FORMAT Null"
run costly_function_after_prewhere 0 "SELECT count() FROM t PREWHERE id % 100 = 3 WHERE match(repeated, '^value_3\\\\d?\$')"
run only_key_after_prewhere 0 "SELECT count(), sum(c) FROM (SELECT repeated, count() AS c FROM t PREWHERE id % 100 = 3 GROUP BY repeated)"
run only_key_after_half_prewhere 0 "SELECT count(), sum(c) FROM (SELECT repeated, count() AS c FROM t PREWHERE id % 2 = 1 GROUP BY repeated)"

$CLICKHOUSE_CLIENT --query "$QUERIES"

$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS query_log;

    SELECT
        splitByChar(' ', log_comment)[1] AS name,
        max(ProfileEvents['StringDeduplicationValuesRead']) AS looked_up,
        multiIf(
            looked_up = 0, 'no values are looked up',
            looked_up = 100000, 'all values are looked up',
            looked_up = 1000, 'the values of the rows that passed PREWHERE are looked up',
            looked_up = 50000, 'the values of the half of the rows that passed PREWHERE are looked up',
            looked_up < 50000, 'the lookup is given up',
            toString(looked_up)) AS with_setting,
        sumIf(ProfileEvents['StringDeduplicationValuesRead'], log_comment LIKE '% 0') AS without_setting
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '% _'
        AND event_date >= yesterday()
    GROUP BY name
    ORDER BY min(event_time_microseconds)
    FORMAT TSV;
" | cut -f 1,3,4

$CLICKHOUSE_CLIENT --query "DROP TABLE t"
