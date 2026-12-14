#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `IN` set reaches the Vortex scan as `list_contains`, or as a chain of equalities for dates and
# timestamps (up to 64 elements), 5 to 32 numbers and up to 3 strings. The results must be the same
# as with the pushdown off, and the `ProfileEvents` show what reached the scan and that a selective
# set drops whole splits. The set above 1024 elements that is not pushed is in
# `05236_vortex_in_subquery_pushdown_file`.

USER_FILES_PATH=$($CLICKHOUSE_CLIENT -q "SELECT value FROM system.server_settings WHERE name = 'user_files_path'")
WORKING_DIR="${USER_FILES_PATH%/}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${WORKING_DIR}"
DATA_FILE="${WORKING_DIR}/data.vortex"

# Several splits (they hold at most 100 000 rows each). The row 1 has `f = -0.0`. `p` is sorted and
# hardly compressible, so that the zones the scan skips are too far apart for one read.
$CLICKHOUSE_CLIENT -q "
    INSERT INTO FUNCTION file('$DATA_FILE', 'Vortex')
    SELECT
        number AS n,
        if(number % 3 = 0, NULL, number) AS nn,
        toString(number) AS s,
        toDate32('2020-01-01') + intDiv(number, 1000) AS d,
        toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number) AS t,
        if(number = 1, -0.0, toFloat64(number)) AS f,
        concat(leftPad(toString(number), 6, '0'), hex(cityHash64(number)), hex(cityHash64(number, 1)), hex(cityHash64(number, 2))) AS p
    FROM numbers(300000)
    SETTINGS engine_file_truncate_on_insert = 1"

KEYS=$(seq -s, 1000 7 1693) # 100 keys
STRING_KEYS="'${KEYS//,/\',\'}'"
FLOAT_KEYS="0.0,$(seq -s, -f '%.1f' 1000 7 1693)"

# check <case> <condition> [<more settings of the query with the pushdown>...]
check() {
    local query="SELECT count(), sum(n) FROM file('$DATA_FILE', 'Vortex') WHERE $2"
    local off on
    off=$($CLICKHOUSE_CLIENT --input_format_vortex_filter_push_down 0 -q "$query")
    on=$($CLICKHOUSE_CLIENT --input_format_vortex_preserve_order 1 --use_query_condition_cache 0 "${@:3}" --log_comment "case: $1" -q "$query")
    echo "$1: $on, same as without pushdown: $([ "$on" = "$off" ] && echo 1 || echo 0)"
}

check "UInt64 IN" "n IN ($KEYS)"
check "UInt64 IN, 8 keys" "n IN (1000, 1007, 1014, 1021, 1028, 1035, 1042, 1049)"
check "UInt64 NOT IN" "n NOT IN ($KEYS)"
check "Nullable(UInt64) IN" "nn IN ($KEYS)"
check "Nullable(UInt64) NOT IN" "nn NOT IN ($KEYS)"
check "String IN" "s IN ($STRING_KEYS)"
check "String IN, 2 keys" "s IN ('1000', '1007')"
check "Date32 IN, 64 keys" "d IN (SELECT toDate32('2020-01-01') + number * 3 FROM numbers(64))"
check "DateTime64 IN, 64 keys" "t IN (SELECT toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number * 7 + 1000) FROM numbers(64))"
check "DateTime64 IN, 65 keys" "t IN (SELECT toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number * 7 + 1000) FROM numbers(65))"
check "Float64 IN with a zero key, which matches -0.0 too" "f IN ($FLOAT_KEYS)"
check "Float64 NOT IN with a zero key" "f NOT IN ($FLOAT_KEYS)"

# 19 keys at the start of the file and one at its end: the scan tests each key against the zones,
# so it reads much less than for the whole range between them (with the smallest and the largest key
# alone, it would read as much). The scan runs on one thread: with several, the reads that are
# pending at once are coalesced together with the gaps between them, and how many there are depends
# on the timing, so under load the scan read most of the range.
FAR_KEYS=$($CLICKHOUSE_CLIENT -q "
    SELECT arrayStringConcat(groupArray(concat('''', p, '''')), ',') FROM file('$DATA_FILE', 'Vortex') WHERE n < 19 OR n = 299999 FORMAT TSVRaw")
check "Keys far apart" "p IN ($FAR_KEYS)" --max_parsing_threads 1
check "The range between them" "p BETWEEN '000000' AND '300000'" --max_parsing_threads 1

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT format('Keys far apart read less than half of the range between them: {}',
        sumIf(ProfileEvents['VortexReadBytes'], log_comment = 'case: Keys far apart') * 2
            < sumIf(ProfileEvents['VortexReadBytes'], log_comment = 'case: The range between them'))
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase()"
$CLICKHOUSE_CLIENT -q "
    SELECT format('{}: pushed {}, dropped {}, empty splits {}',
        substring(log_comment, 7),
        ProfileEvents['VortexFilterPushdownConjunctsPushed'],
        ProfileEvents['VortexFilterPushdownConjunctsDropped'],
        ProfileEvents['VortexScanEmptySplits'] >= 2)
    FROM system.query_log
    WHERE event_date >= yesterday() AND type = 'QueryFinish' AND current_database = currentDatabase() AND startsWith(log_comment, 'case: ')
    ORDER BY event_time_microseconds"

rm -rf "${WORKING_DIR}"
