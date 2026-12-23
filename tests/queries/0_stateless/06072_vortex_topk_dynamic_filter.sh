#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The threshold of `ORDER BY ... LIMIT` that the Vortex scan compares must not change any result,
# and it must make the scan skip the splits beyond it. `t` is a timestamp of seconds, which a
# `DateTime` reads as it is and `file` infers as `DateTime64(0)`.

USER_FILES_PATH=$($CLICKHOUSE_CLIENT_BINARY --query "select _path,_file from file('nonexist.txt', 'CSV', 'val1 char')" 2>&1 | grep Exception | awk '{gsub("/nonexist.txt","",$9); print $9}')
WORKING_DIR="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${WORKING_DIR}"
DATA_FILE="${WORKING_DIR}/data.vortex"

# Splits of at most 100 000 rows, in the order of `i`, and a copy.
for file in "$DATA_FILE" "${WORKING_DIR}/copy.vortex"; do
    $CLICKHOUSE_CLIENT -q "
        INSERT INTO FUNCTION file('$file', 'Vortex')
        SELECT
            number AS i,
            toUInt8(number % 7) AS u,
            toDate('2020-01-01') + intDiv(number, 1000) AS d,
            toDate32('1950-01-01') + intDiv(number, 1000) AS d32,
            toDateTime('2020-01-01 00:00:00', 'UTC') + number AS t,
            toDateTime64('2020-01-01 00:00:00', 3, 'UTC') + number AS t64,
            if(number % 3 = 0, NULL, number) AS n
        FROM numbers(1000000)
        SETTINGS engine_file_truncate_on_insert = 1"
done

SETTINGS="query_plan_max_limit_for_top_k_optimization = 0, input_format_vortex_filter_push_down = 1, max_rows_to_group_by = 0"

while read -r query; do
    echo "$query"
    query=${query//data.vortex/$DATA_FILE}
    with_filter=$($CLICKHOUSE_CLIENT -q "$query SETTINGS use_top_k_dynamic_filtering = 1, $SETTINGS")
    without_filter=$($CLICKHOUSE_CLIENT -q "$query SETTINGS use_top_k_dynamic_filtering = 0, $SETTINGS")
    echo "$with_filter"
    [ "$with_filter" == "$without_filter" ] || echo "differs from the result without the filter: $without_filter"
done <<'EOF'
SELECT i FROM file('data.vortex', 'Vortex') ORDER BY i LIMIT 3
SELECT i FROM file('data.vortex', 'Vortex') ORDER BY i DESC LIMIT 3 OFFSET 2
SELECT i FROM file('data.vortex', 'Vortex') WHERE i % 5 = 4 ORDER BY i DESC LIMIT 3
SELECT u, i FROM file('data.vortex', 'Vortex') ORDER BY u DESC, i LIMIT 3
SELECT d, i FROM file('data.vortex', 'Vortex') ORDER BY d DESC, i DESC LIMIT 3
SELECT d32, i FROM file('data.vortex', 'Vortex') ORDER BY d32, i LIMIT 3
SELECT t FROM file('data.vortex', 'Vortex') ORDER BY t DESC LIMIT 3
SELECT t FROM file('data.vortex', 'Vortex', 't DateTime(''UTC'')') ORDER BY t DESC LIMIT 3
SELECT t64 FROM file('data.vortex', 'Vortex') ORDER BY t64 LIMIT 3
SELECT n FROM file('data.vortex', 'Vortex') ORDER BY n LIMIT 3
SELECT d, count() FROM file('data.vortex', 'Vortex') GROUP BY d ORDER BY d DESC LIMIT 3
EOF

# The two copies are read one after the other: the threshold that the first one sets skips all
# but the first split of the second.
query_id="${CLICKHOUSE_DATABASE}_vortex_topk_$RANDOM$RANDOM"
for top_k in 1 0; do
    $CLICKHOUSE_CLIENT --query_id="${query_id}_${top_k}" -q "
        SELECT t FROM file('${WORKING_DIR}/{data,copy}.vortex', 'Vortex', 't DateTime(''UTC'')') ORDER BY t LIMIT 3 FORMAT Null
        SETTINGS use_top_k_dynamic_filtering = $top_k, max_threads = 1, input_format_vortex_preserve_order = 0, $SETTINGS"
done
# Read two files sequentially. The first sets the threshold. The second has a better
# key, ties that win on the secondary sort key, and many splits entirely beyond the threshold.
for utf8 in 0 1; do
    for part in 0 1; do
        file="${WORKING_DIR}/strings_${utf8}_$part.vortex"
        $CLICKHOUSE_CLIENT -q "
            INSERT INTO FUNCTION file('$file', 'Vortex')
            SELECT number + $part * 500000 AS i, multiIf(
                i = 999998, unhex('6100'), i = 999999, unhex('C3A900'),
                i < 10 OR i >= 999988, if(i % 2 = 0, unhex('610001'), unhex('C3A9')),
                'middle') AS s
            FROM numbers(500000)
            SETTINGS output_format_vortex_string_as_string = $utf8, engine_file_truncate_on_insert = 1, max_threads = 1"
    done
    for direction in ASC DESC; do
        id="${query_id}_string_${utf8}_$direction"
        for top_k in 1 0; do
            $CLICKHOUSE_CLIENT --query_id="${id}_$top_k" -q "
                SELECT hex(s), i FROM file('${WORKING_DIR}/strings_${utf8}_{0,1}.vortex', 'Vortex') ORDER BY s $direction, i DESC LIMIT 3
                SETTINGS use_top_k_dynamic_filtering = $top_k, use_top_k_dynamic_filtering_for_variable_length_types = 1,
                    max_threads = 1, input_format_vortex_preserve_order = 0, $SETTINGS" > "${WORKING_DIR}/result_$top_k"
        done
        diff -u "${WORKING_DIR}/result_0" "${WORKING_DIR}/result_1"
        cat "${WORKING_DIR}/result_1"
    done
done
$CLICKHOUSE_CLIENT --query_id="${query_id}_stats" -q "
    SELECT s FROM file('$file', 'Vortex') ORDER BY s LIMIT 3 FORMAT Null
    SETTINGS use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_variable_length_types = 0, $SETTINGS"
$CLICKHOUSE_CLIENT --query_id="${query_id}_collate" -q "
    SELECT s FROM file('$file', 'Vortex') ORDER BY s COLLATE 'en' LIMIT 3 FORMAT Null
    SETTINGS use_top_k_dynamic_filtering = 1, use_top_k_dynamic_filtering_for_variable_length_types = 1, $SETTINGS"
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
echo "Scans that compare the threshold, with the filter and without, and whether the second copy is skipped:"
$CLICKHOUSE_CLIENT -q "
    SELECT
        sumIf(ProfileEvents['VortexTopKFilterPushdown'], query_id = '${query_id}_1'),
        sumIf(ProfileEvents['VortexTopKFilterPushdown'], query_id = '${query_id}_0'),
        1.5 * sumIf(ProfileEvents['VortexScanSplits'], query_id = '${query_id}_1') < sumIf(ProfileEvents['VortexScanSplits'], query_id = '${query_id}_0')
    FROM system.query_log
    WHERE event_date >= yesterday() AND query_id LIKE '${query_id}_%' AND type = 'QueryFinish' AND current_database = currentDatabase()"

echo "String thresholds skip splits for both encodings and directions:"
$CLICKHOUSE_CLIENT -q "
    SELECT
        countIf(query_id LIKE '%_1' AND ProfileEvents['VortexTopKFilterPushdown'] > 0),
        countIf(query_id LIKE '%_0' AND ProfileEvents['VortexTopKFilterPushdown'] = 0),
        sumIf(ProfileEvents['VortexScanSplits'], query_id LIKE '%_1') < sumIf(ProfileEvents['VortexScanSplits'], query_id LIKE '%_0')
    FROM system.query_log
    WHERE event_date >= yesterday() AND startsWith(query_id, '${query_id}_string_') AND type = 'QueryFinish' AND current_database = currentDatabase()
    GROUP BY substring(query_id, 1, length(query_id) - 2)
    ORDER BY substring(query_id, 1, length(query_id) - 2)"
echo "No String threshold for statistics only or a collated sort:"
$CLICKHOUSE_CLIENT -q "
    SELECT count(), sum(ProfileEvents['VortexTopKFilterPushdown'])
    FROM system.query_log
    WHERE event_date >= yesterday() AND query_id IN ('${query_id}_stats', '${query_id}_collate')
        AND type = 'QueryFinish' AND current_database = currentDatabase()"

rm -rf "${WORKING_DIR}"
