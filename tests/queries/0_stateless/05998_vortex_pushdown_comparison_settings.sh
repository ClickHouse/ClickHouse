#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A comparison parses a string compared with a `DateTime64` with the `cast_string_to_date_time_mode` of the query it is written in:
# `best_effort` reads '20200101' as 2020-01-01, `basic` as Unix seconds. A view or a subquery with its own `SETTINGS` does not change
# that, so neither may the literal pushed into the Vortex scan.
DATA_FILE=$CUR_DIR/test_$CLICKHOUSE_TEST_UNIQUE_NAME.vortex

$CLICKHOUSE_LOCAL -q "
    SELECT
        toDateTime64('2020-01-01 00:00:00', 3, 'UTC') AS dt64,
        toDateTime('2020-01-01 00:00:00', 'UTC') AS dt
    UNION ALL
    SELECT
        toDateTime64(20200101, 3, 'UTC') AS dt64,
        toDateTime(20200101, 'UTC') AS dt
    FORMAT Vortex" > "$DATA_FILE"

$CLICKHOUSE_LOCAL -q "
    SET session_timezone = 'UTC', cast_string_to_date_time_mode = 'best_effort', input_format_vortex_filter_push_down = 1;
    CREATE VIEW v_basic AS SELECT * FROM file('$DATA_FILE', 'Vortex') SETTINGS cast_string_to_date_time_mode = 'basic';
    CREATE VIEW v_best_effort AS SELECT * FROM file('$DATA_FILE', 'Vortex') SETTINGS cast_string_to_date_time_mode = 'best_effort';
    CREATE VIEW v_basic_filtered AS SELECT * FROM file('$DATA_FILE', 'Vortex') WHERE dt64 > toDateTime64(0, 3, 'UTC') SETTINGS cast_string_to_date_time_mode = 'basic';
    CREATE VIEW v_basic_string_filtered AS SELECT * FROM file('$DATA_FILE', 'Vortex') WHERE dt64 >= '20200101' SETTINGS cast_string_to_date_time_mode = 'basic';
    SELECT 'view', count() FROM v_basic WHERE dt64 = '20200101';
    SELECT 'view, constant first', count() FROM v_basic WHERE '20200101' = dt64;
    SELECT 'view, not', count() FROM v_basic WHERE NOT (dt64 = '20200101');
    SELECT 'view best_effort, query basic', count() FROM v_best_effort WHERE dt64 >= '20200101' SETTINGS cast_string_to_date_time_mode = 'basic';
    SELECT 'subquery', count() FROM (SELECT * FROM file('$DATA_FILE', 'Vortex') SETTINGS cast_string_to_date_time_mode = 'basic') WHERE dt64 = '20200101';
    SELECT 'view with its own filter', count() FROM v_basic_filtered WHERE dt64 = '20200101';
    SELECT 'view with its own string filter', count() FROM v_basic_string_filtered WHERE dt64 < toDateTime64('2020-01-01 00:00:00', 3, 'UTC');
"
# The literal is still pushed down, not dropped.
$CLICKHOUSE_LOCAL -q "
    SET session_timezone = 'UTC', cast_string_to_date_time_mode = 'best_effort', input_format_vortex_filter_push_down = 1;
    CREATE VIEW v_basic AS SELECT * FROM file('$DATA_FILE', 'Vortex') SETTINGS cast_string_to_date_time_mode = 'basic';
    SELECT count() FROM v_basic WHERE dt64 = '20200101' FORMAT Null;
    SELECT 'view, pushed', sum(value) > 0 FROM system.events WHERE event = 'VortexFilterPushdownConjunctsPushed';
"
# When the comparisons of the filter disagree, only the string literal stays out of the scan: the other atom is still pushed.
$CLICKHOUSE_LOCAL -q "
    SET session_timezone = 'UTC', cast_string_to_date_time_mode = 'best_effort', input_format_vortex_filter_push_down = 1;
    CREATE VIEW v_basic_string_filtered AS SELECT * FROM file('$DATA_FILE', 'Vortex') WHERE dt64 >= '20200101' SETTINGS cast_string_to_date_time_mode = 'basic';
    SELECT count() FROM v_basic_string_filtered WHERE dt64 < toDateTime64('2020-01-01 00:00:00', 3, 'UTC') FORMAT Null;
    SELECT 'view with its own string filter, pushed and dropped',
        sumIf(value, event = 'VortexFilterPushdownConjunctsPushed') > 0, sumIf(value, event = 'VortexFilterPushdownConjunctsDropped') > 0
    FROM system.events;
"

rm -f "$DATA_FILE"
