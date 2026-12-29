#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `allow_implicit_string_conversion_in_like`, `LIKE` over a numeric column matches its textual
# representation. The filter pushdown into the Vortex reader must not turn the pattern's prefix into
# a range over the numbers, which would drop rows 10-19 for `LIKE '1%'`.
DATA_FILE=$CUR_DIR/test_$CLICKHOUSE_TEST_UNIQUE_NAME.vortex

$CLICKHOUSE_LOCAL -q "SELECT toInt64(number) AS n FROM numbers(20) FORMAT Vortex" > "$DATA_FILE"

for pushdown in 0 1
do
    $CLICKHOUSE_LOCAL -q "
        SET allow_implicit_string_conversion_in_like = 1, input_format_vortex_filter_push_down = $pushdown;
        SELECT count() FROM file('$DATA_FILE', Vortex) WHERE n LIKE '1%';
        SELECT count() FROM file('$DATA_FILE', Vortex) WHERE n LIKE '1';
        SELECT count() FROM file('$DATA_FILE', Vortex) WHERE n NOT LIKE '1%';
        SELECT count() FROM file('$DATA_FILE', Vortex) WHERE n LIKE '1%9';
    "
done

rm -f "$DATA_FILE"
