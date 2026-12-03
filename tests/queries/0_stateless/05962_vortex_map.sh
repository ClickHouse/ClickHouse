#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# ^ the Vortex format is not included in the fast test and MSan builds

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE=$CUR_DIR/test_$CLICKHOUSE_TEST_UNIQUE_NAME.vortex

# `Map` columns are written as the Vortex `Map` type and read back as `Map`.
$CLICKHOUSE_LOCAL -q "
    SELECT
        mapFromArrays(arrayMap(x -> toString(x), range(number)), range(number)) AS m,
        map(toInt32(number), if(number = 1, NULL, toString(number))) AS nullable_values,
        map('x', range(number)) AS array_values,
        tuple(map('t', number)) AS in_tuple
    FROM numbers(3)
    FORMAT Vortex" > "$DATA_FILE"

$CLICKHOUSE_LOCAL -q "DESC file('$DATA_FILE', 'Vortex')"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA_FILE', 'Vortex') FORMAT TSV"

rm -f "$DATA_FILE"
