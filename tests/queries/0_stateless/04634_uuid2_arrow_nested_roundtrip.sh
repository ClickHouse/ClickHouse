#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Arrow support is not compiled into the fast-test build.

# A self-round-trip of nested `UUID2` values (inside `Array`, `Tuple`, `Map`, `Nullable` and
# `LowCardinality`) through the Arrow format without an explicit schema must restore the exact `UUID2`
# type. The writer attaches the ClickHouse-specific discriminator (`ClickHouse:type` = `UUID2`) to the
# leaf fields, and the reader consults the child field during the list/struct/map recursion. Sibling
# plain `UUID` leaves carry no discriminator and keep reading back as `UUID`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

u="61f0c404-5cb3-11e7-907b-a6006ad3dba0"

echo "-- Arrow nested"
$CLICKHOUSE_LOCAL -q "
    SELECT
        ['$u'::UUID2] AS arr,
        map('$u'::UUID2, '$u'::UUID) AS m,
        tuple('$u'::UUID2, '$u'::UUID)::Tuple(a UUID2, b UUID) AS t,
        [NULL, '$u'::UUID2]::Array(Nullable(UUID2)) AS an,
        [tuple('$u'::UUID2, '$u'::UUID)]::Array(Tuple(a UUID2, b UUID)) AS deep
    FORMAT Arrow" \
    | $CLICKHOUSE_LOCAL --input-format Arrow \
        -q "SELECT toTypeName(arr), toTypeName(m), toTypeName(t), toTypeName(an), toTypeName(deep), toString(arr[1]), toString(an[2]), toString(deep[1].a) FROM table"

echo "-- Arrow LowCardinality (plain values)"
$CLICKHOUSE_LOCAL -q "SELECT toLowCardinality('$u'::UUID2) AS lc SETTINGS allow_suspicious_low_cardinality_types = 1 FORMAT Arrow" \
    | $CLICKHOUSE_LOCAL --input-format Arrow -q "SELECT toTypeName(lc), toString(lc) FROM table"

for t in UUID2 UUID
do
    echo "-- Arrow LowCardinality($t) (dictionary-encoded)"
    $CLICKHOUSE_LOCAL -q "SELECT toLowCardinality('$u'::$t) AS lc SETTINGS output_format_arrow_low_cardinality_as_dictionary = 1, allow_suspicious_low_cardinality_types = 1 FORMAT Arrow" \
        | $CLICKHOUSE_LOCAL --input-format Arrow -q "SELECT toTypeName(lc), toString(lc) FROM table"
done
