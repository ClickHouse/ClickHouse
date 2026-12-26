#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

FILE=${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_enum_default.nc

# A column that the file does not have gets the default of its type. For `Enum` it is the first
# element, not the zero of the underlying integer column, which is not a valid value.
$CLICKHOUSE_LOCAL -q "SELECT 1::Int32 AS x INTO OUTFILE '$FILE' TRUNCATE FORMAT NetCDF"

for defaults in 0 1
do
    $CLICKHOUSE_LOCAL -q "
        SELECT x, e, toInt8(e), e16, toInt16(e16), t, toInt8(t.1)
        FROM file('$FILE', NetCDF,
            'x Int32, e Enum8(''first'' = 1, ''second'' = 2), e16 Enum16(''a'' = -5, ''b'' = 7), t Tuple(Enum8(''p'' = 3, ''q'' = 4), Int32)')
        SETTINGS input_format_defaults_for_omitted_fields = $defaults"

    $CLICKHOUSE_LOCAL -q "
        CREATE TEMPORARY TABLE t (x Int32, e Enum8('first' = 1, 'second' = 2)) ENGINE = Memory;
        INSERT INTO t SELECT * FROM file('$FILE', NetCDF, 'x Int32, e Enum8(''first'' = 1, ''second'' = 2)')
            SETTINGS input_format_defaults_for_omitted_fields = $defaults;
        SELECT x, e FROM t"
done

rm -f "$FILE"
