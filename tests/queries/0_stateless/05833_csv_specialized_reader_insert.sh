#!/usr/bin/env bash

# `INSERT ... FORMAT CSV` with the CSV reader specialized for the table schema
# (`input_format_csv_specialized_reader`): empty fields, `\N` and omitted columns take the column `DEFAULT`
# exactly as with the generic reader. The same rows are inserted with the setting on (ids 1-4) and off (ids 11-14).

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_csv_specialized
    (
        id UInt64,
        x Int32 DEFAULT id * 10,
        s String DEFAULT concat('s', toString(id)),
        d Date DEFAULT '2000-01-01'
    )
    ENGINE = MergeTree ORDER BY id"

for setting in 1 0
do
    offset=$(( setting == 1 ? 0 : 10 ))
    printf '%d,,,\n%d,5,"x",2020-01-01\n%d,\\N,\\N,\\N\n' $((offset + 1)) $((offset + 2)) $((offset + 3)) \
        | $CLICKHOUSE_CLIENT --input_format_csv_specialized_reader "$setting" --query "INSERT INTO t_csv_specialized FORMAT CSV"
    printf '%d,"only s"\n' $((offset + 4)) \
        | $CLICKHOUSE_CLIENT --input_format_csv_specialized_reader "$setting" --query "INSERT INTO t_csv_specialized (id, s) FORMAT CSV"
    printf 'd,id\n2021-05-06,%d\n' $((offset + 5)) \
        | $CLICKHOUSE_CLIENT --input_format_csv_specialized_reader "$setting" --query "INSERT INTO t_csv_specialized FORMAT CSVWithNames"
done

$CLICKHOUSE_CLIENT --query "SELECT * FROM t_csv_specialized ORDER BY id"
$CLICKHOUSE_CLIENT --query "DROP TABLE t_csv_specialized"
