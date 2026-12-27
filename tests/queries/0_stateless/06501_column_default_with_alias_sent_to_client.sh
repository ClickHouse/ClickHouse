#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A default with an alias at the top level, such as `DEFAULT (1 AS x)`, keeps its parentheses in the description of
# the columns that the server sends to the client, so the client can parse it to calculate the omitted columns.

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_default_alias;
    CREATE TABLE t_default_alias
    (
        id UInt8,
        a UInt8 DEFAULT (1 AS x),
        b UInt8 DEFAULT ((id AS z) * 10 AS y),
        c UInt16 DEFAULT ((id * 100) AS w)
    ) ENGINE = Memory;
"
echo "(1)" | $CLICKHOUSE_CLIENT --input_format_defaults_for_omitted_fields 1 -q "INSERT INTO t_default_alias (id) FORMAT Values"
echo '{"id": 2}' | $CLICKHOUSE_CLIENT --input_format_defaults_for_omitted_fields 1 -q "INSERT INTO t_default_alias FORMAT JSONEachRow"
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM t_default_alias ORDER BY id;
    DROP TABLE t_default_alias;
"
