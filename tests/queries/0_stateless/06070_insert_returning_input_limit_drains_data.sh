#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `INSERT ... RETURNING ... FROM input` that stops at `LIMIT` must not break the next query on the same connection.

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_input_returning_drain"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_input_returning_drain (x UInt32) ENGINE = Memory"

printf '1\n2\n' | $CLICKHOUSE_CLIENT --max_insert_block_size 1000 -n -q "
    INSERT INTO t_input_returning_drain
        RETURNING (SELECT count(), sleep(0.2) FROM t_input_returning_drain)
        SELECT x FROM input('x UInt32') LIMIT 1 SETTINGS input_format = 'CSV';
    SELECT count() FROM t_input_returning_drain;
    SELECT 'next query on the same connection';
"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_input_returning_drain"
