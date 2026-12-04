#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `INSERT ... SELECT ... FROM input` that stops at `LIMIT` does not read all the data of the client.
# The client sends the rest of the data anyway. The server must read it, so that the next query
# of the same connection is not mixed with the `Data` packets that are left.

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_input_limit_drain"
$CLICKHOUSE_CLIENT -q "CREATE TABLE t_input_limit_drain (x UInt32) ENGINE = Memory"

$CLICKHOUSE_LOCAL -q "SELECT number FROM numbers(2000000) FORMAT CSV" | $CLICKHOUSE_CLIENT --max_insert_block_size 1000 -n -q "
    INSERT INTO t_input_limit_drain SELECT x FROM input('x UInt32') LIMIT 1 SETTINGS input_format = 'CSV';
    SELECT count() FROM t_input_limit_drain;
    SELECT 'next query on the same connection';
"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_input_limit_drain"
