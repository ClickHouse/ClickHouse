#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh


user="u_05510_${CLICKHOUSE_DATABASE}"
sess="sess_05510_${CLICKHOUSE_DATABASE}"

echo "a type change of a revoked column is denied, not described"
$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE t_access (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS add_minmax_index_for_numeric_columns = 0, index_granularity = 100;
    INSERT INTO t_access SELECT number, number FROM numbers(1000);
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT(a, b), SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t_access TO ${user};
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}&session_timeout=60" \
    --data-binary "CREATE HYPOTHETICAL INDEX i_b ON ${CLICKHOUSE_DATABASE}.t_access (b) TYPE minmax"
$CLICKHOUSE_CLIENT -n -q "
    REVOKE SELECT(b) ON ${CLICKHOUSE_DATABASE}.t_access FROM ${user};
    ALTER TABLE t_access MODIFY COLUMN b UInt32 SETTINGS mutations_sync = 2;
"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${user}&session_id=${sess}&session_timeout=60" \
    --data-binary "EXPLAIN WHATIF SELECT a FROM ${CLICKHOUSE_DATABASE}.t_access WHERE a = 1" 2>&1 | grep -o -m1 -e 'ACCESS_DENIED' -e 'UInt32'
$CLICKHOUSE_CLIENT -q "DROP USER ${user}"
