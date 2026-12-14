#!/usr/bin/env bash
# a user with no grants gets the same error from `CREATE` and `DROP HYPOTHETICAL INDEX` for each database, table, engine and column

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_06019_${CLICKHOUSE_DATABASE}"
db="${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
DROP USER IF EXISTS $user;
CREATE TABLE t_mt (x UInt64, secret String) ENGINE = MergeTree ORDER BY x;
CREATE TABLE t_memory (x UInt64) ENGINE = Memory;
CREATE USER $user;
"

run()
{
    local out
    out=$($CLICKHOUSE_CLIENT --user "$user" -q "$2" 2>&1)
    echo "$1: $(echo "$out" | grep -o -m1 'ACCESS_DENIED' || echo "$out")"
}

run "create, no database" "CREATE HYPOTHETICAL INDEX idx ON ${db}_missing.t (x) TYPE minmax GRANULARITY 1"
run "create, no table" "CREATE HYPOTHETICAL INDEX idx ON $db.t_missing (x) TYPE minmax GRANULARITY 1"
run "create, other engine" "CREATE HYPOTHETICAL INDEX idx ON $db.t_memory (x) TYPE minmax GRANULARITY 1"
run "create, no column" "CREATE HYPOTHETICAL INDEX idx ON $db.t_mt (missing) TYPE minmax GRANULARITY 1"
run "create, a column" "CREATE HYPOTHETICAL INDEX idx ON $db.t_mt (x) TYPE minmax GRANULARITY 1"
run "drop, no database" "DROP HYPOTHETICAL INDEX idx ON ${db}_missing.t"
run "drop, no table" "DROP HYPOTHETICAL INDEX idx ON $db.t_missing"
run "drop, a table" "DROP HYPOTHETICAL INDEX idx ON $db.t_mt"

$CLICKHOUSE_CLIENT -q "
DROP USER $user;
DROP TABLE t_mt;
DROP TABLE t_memory;
"
