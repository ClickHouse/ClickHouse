#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Any native client can declare a secondary query and answer the read task request of a cluster function itself,
# so functions of the `ActionsDAG` in the response must be built with the access rights of the user.

user="u_${CLICKHOUSE_DATABASE}"
file="${CLICKHOUSE_DATABASE}.csv"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE src (id UInt64, v String) ENGINE = Memory;
    CREATE DICTIONARY dict (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'src')) LAYOUT(FLAT()) LIFETIME(0);
    INSERT INTO FUNCTION file('$file', 'CSV', 'x String') VALUES ('a');
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT CREATE TEMPORARY TABLE, FILE ON *.* TO $user;
"

python3 "$CUR_DIR"/05896_cluster_read_task_dag_access.python "$user" "$file" "${CLICKHOUSE_DATABASE}.dict"

$CLICKHOUSE_CLIENT -q "DROP USER $user"
