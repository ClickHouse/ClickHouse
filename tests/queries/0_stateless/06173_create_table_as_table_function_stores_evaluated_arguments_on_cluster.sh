#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: `ON CLUSTER` is not allowed for a table of a `Replicated` database.

# The hosts of `ON CLUSTER` build the table of `CREATE TABLE ... AS url(...)` without the user, with full access.
# So the definition that is sent to them has to have the values of the arguments that the access of the user was
# checked for, not the expressions: for a host an expression can give another value, e.g. a `file://` URL, which
# makes a `File` table that the user was never allowed. Also for a definition with a list of columns, whose table
# function is not executed where the query is submitted.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
data_file="${CLICKHOUSE_USER_FILES_UNIQUE}/data.csv"
echo "canary" > "${data_file}"

user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS without_columns; DROP TABLE IF EXISTS with_columns"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

# The user may use the URL source and nothing else.
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT READ, WRITE ON URL TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
"

# For the user the expression is an HTTP URL, for anybody else it is the file.
url="if(currentUser() = '${user}', 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', 'file://${data_file}')"

# The expression depends on the user, which `allow_nondeterministic_engine_arguments` has to allow. The value is what
# the definition keeps, so it is not evaluated again when the table is loaded.
allow="--allow_nondeterministic_engine_arguments 1"

$CLICKHOUSE_CLIENT --user "${user}" ${allow} --distributed_ddl_output_mode=none -q "
    CREATE TABLE without_columns ON CLUSTER test_shard_localhost AS url(${url}, 'CSV', 'x String');
    CREATE TABLE with_columns ON CLUSTER test_shard_localhost (x String) AS url(${url}, 'CSV', 'x String');
"

# The engine, and whether the definition still has the expression of the URL.
$CLICKHOUSE_CLIENT -q "
    SELECT name, engine, position(create_table_query, 'currentUser') > 0
    FROM system.tables WHERE database = currentDatabase() ORDER BY name"

$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM without_columns UNION ALL SELECT * FROM with_columns"

$CLICKHOUSE_CLIENT -q "DROP TABLE without_columns; DROP TABLE with_columns"
