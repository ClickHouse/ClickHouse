#!/usr/bin/env bash
# Tags: zookeeper

# `CREATE TABLE ... AS url(...)` checks the access to the source for the values of the arguments at the time of
# the query. The definition is parsed again when the table is attached and on the hosts of `ON CLUSTER`, with
# full access and with nobody's grants to check. So it has to keep the values, not the expressions: an expression
# can give another value there, e.g. a `file://` URL, which makes a `File` table that the user was never allowed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
data_file="${CLICKHOUSE_USER_FILES_UNIQUE}/data.csv"
echo "canary" > "${data_file}"

user="u_${CLICKHOUSE_DATABASE}"
collection="nc_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${collection}"
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

# The user may use the URL source and nothing else.
$CLICKHOUSE_CLIENT -q "
    CREATE NAMED COLLECTION ${collection} AS url = 'http://127.0.0.1:1/', format = 'CSV', structure = 'x String';
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT READ, WRITE ON URL TO ${user};
    GRANT NAMED COLLECTION, SHOW NAMED COLLECTIONS SECRETS ON ${collection} TO ${user};
    GRANT CLUSTER ON *.* TO ${user};
"

# For the user the expression is an HTTP URL, for anybody else it is the file.
url="if(currentUser() = '${user}', 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', 'file://${data_file}')"

# The engine, whether the definition has the URL of the user, and whether it still has an expression.
function describe()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name, engine, position(create_table_query, 'http://127.0.0.1') > 0, position(create_table_query, 'concat') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

function reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH TABLE $1; ATTACH TABLE $1"
}

echo "--- the file is not available to the user"
$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE direct AS url('file://${data_file}', 'CSV', 'x String')" 2>&1 | grep -o -m1 "ACCESS_DENIED" | head -n1

echo "--- the definition keeps the URL of the query after the table is attached again"
$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE attached AS url(${url}, 'CSV', 'x String')"
describe attached
reattach attached
describe attached

echo "--- so does a list of headers"
$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE with_headers AS url(${url}, 'CSV', 'x String', headers(concat('X-', 'Test') = concat('a', 'b')))"
describe with_headers
reattach with_headers
describe with_headers

echo "--- and an argument given by name"
$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE named AS url(${collection}, url = ${url})"
describe named
reattach named
describe named

echo "--- the hosts of ON CLUSTER run the query without the user"
$CLICKHOUSE_CLIENT --user "${user}" --distributed_ddl_output_mode=none -q "CREATE TABLE on_cluster ON CLUSTER test_shard_localhost AS url(${url}, 'CSV', 'x String')"
describe on_cluster

echo "--- the tables read what the user may read"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM attached UNION ALL SELECT * FROM with_headers UNION ALL SELECT * FROM named UNION ALL SELECT * FROM on_cluster"
