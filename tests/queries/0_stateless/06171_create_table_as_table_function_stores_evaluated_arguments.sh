#!/usr/bin/env bash

# `CREATE TABLE ... AS url(...)` checks the access to the source for the values of the arguments at the time of
# the query. The definition is parsed again when the table is attached, with full access and with nobody's
# grants to check. So it has to keep the values, not the expressions: an expression can give another value
# there, e.g. a `file://` URL, which makes a `File` table that the user was never allowed.
# `06173_create_table_as_table_function_stores_evaluated_arguments_on_cluster` is about the hosts of `ON CLUSTER`,
# `06186_create_table_as_table_function_with_named_collection_stores_evaluated_arguments` about a named collection.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
data_file="${CLICKHOUSE_USER_FILES_UNIQUE}/data.csv"
echo "canary" > "${data_file}"

user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS attached; DROP TABLE IF EXISTS with_headers"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

# The user may use the URL source and nothing else.
$CLICKHOUSE_CLIENT -q "
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT READ, WRITE ON URL TO ${user};
"

# For the user the expression is an HTTP URL, for anybody else it is the file.
url="if(currentUser() = '${user}', 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', 'file://${data_file}')"

# The expression depends on the user, which `allow_nondeterministic_engine_arguments` has to allow. The value is what
# the definition keeps, so it is not evaluated again when the table is loaded.
allow="--allow_nondeterministic_engine_arguments 1"

# The engine, whether the definition still has the expression of the URL, and whether it still has the expression of a header.
function describe()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name, engine, position(create_table_query, 'currentUser') > 0, position(create_table_query, 'concat') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

function reattach()
{
    $CLICKHOUSE_CLIENT -q "DETACH TABLE $1; ATTACH TABLE $1"
}

echo "--- the file is not available to the user"
$CLICKHOUSE_CLIENT --user "${user}" -q "CREATE TABLE direct AS url('file://${data_file}', 'CSV', 'x String')" 2>&1 | grep -o -m1 "ACCESS_DENIED" | head -n1

echo "--- the definition keeps the URL of the query after the table is attached again"
$CLICKHOUSE_CLIENT --user "${user}" ${allow} -q "CREATE TABLE attached AS url(${url}, 'CSV', 'x String')"
describe attached
reattach attached
describe attached

echo "--- so does a list of headers"
$CLICKHOUSE_CLIENT --user "${user}" ${allow} -q "CREATE TABLE with_headers AS url(${url}, 'CSV', 'x String', headers(concat('X-', 'Test') = concat('a', 'b')))"
describe with_headers
reattach with_headers
describe with_headers

echo "--- the tables read what the user may read"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM attached UNION ALL SELECT * FROM with_headers"

$CLICKHOUSE_CLIENT -q "DROP TABLE attached; DROP TABLE with_headers"
