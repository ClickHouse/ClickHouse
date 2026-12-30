#!/usr/bin/env bash
# Tags: no-replicated-database
# no-replicated-database: `CREATE NAMED COLLECTION` is not replicated, so the other replicas do not have the collection.

# `CREATE TABLE ... AS url(collection, url = ...)` checks the access to the source for the value of the argument
# at the time of the query, and the definition has to keep this value, not the expression.
# `06171_create_table_as_table_function_stores_evaluated_arguments` has the details. This is the same for an
# argument that is given by name, next to a named collection.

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
    # The table holds its named collection, so its drop is neither ignored nor fuzzed.
    $CLICKHOUSE_CLIENT -q "SET ast_fuzzer_any_query = 0, ignore_drop_queries_probability = 0; DROP TABLE IF EXISTS named"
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
"

# For the user the expression is an HTTP URL, for anybody else it is the file.
url="if(currentUser() = '${user}', 'http://127.0.0.1:${CLICKHOUSE_PORT_HTTP}/?query=SELECT+1', 'file://${data_file}')"

# The expression depends on the user, which `allow_nondeterministic_engine_arguments` has to allow. The value is what
# the definition keeps, so it is not evaluated again when the table is loaded.
allow="--allow_nondeterministic_engine_arguments 1"

# The engine, whether the definition has the URL of the user, and whether it still has an expression.
function describe()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT name, engine, position(create_table_query, 'http://127.0.0.1') > 0, position(create_table_query, 'currentUser') > 0
        FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

echo "--- the definition keeps the URL of the query after the table is attached again"
$CLICKHOUSE_CLIENT --user "${user}" ${allow} -q "CREATE TABLE named AS url(${collection}, url = ${url})"
describe named
$CLICKHOUSE_CLIENT -q "DETACH TABLE named; ATTACH TABLE named"
describe named

echo "--- the table reads what the user may read"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM named"

$CLICKHOUSE_CLIENT -q "DROP TABLE named"
