#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag no-replicated-database: a named collection belongs to one server, and `ON CLUSTER` is not allowed for a table of a `Replicated` database.

# The access of the user to a local target of `CREATE TABLE ... AS remote(...)` is checked for the values that
# the arguments have when the query is submitted. The definition has to keep these values: the hosts of
# `ON CLUSTER` evaluate it again, and so does every load of the table, with nobody's grants to check.
# An expression that is left in the definition could name another target there.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="u_${CLICKHOUSE_DATABASE}"
secret_database="${CLICKHOUSE_DATABASE}_secret"
collection="nc_${CLICKHOUSE_DATABASE}"
tables="positional_on_cluster collection collection_on_cluster collection_key collection_other"

function cleanup()
{
    for table in ${tables} leak t
    do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table}"
    done
    $CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${collection}"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${secret_database}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${secret_database};
    CREATE TABLE ${secret_database}.t (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO ${secret_database}.t VALUES ('canary');
    CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY s;
    INSERT INTO t VALUES ('mine');

    CREATE NAMED COLLECTION ${collection} AS addresses_expr = '127.0.0.1', table = 't';

    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT CREATE TABLE, SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
    GRANT CREATE TEMPORARY TABLE, REMOTE, CLUSTER ON *.* TO ${user};
    GRANT NAMED COLLECTION ON ${collection} TO ${user};
"
# `ON CLUSTER` and an override of the table or of the addresses require the grant to see the collection.
$CLICKHOUSE_CLIENT -q "GRANT SHOW NAMED COLLECTIONS SECRETS ON ${collection} TO ${user}"

# Prints the name of the error, or the output of the query.
# Some expressions below depend on the user, which `allow_nondeterministic_engine_arguments` has to allow. The value is
# what the definition keeps, so it is not evaluated again when the table is loaded.
function as_user()
{
    local output
    # The test computes the arguments of `remote` from `currentUser`, which is rejected by default.
    output=$($CLICKHOUSE_CLIENT --user "${user}" --allow_nondeterministic_engine_arguments 1 --distributed_ddl_output_mode=none -q "$1" 2>&1)
    if [[ "${output}" == *"Exception"* ]]
    then
        echo "${output}" | grep -o -m1 -E "ACCESS_DENIED" | head -n1
    elif [[ -n "${output}" ]]
    then
        echo "${output}"
    fi
}

# The database that the user may use when the user evaluates it, and the other one for everybody else,
# such as a host of `ON CLUSTER` or the server that loads the table.
own_for_user="if(currentUser() = '${user}', '${CLICKHOUSE_DATABASE}', '${secret_database}')"
secret_for_user="if(currentUser() = '${user}', '${secret_database}', '${CLICKHOUSE_DATABASE}')"

echo "--- the value for the user is the one that is checked"
as_user "CREATE TABLE leak (s String) AS remote(${collection}, database = ${secret_for_user})"
as_user "CREATE TABLE leak ON CLUSTER test_shard_localhost (s String) AS remote(${collection}, database = ${secret_for_user})"
as_user "CREATE TABLE leak ON CLUSTER test_shard_localhost (s String) AS remote('127.0.0.1', ${secret_for_user}, 't')"

echo "--- tables of the user"
as_user "CREATE TABLE positional_on_cluster ON CLUSTER test_shard_localhost (s String) AS remote('127.0.0.1', ${own_for_user}, 't')"
as_user "CREATE TABLE collection (s String) AS remote(${collection}, database = ${own_for_user})"
as_user "CREATE TABLE collection_on_cluster ON CLUSTER test_shard_localhost (s String) AS remote(${collection}, database = ${own_for_user})"
as_user "CREATE TABLE collection_key (s String) AS remote(${collection}, concat('data', 'base') = ${own_for_user})"
as_user "CREATE TABLE collection_other (s String) AS remote(${collection}, database = '${CLICKHOUSE_DATABASE}', table = concat('', 't'), addresses_expr = concat('127.0.0.', '1'))"

echo "--- the definitions keep the values"
$CLICKHOUSE_CLIENT -q "
    SELECT name, extract(create_table_query, 'AS remote.*') FROM system.tables
    WHERE database = currentDatabase() AND name != 't' ORDER BY name FORMAT TSVRaw
" | sed "s/${CLICKHOUSE_DATABASE}/db/g"

echo "--- and name the same target when the tables are loaded again"
for table in ${tables}
do
    $CLICKHOUSE_CLIENT -q "DETACH TABLE ${table}; ATTACH TABLE ${table}"
    $CLICKHOUSE_CLIENT -q "SELECT * FROM ${table}"
done
