#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# no-fasttest: depends on libpqxx (the PostgreSQL table engines), which is not built in fast test.
# no-replicated-database: in a `Replicated` database the `CREATE` runs from the DDL queue without the user,
# so the check asserted here does not apply there. See https://github.com/ClickHouse/ClickHouse/issues/111561
# The arguments of the `MaterializedPostgreSQL` table engine are expressions of the user who creates the table.
# They are evaluated, and the named collection is authorized, with the access rights of that user: a scalar
# subquery in an argument requires the grant on the tables it reads, and a named collection requires the
# `NAMED COLLECTION` grant. Both are refused before anything connects to PostgreSQL, so no server is needed.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The arguments below are subqueries, which a new definition may only have with this setting.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_nondeterministic_engine_arguments 1"

user="user_06185_${CLICKHOUSE_DATABASE}"
user_client="$CLICKHOUSE_CLIENT --user $user --password password --enable_materialized_postgresql_table 1"
db="${CLICKHOUSE_DATABASE}"
collection="nc_06185_${CLICKHOUSE_DATABASE}"

# Prints the error code of a query, or OK.
function result()
{
    local out
    if out=$($user_client --send_logs_level=none "$@" 2>&1); then
        echo "OK"
    else
        echo "$out" | grep -oE '\(([A-Z_]+)\)' | head -n1
    fi
}

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $user;
    DROP NAMED COLLECTION IF EXISTS $collection;
    CREATE USER $user IDENTIFIED WITH plaintext_password BY 'password';
    CREATE NAMED COLLECTION $collection AS
        host = '127.0.0.1', port = 1, database = 'db', table = 't', user = 'u', password = 'p';

    CREATE TABLE secret (address String) ENGINE = MergeTree ORDER BY address;
    INSERT INTO secret VALUES ('127.0.0.1:1');

    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.pg_args TO $user;
    GRANT CREATE TABLE, DROP TABLE, SHOW TABLES ON $db.pg_collection TO $user;
    GRANT TABLE ENGINE ON MaterializedPostgreSQL TO $user;
"

echo "--- the user has no grant on the table used in the arguments"
result -q "CREATE TABLE $db.pg_args (id UInt64) ENGINE = MaterializedPostgreSQL((SELECT any(address) FROM $db.secret), 'db', 't', 'u', 'p') ORDER BY id"

echo "--- the user has no grant on the named collection"
result -q "CREATE TABLE $db.pg_collection (id UInt64) ENGINE = MaterializedPostgreSQL($collection) ORDER BY id"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name LIKE 'pg_%'"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP TABLE IF EXISTS pg_args SYNC;
    DROP TABLE IF EXISTS pg_collection SYNC;
    DROP USER $user;
    DROP NAMED COLLECTION $collection;
"
