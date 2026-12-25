#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest
# no-fasttest: the MySQL integration is not available in the fast test build.

# The queries of a MySQL, PostgreSQL or ODBC dictionary source are sent to the database with the credentials of the source,
# which can come from a named collection that the author of the dictionary has no grant for: the dictionary is loaded
# with the global context. So a dictionary created by `CREATE DICTIONARY` sends only `SELECT`, and `CREATE DICTIONARY`
# requires `NAMED COLLECTION` on the collection of its source. The checks of the load query are in
# `05872_dictionary_external_source_queries_syntax`.

# The MySQL source connects to this server, and a failed self-connect attempt is reported at Warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=error

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="${CLICKHOUSE_TEST_UNIQUE_NAME}_user"
backend_user="${CLICKHOUSE_TEST_UNIQUE_NAME}_backend"
nc="${CLICKHOUSE_TEST_UNIQUE_NAME}_nc"
# A query `ON CLUSTER` another cluster than the one of a `Replicated` database is replicated by the database with the clause,
# and its execution then fails with `ON CLUSTER is not allowed for Replicated database`. The test database is `Replicated`
# in the `DBReplicated` runs, so the dictionaries created `ON CLUSTER` are in a separate `Atomic` database.
atomic_db="${CLICKHOUSE_DATABASE}_atomic"

function cleanup()
{
    $CLICKHOUSE_CLIENT --multiquery --query "
        DROP DICTIONARY IF EXISTS dict_invalidate;
        DROP DICTIONARY IF EXISTS dict_update;
        DROP DICTIONARY IF EXISTS dict_nc;
        DROP DICTIONARY IF EXISTS dict_keys;
        DROP DICTIONARY IF EXISTS dict_hidden;
        DROP USER IF EXISTS $user;
        DROP USER IF EXISTS $backend_user;
        DROP NAMED COLLECTION IF EXISTS $nc;
        DROP NAMED COLLECTION IF EXISTS ${nc}_query;
        DROP NAMED COLLECTION IF EXISTS ${nc}_backslash;
        DROP NAMED COLLECTION IF EXISTS ${nc}_syntax;
        DROP DATABASE IF EXISTS ${atomic_db} SYNC;"
}
trap cleanup EXIT
cleanup

echo '--- A non-SELECT invalidate query is not sent'
# The source connects to this server over the MySQL protocol as a user that can create tables, so the canary table
# would be created if the invalidate query were sent. The invalidate query runs when the lifetime expires: the failed
# check is logged by the loader, and the dictionary is updated anyway.
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE USER $backend_user IDENTIFIED WITH plaintext_password BY 'p';
    GRANT SELECT, CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $backend_user;
    CREATE TABLE src (id UInt64, value String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO src VALUES (1, 'a');
    CREATE DICTIONARY dict_invalidate (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(HOST '127.0.0.1' PORT ${CLICKHOUSE_PORT_MYSQL} USER '$backend_user' PASSWORD 'p' DB '${CLICKHOUSE_DATABASE}' TABLE 'src'
            INVALIDATE_QUERY 'CREATE TABLE ${CLICKHOUSE_DATABASE}.canary (x UInt8) ENGINE = Memory'))
        LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 1);
    SELECT dictGet(dict_invalidate, 'value', toUInt64(1));"

# The loader checks the dictionaries every few seconds.
rejected=0
while [ "$rejected" != "1" ] && [ $SECONDS -lt 120 ]; do
    rejected=$($CLICKHOUSE_CLIENT --multiquery --query "
        SYSTEM FLUSH LOGS text_log;
        SELECT count() > 0 FROM system.text_log
        WHERE event_date >= yesterday()
            AND event_time >= now() - INTERVAL 10 MINUTE
            AND message LIKE '%Could not check if dictionary%${CLICKHOUSE_DATABASE}.dict_invalidate%Only SELECT query can be used as a dictionary invalidate query%'")
    [ "$rejected" = "1" ] || sleep 0.5
done
echo "rejected: $rejected"
$CLICKHOUSE_CLIENT --query "SELECT count() FROM system.tables WHERE database = currentDatabase() AND name = 'canary'"

echo '--- A non-SELECT update query is not sent'
# The update query is composed from `update_field` as written, and only an update after the first load sends it: the first load
# sends the load query. MySQL executes the content of a `/*! ... */` comment, so the update query would run the statement in it.
# The update is rejected, and the dictionary keeps the previous version.
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE TABLE src_update (id UInt64, value String, updated DateTime) ENGINE = MergeTree ORDER BY id;
    INSERT INTO src_update VALUES (1, 'a', now());
    CREATE DICTIONARY dict_update (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(HOST '127.0.0.1' PORT ${CLICKHOUSE_PORT_MYSQL} USER '$backend_user' PASSWORD 'p' DB '${CLICKHOUSE_DATABASE}' TABLE 'src_update'
            UPDATE_FIELD 'updated /*! ; CREATE TABLE ${CLICKHOUSE_DATABASE}.canary_update (x UInt8) ENGINE = Memory */'))
        LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 1);
    SELECT dictGet(dict_update, 'value', toUInt64(1));"

rejected=0
deadline=$((SECONDS + 120))
while [ "$rejected" != "1" ] && [ $SECONDS -lt $deadline ]; do
    rejected=$($CLICKHOUSE_CLIENT --query "
        SELECT count() > 0 FROM system.dictionaries
        WHERE database = currentDatabase() AND name = 'dict_update'
            AND last_exception LIKE '%Update query for MySQL dictionary%cannot contain comments%'")
    [ "$rejected" = "1" ] || sleep 0.5
done
echo "rejected: $rejected"
$CLICKHOUSE_CLIENT --query "SELECT dictGet(dict_update, 'value', toUInt64(1))"

echo '--- Lookups with any key are sent'
# The lookups of a `direct` layout add the keys to the checked load query, escaped in the style of MySQL: a quote or a backslash
# in a key is not a part of the query for the database.
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE TABLE src_keys (k String, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO src_keys VALUES ('O''Brien', 'quote'), ('a\\\\b', 'backslash');
    CREATE DICTIONARY dict_keys (k String, v String) PRIMARY KEY k
        SOURCE(MYSQL(HOST '127.0.0.1' PORT ${CLICKHOUSE_PORT_MYSQL} USER '$backend_user' PASSWORD 'p' DB '${CLICKHOUSE_DATABASE}' TABLE 'src_keys'))
        LAYOUT(COMPLEX_KEY_DIRECT());
    SELECT dictGet(dict_keys, 'v', tuple('O''Brien')), dictGet(dict_keys, 'v', tuple('a\\\\b'));
    DROP DICTIONARY dict_keys;"

echo '--- The queries held by a named collection are checked'
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE NAMED COLLECTION ${nc}_query AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd', query = 'DROP TABLE t';
    CREATE DICTIONARY dict_nc (id UInt64, value String) PRIMARY KEY id
        SOURCE(MYSQL(NAME ${nc}_query)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);"
$CLICKHOUSE_CLIENT --query "SYSTEM RELOAD DICTIONARY dict_nc" 2>&1 | grep -q "Only SELECT query can be used as a dictionary source" && echo 1 || echo 0
$CLICKHOUSE_CLIENT --query "DROP DICTIONARY dict_nc"

echo '--- A named collection requires the privilege NAMED COLLECTION'
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE NAMED COLLECTION $nc AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd';
    CREATE USER $user;
    CREATE DATABASE ${atomic_db} ENGINE = Atomic;
    GRANT CREATE DICTIONARY, DROP DICTIONARY ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY ON ${atomic_db}.* TO $user;
    GRANT CLUSTER ON *.* TO $user;"

# Prints whether the `CREATE` was denied for the named collection, and whether the dictionary exists.
function create_as_user()
{
    local on_cluster="$1"
    local name="$2"
    local statement="${3:-CREATE DICTIONARY}"
    local db="$CLICKHOUSE_DATABASE"
    [ -n "$on_cluster" ] && db="$atomic_db"
    $CLICKHOUSE_CLIENT --user "$user" --distributed_ddl_output_mode=none --query "
        ${statement} ${db}.dict_nc ${on_cluster} (id UInt64, value String) PRIMARY KEY id
            SOURCE(MYSQL(NAME ${name} TABLE 't')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1)" 2>&1 \
        | grep -qE "necessary to have the grant NAMED COLLECTION ON \`?${nc}\`?\." && echo 1 || echo 0
    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT count() FROM system.tables WHERE database = '${db}' AND name = 'dict_nc';
        DROP DICTIONARY IF EXISTS ${db}.dict_nc;"
}

echo 'Without the grant: denied, not created'
create_as_user "" "$nc"
echo 'Without the grant, ON CLUSTER: denied, not created'
create_as_user "ON CLUSTER test_shard_localhost" "$nc"
echo 'Without the grant, the name is an expression: denied, not created'
create_as_user "" "concat('$nc', '')"
echo 'Without the grant, CREATE OR REPLACE: denied, not created'
create_as_user "" "$nc" "CREATE OR REPLACE DICTIONARY"
$CLICKHOUSE_CLIENT --query "GRANT NAMED COLLECTION ON $nc TO $user"
echo '--- The name of the collection cannot refer to other values of the definition'
# The source reads the name from the dictionary configuration, which expands `${...}`: `${dictionary.comment}` would be
# the collection named by the comment, while the grant is checked on the literal name.
$CLICKHOUSE_CLIENT --query "GRANT NAMED COLLECTION ON \`\${dictionary.comment}\` TO $user"
for on_cluster in "" "ON CLUSTER test_shard_localhost"; do
    db="$CLICKHOUSE_DATABASE"
    [ -n "$on_cluster" ] && db="$atomic_db"
    # shellcheck disable=SC2016  # The pattern is the literal `${`.
    $CLICKHOUSE_CLIENT --user "$user" --distributed_ddl_output_mode=none --query "
        CREATE DICTIONARY ${db}.dict_nc ${on_cluster} (id UInt64, value String) PRIMARY KEY id
            SOURCE(MYSQL(NAME '\${dictionary.comment}')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1)
            COMMENT '$nc'" 2>&1 \
        | grep -qF 'cannot contain `${`' && echo 1 || echo 0
    $CLICKHOUSE_CLIENT --multiquery --query "
        SELECT count() FROM system.tables WHERE database = '${db}' AND name = 'dict_nc';
        DROP DICTIONARY IF EXISTS ${db}.dict_nc;"
done
echo 'With the grant: created'
create_as_user "" "$nc"
echo 'With the grant, ON CLUSTER: created'
create_as_user "ON CLUSTER test_shard_localhost" "$nc"
# An `EXPRESSION` adds SQL to the queries of the source, which the hosts check against the stored `db` of the collection.
echo 'With the grant, ON CLUSTER, only an EXPRESSION over the collection: created'
$CLICKHOUSE_CLIENT --user "$user" --distributed_ddl_output_mode=none --query "
    CREATE DICTIONARY ${atomic_db}.dict_nc ON CLUSTER test_shard_localhost (id UInt64, value String EXPRESSION 'v') PRIMARY KEY id
        SOURCE(MYSQL(NAME $nc)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1)" 2>/dev/null || true
$CLICKHOUSE_CLIENT --multiquery --query "
    SELECT count() FROM system.tables WHERE database = '${atomic_db}' AND name = 'dict_nc';
    DROP DICTIONARY IF EXISTS ${atomic_db}.dict_nc;"
# A setting of a `clickhouse` source adds SQL as well (`select`, `filter`, ...).
echo 'With the grant, ON CLUSTER, only a setting of a clickhouse source over the collection: created'
$CLICKHOUSE_CLIENT --user "$user" --distributed_ddl_output_mode=none --query "
    CREATE DICTIONARY ${atomic_db}.dict_nc ON CLUSTER test_shard_localhost (id UInt64, value String) PRIMARY KEY id
        SOURCE(CLICKHOUSE(NAME $nc)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1, max_threads = 1)" 2>/dev/null || true
$CLICKHOUSE_CLIENT --multiquery --query "
    SELECT count() FROM system.tables WHERE database = '${atomic_db}' AND name = 'dict_nc';
    DROP DICTIONARY IF EXISTS ${atomic_db}.dict_nc;"

echo '--- The errors do not show a query held by a named collection'
# The values of a named collection are hidden from a user without `SHOW NAMED COLLECTIONS SECRETS`, who can still use it,
# and the error of the check of its query reaches the caller of `dictGet`.
$CLICKHOUSE_CLIENT --multiquery --query "
    CREATE NAMED COLLECTION ${nc}_backslash AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd',
        query = 'SELECT id, value FROM t WHERE k = ''hidden_value\\\\\\\\x''';
    CREATE NAMED COLLECTION ${nc}_syntax AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd',
        query = 'SELECT id, value FROM t WHERE k = 1 FOR UPDATE hidden_value';
    GRANT NAMED COLLECTION ON ${nc}_backslash TO $user;
    GRANT NAMED COLLECTION ON ${nc}_syntax TO $user;
    GRANT dictGet ON ${CLICKHOUSE_DATABASE}.* TO $user;"
for case in "backslash INCORRECT_QUERY" "syntax SYNTAX_ERROR"; do
    read -r name error <<< "$case"
    $CLICKHOUSE_CLIENT --user "$user" --query "
        CREATE DICTIONARY ${CLICKHOUSE_DATABASE}.dict_hidden (id UInt64, value String) PRIMARY KEY id
            SOURCE(MYSQL(NAME ${nc}_${name})) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1)"
    output=$($CLICKHOUSE_CLIENT --user "$user" --query "SELECT dictGet(${CLICKHOUSE_DATABASE}.dict_hidden, 'value', toUInt64(1))" 2>&1)
    echo "$name: rejected $(grep -qF "($error)" <<< "$output" && echo 1 || echo 0), shown $(grep -qF 'hidden_value' <<< "$output" && echo 1 || echo 0)"
    # The error is kept in `system.dictionaries`, which a user can read without the privileges of the collection.
    $CLICKHOUSE_CLIENT --query "
        SELECT 'last_exception: rejected ' || toString(last_exception != '') || ', shown ' || toString(position(last_exception, 'hidden_value') > 0)
        FROM system.dictionaries WHERE database = currentDatabase() AND name = 'dict_hidden'"
    $CLICKHOUSE_CLIENT --query "DROP DICTIONARY ${CLICKHOUSE_DATABASE}.dict_hidden"
done
