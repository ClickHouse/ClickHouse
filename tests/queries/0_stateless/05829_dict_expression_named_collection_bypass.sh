#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: named collections are server-global, and `DETACH DICTIONARY` is not allowed in a `Replicated` database.

# An attribute `EXPRESSION` (and the source `WHERE` / `QUERY` / `UPDATE_FIELD` / `INVALIDATE_QUERY`) is raw SQL executed on the dictionary source.
# When the source resolves a named collection that confines the data with a `NOT OVERRIDABLE` `table` / `database`,
# such raw SQL must not be allowed to read outside the confined scope, otherwise it bypasses the lock.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

nc_locked="${CLICKHOUSE_TEST_UNIQUE_NAME}_locked"
nc_open="${CLICKHOUSE_TEST_UNIQUE_NAME}_open"
nc_query="${CLICKHOUSE_TEST_UNIQUE_NAME}_query"
user="${CLICKHOUSE_TEST_UNIQUE_NAME}_user"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        SET ignore_drop_queries_probability = 0;
        DROP DICTIONARY IF EXISTS dict_base;
        DROP DICTIONARY IF EXISTS dict_leak;
        DROP DICTIONARY IF EXISTS dict_leak_where;
        DROP DICTIONARY IF EXISTS dict_leak_update_field;
        DROP DICTIONARY IF EXISTS dict_leak_invalidate;
        DROP DICTIONARY IF EXISTS dict_open_expr;
        DROP DICTIONARY IF EXISTS dict_fresh_after_lock;
        DROP DICTIONARY IF EXISTS dict_query_expr;
        DROP DICTIONARY IF EXISTS dict_query_invalidate;
        DROP TABLE IF EXISTS safe_table;
        DROP TABLE IF EXISTS secret_table;
        DROP USER IF EXISTS $user;
        DROP NAMED COLLECTION IF EXISTS $nc_locked;
        DROP NAMED COLLECTION IF EXISTS $nc_open;
        DROP NAMED COLLECTION IF EXISTS $nc_query;
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE safe_table (id UInt64, value UInt64) ENGINE = Memory;
    CREATE TABLE secret_table (id UInt64, value UInt64) ENGINE = Memory;
    INSERT INTO safe_table VALUES (1, 100);
    INSERT INTO secret_table VALUES (1, 999);

    CREATE NAMED COLLECTION $nc_locked AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}', table = 'safe_table' NOT OVERRIDABLE;
    CREATE NAMED COLLECTION $nc_open AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}', table = 'safe_table';
    CREATE NAMED COLLECTION $nc_query AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}',
        query = 'SELECT id, value FROM ${CLICKHOUSE_DATABASE}.safe_table' NOT OVERRIDABLE;

    CREATE USER $user;
    GRANT SOURCES ON *.* TO $user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT NAMED COLLECTION ON $nc_locked TO $user;
    GRANT NAMED COLLECTION ON $nc_open TO $user;
    GRANT NAMED COLLECTION ON $nc_query TO $user;
"

echo 'A confined dictionary reads only the locked table'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_base (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_locked)) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_base', 'value', toUInt64(1));
"

secret="(SELECT value FROM ${CLICKHOUSE_DATABASE}.secret_table LIMIT 1)"

echo 'An attribute EXPRESSION that reads another table is rejected under the lock'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_leak
        (id UInt64, value UInt64 EXPRESSION '$secret')
    PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc_locked)) LAYOUT(FLAT()) LIFETIME(0); -- { serverError BAD_ARGUMENTS }
"

echo 'A source WHERE subquery is rejected under the lock'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_leak_where (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_locked WHERE 'id = $secret')) LAYOUT(FLAT()) LIFETIME(0); -- { serverError BAD_ARGUMENTS }
"

echo 'A source UPDATE_FIELD subquery is rejected under the lock'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_leak_update_field (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_locked UPDATE_FIELD 'id = $secret OR id')) LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 2); -- { serverError BAD_ARGUMENTS }
"

echo 'A source INVALIDATE_QUERY is rejected under the lock'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_leak_invalidate (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_locked INVALIDATE_QUERY 'SELECT value FROM ${CLICKHOUSE_DATABASE}.secret_table'))
    LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 2); -- { serverError BAD_ARGUMENTS }
"

echo 'The same EXPRESSION is allowed when the collection does not lock the confining keys'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_open_expr
        (id UInt64, value UInt64 EXPRESSION '$secret')
    PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc_open)) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_open_expr', 'value', toUInt64(1));
"

# Locking a confining key later must not break replaying the stored metadata (`ATTACH`, `RESTORE`, server startup),
# but it must revoke the raw SQL of a dictionary created before the lock: the source refuses to load it.
echo 'Locking the collection later keeps the dictionary attachable, but its raw SQL no longer loads'
${CLICKHOUSE_CLIENT} --multiquery --query "
    ALTER NAMED COLLECTION $nc_open SET table = 'safe_table' NOT OVERRIDABLE;
    DETACH DICTIONARY dict_open_expr;
    ATTACH DICTIONARY dict_open_expr;
    SELECT dictGet('dict_open_expr', 'value', toUInt64(1)); -- { serverError BAD_ARGUMENTS }
"

echo 'The same fresh definition is rejected after the collection is locked'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_fresh_after_lock
        (id UInt64, value UInt64 EXPRESSION '$secret')
    PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc_open)) LAYOUT(FLAT()) LIFETIME(0); -- { serverError BAD_ARGUMENTS }
"

# A locked custom `query` fixes the rows by itself, and `ExternalQueryBuilder` ignores the structure expressions
# when a custom query is set, so an `EXPRESSION` is dead configuration there, not executable raw SQL.
echo 'An EXPRESSION is allowed under a locked custom query, which ignores it'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_query_expr
        (id UInt64, value UInt64 EXPRESSION '$secret')
    PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc_query)) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_query_expr', 'value', toUInt64(1));
"

echo 'A source INVALIDATE_QUERY is rejected under a locked custom query'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_query_invalidate (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_query INVALIDATE_QUERY 'SELECT value FROM ${CLICKHOUSE_DATABASE}.secret_table'))
    LAYOUT(FLAT()) LIFETIME(MIN 1 MAX 2); -- { serverError BAD_ARGUMENTS }
"
