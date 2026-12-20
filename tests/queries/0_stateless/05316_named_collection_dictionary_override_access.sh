#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: requires the MySQL engine omitted from the fast build.
# Tag no-replicated-database: named collections are server-global, and `DETACH TABLE` is not allowed in a `Replicated` database.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

nc="${CLICKHOUSE_TEST_UNIQUE_NAME}_dict"
nc_locked="${CLICKHOUSE_TEST_UNIQUE_NAME}_locked"
nc_load="${CLICKHOUSE_TEST_UNIQUE_NAME}_load"
nc_mysql="${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql"
nc_url="${CLICKHOUSE_TEST_UNIQUE_NAME}_url"
nc_conn="${CLICKHOUSE_TEST_UNIQUE_NAME}_conn"
nc_overridable="${CLICKHOUSE_TEST_UNIQUE_NAME}_overridable"
nc_query="${CLICKHOUSE_TEST_UNIQUE_NAME}_query"
nc_mysql_dict="${CLICKHOUSE_TEST_UNIQUE_NAME}_mysql_dict"
nc_pg_dict="${CLICKHOUSE_TEST_UNIQUE_NAME}_pg_dict"
user="${CLICKHOUSE_TEST_UNIQUE_NAME}_user"

function cleanup()
{
    # A client killed inside attach_is_rejected leaves its table detached permanently, which DROP TABLE does not see.
    for table in $(${CLICKHOUSE_CLIENT} --query "SELECT table FROM system.detached_tables
        WHERE database = currentDatabase() AND table IN ('table_settings_override', 'table_alias_override')"); do
        ${CLICKHOUSE_CLIENT} --multiquery --query "
            SET ast_fuzzer_any_query = 0;
            ALTER NAMED COLLECTION IF EXISTS $nc_mysql SET connection_pool_size = 2 OVERRIDABLE;
            ALTER NAMED COLLECTION IF EXISTS $nc_url SET http_method = 'POST' OVERRIDABLE;
            ATTACH TABLE $table;
        "
    done
    # Neither ignore nor fuzz these drops: each object must be gone before the named collection it references.
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        SET ast_fuzzer_any_query = 0, ignore_drop_queries_probability = 0;
        DROP DICTIONARY IF EXISTS dict_override;
        DROP DICTIONARY IF EXISTS dict_add_key;
        DROP DICTIONARY IF EXISTS dict_alias;
        DROP DICTIONARY IF EXISTS dict_locked;
        DROP DICTIONARY IF EXISTS dict_load;
        DROP DICTIONARY IF EXISTS dict_sql;
        DROP DICTIONARY IF EXISTS dict_conn;
        DROP DICTIONARY IF EXISTS dict_overridable;
        DROP DICTIONARY IF EXISTS dict_query;
        DROP DICTIONARY IF EXISTS dict_update_lag;
        DROP DICTIONARY IF EXISTS dict_mysql_settings;
        DROP DICTIONARY IF EXISTS dict_lazy;
        DROP DICTIONARY IF EXISTS dict_where;
        DROP TABLE IF EXISTS table_settings_override;
        DROP TABLE IF EXISTS table_alias_override;
        DROP TABLE IF EXISTS dict_source_a;
        DROP TABLE IF EXISTS dict_source_b;
        DROP USER IF EXISTS $user;
        DROP NAMED COLLECTION IF EXISTS $nc;
        DROP NAMED COLLECTION IF EXISTS $nc_locked;
        DROP NAMED COLLECTION IF EXISTS $nc_load;
        DROP NAMED COLLECTION IF EXISTS $nc_mysql;
        DROP NAMED COLLECTION IF EXISTS $nc_url;
        DROP NAMED COLLECTION IF EXISTS $nc_conn;
        DROP NAMED COLLECTION IF EXISTS $nc_overridable;
        DROP NAMED COLLECTION IF EXISTS $nc_query;
        DROP NAMED COLLECTION IF EXISTS $nc_mysql_dict;
        DROP NAMED COLLECTION IF EXISTS $nc_pg_dict;
    "
    for collection in $(${CLICKHOUSE_CLIENT} --query "SELECT name FROM system.named_collections WHERE name LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\\_key\\_%'"); do
        ${CLICKHOUSE_CLIENT} --multiquery --query "
            SET ast_fuzzer_any_query = 0, ignore_drop_queries_probability = 0;
            DROP NAMED COLLECTION IF EXISTS $collection;"
    done
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE TABLE dict_source_a (id UInt64, value UInt64) ENGINE = Memory;
    CREATE TABLE dict_source_b (id UInt64, value UInt64) ENGINE = Memory;
    INSERT INTO dict_source_a VALUES (1, 100);
    INSERT INTO dict_source_b VALUES (1, 200);

    CREATE NAMED COLLECTION $nc AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}', table = 'dict_source_a';
    CREATE NAMED COLLECTION $nc_locked AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}', table = 'dict_source_a' NOT OVERRIDABLE;
    CREATE NAMED COLLECTION $nc_load AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}', table = 'dict_source_a';
    CREATE NAMED COLLECTION $nc_conn AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '';
    CREATE NAMED COLLECTION $nc_overridable AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        db = '${CLICKHOUSE_DATABASE}' OVERRIDABLE, table = 'dict_source_a' OVERRIDABLE;
    CREATE NAMED COLLECTION $nc_query AS
        host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, user = 'default', password = '',
        query = 'SELECT id, value FROM ${CLICKHOUSE_DATABASE}.dict_source_a';
    CREATE NAMED COLLECTION $nc_mysql_dict AS
        host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd', table = 't';
    CREATE NAMED COLLECTION $nc_pg_dict AS
        host = '127.0.0.1', port = 1, user = 'u', password = 'p', db = 'd', table = 't';

    CREATE USER $user;
    GRANT SOURCES ON *.* TO $user;
    GRANT CREATE DICTIONARY, DROP DICTIONARY, dictGet ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT NAMED COLLECTION ON $nc TO $user;
    GRANT NAMED COLLECTION ON $nc_locked TO $user;
    GRANT NAMED COLLECTION ON $nc_conn TO $user;
    GRANT NAMED COLLECTION ON $nc_overridable TO $user;
    GRANT NAMED COLLECTION ON $nc_query TO $user;
    GRANT NAMED COLLECTION ON $nc_mysql_dict TO $user;
    GRANT NAMED COLLECTION ON $nc_pg_dict TO $user;
"

echo 'Overriding a stored key in a dictionary source requires the secrets privilege'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_override (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc TABLE 'dict_source_b')) LAYOUT(FLAT()) LIFETIME(0); -- { serverError ACCESS_DENIED }
    CREATE DICTIONARY dict_alias (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc DATABASE '${CLICKHOUSE_DATABASE}' TABLE 'dict_source_a')) LAYOUT(FLAT()) LIFETIME(0); -- { serverError ACCESS_DENIED }
"

echo 'Adding SQL to a source over a collection that stores which data to read requires the secrets privilege'
# The user cannot read the other table himself, and the source would read it with the stored credentials.
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "SELECT * FROM dict_source_b; -- { serverError ACCESS_DENIED }"
# Fails the test unless the statement is refused for the missing secrets privilege.
function expect_secrets_required()
{
    local query=$1
    if error=$(${CLICKHOUSE_CLIENT} --user "$user" --query "$query" 2>&1); then
        echo "Expected the secrets privilege to be required: $query"
        exit 1
    fi
    if [[ "$error" != *"SHOW NAMED COLLECTIONS SECRETS ON"* ]]; then
        echo "$error"
        exit 1
    fi
}
while IFS= read -r query; do
    [ -n "$query" ] || continue
    expect_secrets_required "$query"
done <<EOF
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc WHERE 'id = 1')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc WHERE '1 UNION ALL SELECT id + 1, value FROM ${CLICKHOUSE_DATABASE}.dict_source_b')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64 EXPRESSION '(SELECT max(value) FROM ${CLICKHOUSE_DATABASE}.dict_source_b)') PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc)) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc UPDATE_FIELD 'id')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc INVALIDATE_QUERY 'SELECT 1')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc QUERY 'SELECT id, value FROM ${CLICKHOUSE_DATABASE}.dict_source_b')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME $nc)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(select = 'id, (SELECT max(value) FROM ${CLICKHOUSE_DATABASE}.dict_source_b) AS value')
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(MYSQL(NAME $nc_mysql_dict WHERE 'id = 1')) LAYOUT(FLAT()) LIFETIME(0)
CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE(POSTGRESQL(NAME $nc_pg_dict WHERE 'id = 1')) LAYOUT(FLAT()) LIFETIME(0)
EOF
# Each stored key that chooses the data counts on its own, for each source that declares it.
for source_keys in "CLICKHOUSE:db database table query where" "MYSQL:db database table query where" "POSTGRESQL:db database schema table query where"; do
    source=${source_keys%%:*}
    for key in ${source_keys#*:}; do
        collection="${CLICKHOUSE_TEST_UNIQUE_NAME}_key_${source}_${key}"
        ${CLICKHOUSE_CLIENT} --multiquery --query "
            CREATE NAMED COLLECTION $collection AS host = '127.0.0.1', port = 1, user = 'u', password = 'p', \`$key\` = 'x';
            GRANT NAMED COLLECTION ON $collection TO $user;"
        expect_secrets_required "CREATE DICTIONARY dict_sql (id UInt64, value UInt64) PRIMARY KEY id SOURCE($source(NAME $collection INVALIDATE_QUERY 'SELECT 1')) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1)"
    done
done

echo 'SQL needs no secrets privilege when no stored key chooses the data, or when they are OVERRIDABLE'
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_conn (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_conn TABLE 'dict_source_a' DB '${CLICKHOUSE_DATABASE}' WHERE 'id = 1')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_conn', 'value', toUInt64(1));
    CREATE DICTIONARY dict_overridable (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_overridable WHERE 'id = 1')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_overridable', 'value', toUInt64(1));
    -- A stored query is sent instead of the expressions.
    CREATE DICTIONARY dict_query (id UInt64, value UInt64 EXPRESSION 'value + 1') PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_query)) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_query', 'value', toUInt64(1));
    CREATE DICTIONARY dict_update_lag (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc UPDATE_LAG 2)) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_update_lag', 'value', toUInt64(1));
    -- The MySQL source does not apply the settings of the dictionary.
    CREATE DICTIONARY dict_mysql_settings (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(MYSQL(NAME $nc_mysql_dict)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1, max_threads = 1);
    DROP DICTIONARY dict_mysql_settings;
    CREATE DICTIONARY dict_lazy (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc)) LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 1);
    SELECT dictGet('dict_lazy', 'value', toUInt64(1));
"

echo 'With the secrets privilege the override is allowed'
${CLICKHOUSE_CLIENT} --query "GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_override (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc TABLE 'dict_source_b')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_override', 'value', toUInt64(1));
    CREATE DICTIONARY dict_alias (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc DATABASE '${CLICKHOUSE_DATABASE}' TABLE 'dict_source_b')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_alias', 'value', toUInt64(1));
    CREATE DICTIONARY dict_where (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc WHERE '1 UNION ALL SELECT id + 1, value FROM ${CLICKHOUSE_DATABASE}.dict_source_b')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_where', 'value', toUInt64(2));
"

echo 'A NOT OVERRIDABLE key cannot be overridden even with the secrets privilege'
# A separate collection: no stored dictionary overrides a key while it is locked, so a restart can load what the test leaves.
${CLICKHOUSE_CLIENT} --query "GRANT SHOW NAMED COLLECTIONS SECRETS ON $nc_locked TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --multiquery --query "
    CREATE DICTIONARY dict_locked (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_locked TABLE 'dict_source_b')) LAYOUT(FLAT()) LIFETIME(0); -- { serverError BAD_ARGUMENTS }
"

echo 'A dictionary created with an override by a privileged user loads in the background'
${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE DICTIONARY dict_load (id UInt64, value UInt64) PRIMARY KEY id
    SOURCE(CLICKHOUSE(NAME $nc_load TABLE 'dict_source_b')) LAYOUT(FLAT()) LIFETIME(0);
    SELECT dictGet('dict_load', 'value', toUInt64(1));
    SYSTEM RELOAD DICTIONARY dict_load;
    SELECT dictGet('dict_load', 'value', toUInt64(1));
    DETACH DICTIONARY dict_load;
    ATTACH DICTIONARY dict_load;
    SELECT dictGet('dict_load', 'value', toUInt64(1));
"

echo 'A stored table whose override became NOT OVERRIDABLE is rejected when it is attached'
# The fuzzer stays off for all DDL of these tables: a __fuzz_N clone would stay attached while its key is locked.
${CLICKHOUSE_CLIENT} --multiquery --query "
    SET ast_fuzzer_any_query = 0;
    CREATE NAMED COLLECTION $nc_mysql AS
        host = '127.0.0.1', port = 1, user = 'user', password = 'secret', database = 'database', table = 'table',
        connection_pool_size = 2;
    CREATE NAMED COLLECTION $nc_url AS
        url = 'http://127.0.0.1:1/data', format = 'TSV', http_method = 'POST';
    CREATE TABLE table_settings_override (value UInt64) ENGINE = MySQL($nc_mysql) SETTINGS connection_pool_size = 1;
    CREATE TABLE table_alias_override (value UInt64) ENGINE = URL($nc_url, method = 'PUT');
"

# A table that overrides a key which is locked afterwards cannot be attached: the lock is checked on every load.
# The table stays detached permanently while its key is locked, so a server restart never loads it.
function attach_is_rejected()
{
    local table=$1
    local collection=$2
    local key=$3
    local value=$4
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        SET ast_fuzzer_any_query = 0;
        DETACH TABLE $table PERMANENTLY;
        ALTER NAMED COLLECTION $collection SET $key = $value NOT OVERRIDABLE;
    "
    if error=$(${CLICKHOUSE_CLIENT} --multiquery --query "SET ast_fuzzer_any_query = 0; ATTACH TABLE $table" 2>&1); then
        echo "Expected the attach of $table to be rejected"
        exit 1
    fi
    echo "$error" | grep -o "Override not allowed for '$key'" | head -1
    echo "$error" | grep -o 'BAD_ARGUMENTS' | head -1
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        SET ast_fuzzer_any_query = 0;
        ALTER NAMED COLLECTION $collection SET $key = $value OVERRIDABLE;
        ATTACH TABLE $table;
    "
}

attach_is_rejected table_settings_override "$nc_mysql" connection_pool_size 2
attach_is_rejected table_alias_override "$nc_url" http_method "'POST'"
