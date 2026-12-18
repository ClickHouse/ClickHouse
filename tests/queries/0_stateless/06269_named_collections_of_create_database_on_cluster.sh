#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database
# Tag zookeeper: `ON CLUSTER` statements go through the distributed DDL queue, which lives in Keeper.
# Tag no-replicated-database: inside a `Replicated` database `ON CLUSTER` is removed from the statement,
# so its initiator never derives the rights on the named collections of the definition.

# The hosts of `CREATE DATABASE ... ON CLUSTER` and of `RESTORE ... ON CLUSTER` create the objects without
# the user, so the initiator derives the rights on named collections from the definition alone and checks
# them before it enqueues the DDL (`collectStorage`, src/Interpreters/getNamedCollectionsOfQuery.cpp).
# Of a database definition only `collection_name` of the `Replicated` engine names a collection, and only
# when it holds a String: it is "a name of a collection defined in server's config where all info for
# cluster authentication is defined" (src/Databases/DatabaseReplicatedSettings.cpp).
# `restore_replace_external_engines_to_null` "Replaces all external engines to Null to not initiate
# external connections" (src/Core/Settings.cpp), so it exempts no `MergeTree` table from the restore.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"
collection="c_${CLICKHOUSE_TEST_UNIQUE_NAME}"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
cluster="ON CLUSTER test_shard_localhost"

${CLICKHOUSE_CLIENT} -q "
DROP USER IF EXISTS ${user};
CREATE USER ${user} IDENTIFIED WITH no_password;
-- Everything the statements below need, except a grant on any named collection.
GRANT CREATE DATABASE, CLUSTER, TABLE ENGINE ON *.* TO ${user};
"

# Prints the name of the error code of the statement, or `no error`.
function error_of()
{
    local output
    output=$(${CLICKHOUSE_CLIENT} --user "${user}" --distributed_ddl_output_mode throw -q "$1" 2>&1)
    if [ -z "${output}" ]; then
        echo 'no error'
    else
        echo "${output}" | grep -o -E '\([A-Z_]{4,}\)' | tail -1 | tr -d '()'
    fi
}

echo '--- a Replicated database takes its cluster credentials from the collection that collection_name names'
error_of "CREATE DATABASE ${db}_1 ${cluster} ENGINE = Replicated('/test/${db}/1', 's1', 'r1')
    SETTINGS collection_name = '${collection}'"

echo '--- a collection_name that is not a String names no collection: the value is refused, not the grant'
error_of "CREATE DATABASE ${db}_2 ${cluster} ENGINE = Replicated('/test/${db}/2', 's1', 'r1')
    SETTINGS collection_name = 1"

echo '--- a database without an engine has no collection_name setting at all'
error_of "CREATE DATABASE ${db}_3 ${cluster} SETTINGS collection_name = '${collection}'"

echo '--- none of the three databases was created'
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.databases WHERE name LIKE '${db}\_%'"

echo '--- restore_replace_external_engines_to_null keeps a MergeTree table, which opens no connection'
${CLICKHOUSE_CLIENT} -q "
CREATE TABLE ${db}.src (x Int) ENGINE = MergeTree ORDER BY x;
INSERT INTO ${db}.src VALUES (1), (2);
BACKUP TABLE ${db}.src TO ${backup} FORMAT Null;
"
${CLICKHOUSE_CLIENT} --distributed_ddl_output_mode throw -q "
RESTORE TABLE ${db}.src AS ${db}.restored ${cluster} FROM ${backup}
    SETTINGS restore_replace_external_engines_to_null = 1 FORMAT Null;
"
${CLICKHOUSE_CLIENT} -q "
SELECT engine FROM system.tables WHERE database = '${db}' AND name = 'restored';
SELECT count() FROM ${db}.restored;
"

${CLICKHOUSE_CLIENT} -q "
DROP TABLE ${db}.restored;
DROP TABLE ${db}.src;
DROP USER ${user};
"
