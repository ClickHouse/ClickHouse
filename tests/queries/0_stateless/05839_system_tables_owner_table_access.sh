#!/usr/bin/env bash
# Tags: no-replicated-database
# Tag no-replicated-database: moves a table between databases with RENAME

# The `owner_table` column of `system.tables` is shown only to users who can see the owner, and an inner table
# moved to another database has no owner there. A `Remote` database owns no inner tables, so it resolves no candidates.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
other_db="${CLICKHOUSE_DATABASE_1}"
remote_db="${CLICKHOUSE_DATABASE}_remote"
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${user};
    DROP DATABASE IF EXISTS ${other_db};
    DROP DATABASE IF EXISTS ${remote_db};
    CREATE DATABASE ${other_db} ENGINE = Atomic;
    CREATE TABLE ${db}.src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE MATERIALIZED VIEW ${db}.mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM ${db}.src;
    CREATE MATERIALIZED VIEW ${db}.hidden_mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM ${db}.src;
    CREATE MATERIALIZED VIEW ${other_db}.moved_mv ENGINE = MergeTree ORDER BY x AS SELECT x FROM ${db}.src;
    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT ON system.tables TO ${user};
    GRANT SHOW TABLES ON ${db}.* TO ${user};
    REVOKE SHOW TABLES ON ${db}.hidden_mv FROM ${user};
"

# In an Atomic database the inner table of a view is named after the view's UUID.
inner_table() {
    ${CLICKHOUSE_CLIENT} --query "SELECT '.inner_id.' || toString(uuid) FROM system.tables WHERE database = '$1' AND name = '$2'"
}
mv_inner=$(inner_table "${db}" mv)
hidden_inner=$(inner_table "${db}" hidden_mv)
moved_inner=$(inner_table "${other_db}" moved_mv)

# The inner table of `moved_mv` moves to the test database keeping its name.
${CLICKHOUSE_CLIENT} --query "RENAME TABLE ${other_db}.\`${moved_inner}\` TO ${db}.\`${moved_inner}\`"

echo "--- the user sees the owner only for mv ---"
${CLICKHOUSE_CLIENT} --user="${user}" --query "
    SELECT transform(name, ['${mv_inner}', '${hidden_inner}', '${moved_inner}'], ['mv', 'hidden_mv', 'moved_mv'], name) AS inner_table_of, owner_table
    FROM system.tables WHERE database = '${db}' AND startsWith(name, '.inner_id.') ORDER BY inner_table_of"

# `.inner.src` is named like an inner table of `src`; resolving `src` through the `Remote` database
# would need `SHOW COLUMNS` on it, which the user doesn't have.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${db}.\`.inner.src\` (x UInt64) ENGINE = Memory;
    CREATE DATABASE ${remote_db} ENGINE = Remote('127.0.0.1', '${db}');
    GRANT SHOW TABLES ON ${remote_db}.* TO ${user};
"
echo "--- Remote database: no owner ---"
${CLICKHOUSE_CLIENT} --user="${user}" --query "
    SELECT name, owner_table FROM system.tables WHERE database = '${remote_db}' AND name = '.inner.src'"

${CLICKHOUSE_CLIENT} --query "
    DROP USER ${user};
    DROP DATABASE ${other_db};
    DROP DATABASE ${remote_db};
"
