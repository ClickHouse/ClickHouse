#!/usr/bin/env bash

# A failed `CREATE TEMPORARY VIEW` with the UUID of an existing view must not change the definer of that view.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

owner="owner_${CLICKHOUSE_DATABASE}"
other="other_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --query "
    DROP USER IF EXISTS ${owner}, ${other};
    CREATE USER ${owner}, ${other};
    GRANT CREATE TEMPORARY VIEW ON *.* TO ${other};
    CREATE TABLE t (s String) ENGINE = MergeTree ORDER BY tuple();
    CREATE VIEW v DEFINER = ${owner} SQL SECURITY DEFINER AS SELECT * FROM t;
"

uuid=$(${CLICKHOUSE_CLIENT} --query "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'v'")

echo "other creates a temporary view with the UUID of v"
${CLICKHOUSE_CLIENT} --user "${other}" --query "
    CREATE TEMPORARY VIEW tmp UUID '${uuid}' SQL SECURITY DEFINER AS SELECT 1
" 2>&1 | grep -o -m1 "TABLE_ALREADY_EXISTS"

echo "owner is still the definer of v"
${CLICKHOUSE_CLIENT} --query "DROP USER ${owner}" 2>&1 | grep -o -m1 "HAVE_DEPENDENT_OBJECTS"

echo "other is the definer of nothing"
${CLICKHOUSE_CLIENT} --query "DROP USER ${other}" && echo "OK"

echo "a temporary view with a free explicit UUID still works"
${CLICKHOUSE_CLIENT} --query "
    CREATE TEMPORARY VIEW tmp_view UUID '$(${CLICKHOUSE_CLIENT} --query "SELECT generateUUIDv4()")' AS SELECT 42;
    SELECT * FROM tmp_view;
"

${CLICKHOUSE_CLIENT} --query "
    DROP VIEW v SYNC;
    DROP USER ${owner};
    DROP USER IF EXISTS ${other};
"
