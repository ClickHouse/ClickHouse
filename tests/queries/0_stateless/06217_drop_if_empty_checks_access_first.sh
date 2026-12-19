#!/usr/bin/env bash

# `DROP`, `DETACH` and `TRUNCATE TABLE IF EMPTY` check access before counting rows, so a user without the grant
# does not learn whether the table is empty.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -m -q "
    DROP USER IF EXISTS ${user};
    CREATE USER ${user} IDENTIFIED WITH no_password;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (7);"

for query in "DROP TABLE" "DROP TABLE IF EMPTY" "DETACH TABLE IF EMPTY" "TRUNCATE TABLE IF EMPTY"
do
    ${CLICKHOUSE_CLIENT} --user "${user}" -q "${query} ${CLICKHOUSE_DATABASE}.t" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|TABLE_NOT_EMPTY'
done

# With the grant, a table with rows is kept.
${CLICKHOUSE_CLIENT} -q "GRANT DROP TABLE, TRUNCATE ON ${CLICKHOUSE_DATABASE}.t TO ${user}"
for query in "DROP TABLE IF EMPTY" "TRUNCATE TABLE IF EMPTY"
do
    ${CLICKHOUSE_CLIENT} --user "${user}" -q "${query} ${CLICKHOUSE_DATABASE}.t" 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|TABLE_NOT_EMPTY'
done
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM t"

${CLICKHOUSE_CLIENT} -m -q "
    DROP TABLE t;
    DROP USER ${user};"
