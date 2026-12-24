#!/usr/bin/env bash
# `CREATE OR REPLACE VIEW` over a table fails because the table is not a view, as `DROP VIEW` does, and does not
# require `DROP TABLE` for a table it will not drop.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

user="u_05502_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} -m -q "
    DROP USER IF EXISTS $user;
    CREATE TABLE t (a Int) ENGINE = MergeTree ORDER BY a;
    INSERT INTO t SELECT 1;
    CREATE VIEW v AS SELECT 1 AS a;
    CREATE USER $user;
    GRANT CREATE VIEW, DROP VIEW ON ${CLICKHOUSE_DATABASE}.* TO $user;
"

# The user may replace views but not drop tables.
${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE OR REPLACE VIEW t AS SELECT 2 AS b" 2>&1 | grep -o -m1 'INCORRECT_QUERY\|ACCESS_DENIED'
${CLICKHOUSE_CLIENT} --user "$user" -q "DROP VIEW t" 2>&1 | grep -o -m1 'INCORRECT_QUERY\|ACCESS_DENIED'
${CLICKHOUSE_CLIENT} -q "SELECT * FROM t"

${CLICKHOUSE_CLIENT} --user "$user" -q "CREATE OR REPLACE VIEW v AS SELECT 3 AS b"
${CLICKHOUSE_CLIENT} -q "SELECT * FROM v"

${CLICKHOUSE_CLIENT} -m -q "
    DROP USER $user;
    DROP VIEW v;
    DROP TABLE t;
"
