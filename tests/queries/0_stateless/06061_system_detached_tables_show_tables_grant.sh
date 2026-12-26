#!/usr/bin/env bash

# `system.detached_tables` applies the `SHOW TABLES` privilege to every row it returns: a user
# without the global privilege sees a detached table only when it holds `SHOW TABLES` on the whole
# database, or on that very table. `SHOW TABLES` has the level `TABLE` and is implied by any other
# privilege on the object (docs/reference/statements/grant.mdx, section SHOW), and
# `system.detached_tables` "contains information about each detached table"
# (docs/reference/system-tables/detached_tables.mdx). The same filter on `system.tables` is
# asserted by 04058_system_tables_access_fast_path.
#
# One query reads both databases, so the per-database decision and the per-table decision are
# taken in the same block: the database-wide grant skips the per-table check, the single-table
# grant turns it on and keeps only the granted row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db_all="${CLICKHOUSE_DATABASE}_all"   # the user holds SHOW TABLES on the whole database
db_one="${CLICKHOUSE_DATABASE}_one"   # the user holds SHOW TABLES on one of its two tables
user="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"

query="SELECT if(database = '${db_all}', 'db_all', 'db_one') AS db, table
    FROM system.detached_tables
    WHERE database IN ('${db_all}', '${db_one}')
    ORDER BY db, table"

echo "=== the default user holds the global privilege: all four detached tables ==="
${CLICKHOUSE_CLIENT} <<EOL
DROP USER IF EXISTS ${user};
CREATE DATABASE ${db_all} ENGINE = Atomic;
CREATE DATABASE ${db_one} ENGINE = Atomic;
CREATE TABLE ${db_all}.a1 (x UInt32) ENGINE = Memory;
CREATE TABLE ${db_all}.a2 (x UInt32) ENGINE = Memory;
CREATE TABLE ${db_one}.granted (x UInt32) ENGINE = Memory;
CREATE TABLE ${db_one}.not_granted (x UInt32) ENGINE = Memory;
DETACH TABLE ${db_all}.a1;
DETACH TABLE ${db_all}.a2;
DETACH TABLE ${db_one}.granted;
DETACH TABLE ${db_one}.not_granted;
CREATE USER ${user} IDENTIFIED WITH no_password;
GRANT SELECT ON system.detached_tables TO ${user};
GRANT SHOW TABLES ON ${db_all}.* TO ${user};
GRANT SHOW TABLES ON ${db_one}.granted TO ${user};
${query};
EOL

# The restricted user needs a session of its own; the HTTP interface gives it one.
echo "=== granted on one whole database and on one table of the other ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -H "X-ClickHouse-User: ${user}" -d "${query}"

${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP USER ${user}"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP DATABASE ${db_all}"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "DROP DATABASE ${db_one}"
