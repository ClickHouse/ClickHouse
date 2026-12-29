#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database
# Tag no-replicated-database: the test creates its own databases.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A refused RENAME DATABASE names the view, but nothing from its definition or from the tables it reads:
# the user who renames the database may have no right to see them.

SRC="${CLICKHOUSE_DATABASE}_src"
DST="${CLICKHOUSE_DATABASE}_dst"
EXT="${CLICKHOUSE_DATABASE}_ext"
RENAME_USER="${CLICKHOUSE_DATABASE}_user"

${CLICKHOUSE_CLIENT} -q "
    CREATE DATABASE ${SRC} ENGINE = Atomic;
    CREATE DATABASE ${EXT} ENGINE = Atomic;
    CREATE TABLE ${SRC}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${EXT}.t (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE ${EXT}.secret (\`${SRC}.private_column\` UInt64) ENGINE = MergeTree ORDER BY tuple();
    CREATE TABLE ${EXT}.private_table (y UInt64) ENGINE = MergeTree ORDER BY y;
    CREATE VIEW ${EXT}.alias_v AS SELECT ${SRC}.t.x AS x, 1 AS \`${DST}.private_alias\` FROM ${SRC}.t;
    CREATE VIEW ${EXT}.column_v AS SELECT ${SRC}.t.x AS x FROM ${SRC}.t CROSS JOIN ${EXT}.secret;
    CREATE VIEW ${EXT}.expression_v AS SELECT concat('private_literal', toString(${SRC}.t.x)) FROM ${EXT}.t CROSS JOIN ${SRC}.t;
    CREATE VIEW ${EXT}.function_v AS SELECT x FROM loop(${SRC}.t) LIMIT 1;
    CREATE VIEW ${EXT}.in_v AS SELECT 1 IN ${SRC}.t AS r FROM (SELECT [1] AS t) AS ${SRC};
    CREATE VIEW ${EXT}.missing_table_v AS SELECT ${SRC}.t.x AS x FROM ${SRC}.t CROSS JOIN ${EXT}.private_table;
    CREATE VIEW ${EXT}.parameter_v AS SELECT {private_parameter:UInt64} IN ${SRC}.t;
    CREATE VIEW ${EXT}.subquery_v AS SELECT ${SRC}.t.x AS x FROM ${SRC}.t, (SELECT 1 AS private_z) AS private_subquery;
    DROP TABLE ${EXT}.private_table;
    CREATE USER ${RENAME_USER};
    GRANT SELECT, DROP DATABASE ON ${SRC}.* TO ${RENAME_USER};
    GRANT CREATE DATABASE, INSERT ON ${DST}.* TO ${RENAME_USER};
    GRANT DROP VIEW ON ${EXT}.* TO ${RENAME_USER};
"

# Each refusal names the first affected view, so dropping it shows the next one.
query="CHECK GRANT SHOW COLUMNS ON ${EXT}.*;"
for view in function_v alias_v column_v expression_v in_v missing_table_v parameter_v subquery_v; do
    query+="RENAME DATABASE ${SRC} TO ${DST}; DROP VIEW ${EXT}.${view};"
done
query+="RENAME DATABASE ${SRC} TO ${DST}; CHECK GRANT SHOW COLUMNS ON ${EXT}.*;"
output=$(${CLICKHOUSE_CLIENT} --user "${RENAME_USER}" --ignore-error -q "$query" 2>&1)
sed -n -e "s/^Code: .*${EXT}\.\([a-z_]*\) refer.*(\([A-Z_]*\)).*/\1: \2/p; t" -e "/^Code: /p" -e "/^[01]$/p" <<< "$output"
echo "private names in the errors: $(grep -c -E "private|function loop" <<< "$output")"

${CLICKHOUSE_CLIENT} -q "
    EXISTS DATABASE ${DST};
    DROP DATABASE IF EXISTS ${SRC} SYNC;
    DROP DATABASE IF EXISTS ${DST} SYNC;
    DROP DATABASE ${EXT} SYNC;
    DROP USER ${RENAME_USER};
"
