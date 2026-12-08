#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `RESTORE DATABASE ... AS` renames the tables in a view definition, including a called parameterized view,
# and leaves a CTE reference and a column in the right operand of `IN` as written.

src="${CLICKHOUSE_DATABASE}_src"
renamed="${CLICKHOUSE_DATABASE}_renamed"
dotted="${CLICKHOUSE_DATABASE}.dotted"
backup_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"

for d in "${src}" "${renamed}" "${dotted}"
do
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS \`${d}\` SYNC"
done

${CLICKHOUSE_CLIENT} -q "
CREATE DATABASE ${src};
CREATE DATABASE \`${dotted}\`;

USE ${src};
CREATE TABLE t (x UInt64, c Array(UInt64)) ENGINE = MergeTree ORDER BY x;
-- Tables with the name of the column and of the CTE below.
CREATE TABLE c (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE s (x UInt64) ENGINE = MergeTree ORDER BY x;
CREATE TABLE u (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (1, [1]), (2, [0]), (3, [3]);
INSERT INTO c VALUES (2);
INSERT INTO s VALUES (1);
INSERT INTO u VALUES (2), (3);

CREATE VIEW pv AS SELECT x FROM t WHERE x >= {lo:UInt64};
CREATE VIEW v_call AS SELECT x FROM pv(lo = 2) ORDER BY x;
CREATE VIEW v_cte AS WITH s AS (SELECT x FROM u) SELECT x FROM t WHERE x IN s ORDER BY x;
CREATE VIEW v_column AS SELECT x FROM t WHERE x IN c ORDER BY x;
CREATE VIEW v_table AS SELECT x FROM t WHERE x IN u ORDER BY x;

-- A qualified call of a parameterized view from a database with a dot in its name cannot be written,
-- so the call stays as written.
USE \`${dotted}\`;
CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
INSERT INTO t VALUES (10);
CREATE VIEW pv AS SELECT x FROM t WHERE x >= {lo:UInt64};
CREATE VIEW ${src}.v_dotted AS SELECT x FROM pv(lo = 1) WHERE x IN t ORDER BY x;
SELECT 'v_dotted', * FROM ${src}.v_dotted;
"

# Database names are unique per run, so print them as fixed placeholders.
show_bodies()
{
    ${CLICKHOUSE_CLIENT} -q "
        SELECT name, replaceAll(replaceAll(replaceAll(as_select, '${dotted}', 'dotted_db'), '${1}', 'db'), '${src}', 'source_db')
        FROM system.tables WHERE database = '${1}' AND name LIKE 'v\\_%' ORDER BY name"
}

show_bodies "${src}"

${CLICKHOUSE_CLIENT} -q "BACKUP DATABASE ${src} TO Disk('backups', '${backup_name}')" | grep -o "BACKUP_CREATED"
${CLICKHOUSE_CLIENT} -q "RESTORE DATABASE ${src} AS ${renamed} FROM Disk('backups', '${backup_name}')" | grep -o "RESTORED"

show_bodies "${renamed}"

# The restored views read the restored tables.
${CLICKHOUSE_CLIENT} -q "INSERT INTO ${renamed}.t VALUES (4, [4]); INSERT INTO ${renamed}.u VALUES (4)"
for v in v_call v_cte v_column v_table
do
    ${CLICKHOUSE_CLIENT} -q "SELECT '${v}', groupArray(x) FROM (SELECT x FROM ${src}.${v} ORDER BY x)"
    ${CLICKHOUSE_CLIENT} -q "SELECT '${v}', groupArray(x) FROM (SELECT x FROM ${renamed}.${v} ORDER BY x)"
done

for d in "${src}" "${renamed}" "${dotted}"
do
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE \`${d}\` SYNC"
done
