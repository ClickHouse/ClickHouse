#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database
# A materialized view refers to its source by name, and `RENAME DATABASE` does not rewrite the view.
# So the subscriptions of the views stay on the old name of the source, and they follow the new names of
# the views.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DB_OLD="${CLICKHOUSE_DATABASE}_04141_old"
DB_NEW="${CLICKHOUSE_DATABASE}_04141_new"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB_OLD} SYNC" 2>/dev/null ||:
    ${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${DB_NEW} SYNC" 2>/dev/null ||:
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} -nm -q "
    CREATE TABLE target (c0 Int) ENGINE = Memory;
    CREATE DATABASE ${DB_OLD} ENGINE = Atomic;
    CREATE TABLE ${DB_OLD}.src (c0 Int) ENGINE = Memory;
    CREATE MATERIALIZED VIEW ${DB_OLD}.mv1 TO ${CLICKHOUSE_DATABASE}.target AS SELECT c0 FROM ${DB_OLD}.src;
    CREATE MATERIALIZED VIEW ${DB_OLD}.mv2 TO ${CLICKHOUSE_DATABASE}.target AS SELECT c0 + 100 AS c0 FROM ${DB_OLD}.src;

    SELECT 'before', arraySort(dependencies_table) FROM system.tables WHERE database = '${DB_OLD}' AND name = 'src';

    RENAME DATABASE ${DB_OLD} TO ${DB_NEW};

    SELECT 'after, renamed source', dependencies_table FROM system.tables WHERE database = '${DB_NEW}' AND name = 'src';

    -- A new table under the old name of the source feeds both views.
    CREATE DATABASE ${DB_OLD} ENGINE = Atomic;
    CREATE TABLE ${DB_OLD}.src (c0 Int) ENGINE = Memory;
    SELECT 'after, new source', arraySort(dependencies_table), arrayUniq(dependencies_database), has(dependencies_database, '${DB_NEW}')
        FROM system.tables WHERE database = '${DB_OLD}' AND name = 'src';
    INSERT INTO ${DB_OLD}.src VALUES (1);
    SELECT 'after, target', arraySort(groupArray(c0)) FROM target;

    -- A drop of a view removes its subscription.
    DROP TABLE ${DB_NEW}.mv1 SYNC;
    SELECT 'after the drop, new source', dependencies_table FROM system.tables WHERE database = '${DB_OLD}' AND name = 'src';
"
