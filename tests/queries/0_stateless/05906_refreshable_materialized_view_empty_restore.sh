#!/usr/bin/env bash
# Tags: no-replicated-database, no-ordinary-database
# Tag no-ordinary-database: a refreshable materialized view needs an Atomic database.
# Tag no-replicated-database: there the view is coordinated through Keeper; this test covers the plain restore.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A refreshable materialized view keeps `EMPTY` in its stored definition, so a backup of it carries the
# keyword too. A backup does not carry the data of a non-append view's target, and a restored view fills
# it with its first refresh. `EMPTY` must not skip that refresh, or the restored target stays empty
# until the next scheduled one, a year from now here.

BACKUP_NAME="${CLICKHOUSE_TEST_UNIQUE_NAME}"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (id UInt64) ENGINE = MergeTree ORDER BY id"
${CLICKHOUSE_CLIENT} -q "INSERT INTO src VALUES (1)"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv REFRESH EVERY 1 YEAR
    ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT max(id) AS id FROM src"

# The view was created `EMPTY`, so it is filled only by an explicit refresh.
${CLICKHOUSE_CLIENT} -q "SYSTEM REFRESH VIEW mv"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT VIEW mv"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM mv"

${CLICKHOUSE_CLIENT} -q "BACKUP TABLE mv TO Disk('backups', '$BACKUP_NAME')" | grep -o "BACKUP_CREATED"
${CLICKHOUSE_CLIENT} -q "RESTORE TABLE mv AS mv_restored FROM Disk('backups', '$BACKUP_NAME')" | grep -o "RESTORED"

${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT VIEW mv_restored"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM mv_restored"

# The restored definition still has `EMPTY`.
${CLICKHOUSE_CLIENT} -q "SELECT countSubstrings(create_table_query, ' EMPTY') FROM system.tables
    WHERE database = currentDatabase() AND name = 'mv_restored'"

${CLICKHOUSE_CLIENT} -q "DROP TABLE mv_restored SYNC"
${CLICKHOUSE_CLIENT} -q "DROP TABLE mv SYNC"
${CLICKHOUSE_CLIENT} -q "DROP TABLE src SYNC"
