#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database, no-ordinary-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
changed="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_changed')"

${CLICKHOUSE_CLIENT} -q "
CREATE TABLE src (k UInt64, v Int64) ENGINE = Memory;
CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1
    AS SELECT k, v FROM src;
"

uuid=$(${CLICKHOUSE_CLIENT} -q "SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = 'mv'")
inner=".inner_id.$uuid"

# Only the view is in the archive. Its inner table owns the patch and must keep it after backup.
${CLICKHOUSE_CLIENT} -q "
SYSTEM STOP MERGES \`$inner\`;
INSERT INTO src VALUES (1, 0), (2, 0);
UPDATE \`$inner\` SET v = 7 WHERE k = 1 SETTINGS enable_lightweight_update = 1;
SELECT k, v FROM mv ORDER BY k;
SELECT sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = '$inner' AND active AND startsWith(name, 'patch-');
BACKUP TABLE mv AS snapshot TO ${backup} FORMAT Null;
SELECT sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = '$inner' AND active AND startsWith(name, 'patch-');
RESTORE TABLE snapshot AS restored FROM ${backup} FORMAT Null;
SELECT k, v FROM restored ORDER BY k;
"

# RESTORE would recreate the old schema from the view's definition.
${CLICKHOUSE_CLIENT} -q "ALTER TABLE \`$inner\` ADD COLUMN extra UInt8"
if error=$(${CLICKHOUSE_CLIENT} -q "BACKUP TABLE mv TO ${changed} FORMAT Null" 2>&1); then
    echo "Unexpected success with a different inner schema"
elif grep -q 'INCONSISTENT_METADATA_FOR_BACKUP' <<< "$error" && grep -q 'differs from its materialized view' <<< "$error"; then
    echo INCONSISTENT_METADATA_FOR_BACKUP
else
    echo "$error" >&2
    exit 1
fi

${CLICKHOUSE_CLIENT} -q "DROP TABLE restored, mv, src SYNC"
