#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database
# Pending patch rewrites require local storage and an ordinary, non-replicated `MergeTree`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

${CLICKHOUSE_CLIENT} -q "
CREATE TABLE updated (k UInt64, v Int64) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
CREATE TABLE deleted AS updated;
SYSTEM STOP MERGES updated;
SYSTEM STOP MERGES deleted;
INSERT INTO updated SELECT number, 0 FROM numbers(101);
INSERT INTO deleted SELECT number, 0 FROM numbers(101);
SET enable_lightweight_update = 1;
UPDATE updated SET v = k + 7 WHERE k % 3 = 0;
DELETE FROM deleted WHERE k % 3 = 0 SETTINGS lightweight_delete_mode = 'lightweight_update_force';
"

function check_source()
{
    ${CLICKHOUSE_CLIENT} -q "
    SELECT table, sum(rows) FROM system.parts
    WHERE database = currentDatabase() AND table IN ('updated', 'deleted') AND active AND startsWith(name, 'patch-')
    GROUP BY table ORDER BY table;
    "
}

# Count, distinct keys and the exact predicate together also catch duplicate and missing keys.
function check_rows()
{
    ${CLICKHOUSE_CLIENT} -q "
    SELECT count(), uniqExact(k), countIf(k > 100 OR v != if(k % 3 = 0, k + 7, 0)) FROM updated$1;
    SELECT count(), uniqExact(k), countIf(k > 100 OR k % 3 = 0 OR v != 0) FROM deleted$1;
    "
}

check_source
check_rows ''
${CLICKHOUSE_CLIENT} -q "BACKUP TABLE updated, TABLE deleted TO ${backup}" | grep -o BACKUP_CREATED
check_source
check_rows ''
${CLICKHOUSE_CLIENT} -q "RESTORE TABLE updated AS updated_dst, TABLE deleted AS deleted_dst FROM ${backup}" | grep -o RESTORED
check_rows '_dst'

# Overwriting every value would mask a lost update, so check the restored values first.
${CLICKHOUSE_CLIENT} -q "
SET mutations_sync = 1;
ALTER TABLE updated_dst UPDATE v = 123 WHERE 1;
ALTER TABLE deleted_dst UPDATE v = 123 WHERE 1;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != 123) FROM updated_dst;
SELECT count(), uniqExact(k), countIf(k > 100 OR k % 3 = 0 OR v != 123) FROM deleted_dst;
DROP TABLE updated, deleted, updated_dst, deleted_dst SYNC;
"
