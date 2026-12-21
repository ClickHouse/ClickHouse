#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database
# Pending patch rewrites require local storage and an ordinary, non-replicated `MergeTree`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
overlap="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_overlap')"

# A single patch spans two parts in partition 0. Keep the heavy mutation on partition 1 pending.
${CLICKHOUSE_CLIENT} -q "
CREATE TABLE src (k UInt64, v Int64) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES src;
INSERT INTO src SELECT number, 0 FROM numbers(51);
INSERT INTO src SELECT number + 51, 0 FROM numbers(50);
SET enable_lightweight_update = 1;
UPDATE src SET v = k + 7 WHERE k % 6 = 0;
SET alter_update_mode = 'heavy', mutations_sync = 0;
ALTER TABLE src UPDATE v = 222 IN PARTITION 1 WHERE 1;
SELECT count(), sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active AND startsWith(name, 'patch-');
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'src' AND NOT is_done;

BACKUP TABLE src PARTITION 0 TO ${backup} SETTINGS check_parts = 1 FORMAT Null;
RESTORE TABLE src AS dst FROM ${backup} FORMAT Null;
SELECT count(), uniqExact(k), countIf(k > 100 OR k % 2 != 0 OR v != if(k % 6 = 0, k + 7, 0)) FROM dst;

ALTER TABLE src UPDATE v = 333 IN PARTITION 0 WHERE 1;
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'src' AND NOT is_done;
"

# The second mutation overlaps. Fail closed until both operations can be preserved in order.
if error=$(${CLICKHOUSE_CLIENT} -q "BACKUP TABLE src PARTITION 0 TO ${overlap} FORMAT Null" 2>&1); then
    echo "Unexpected success with overlapping mutations"
elif grep -q 'SUPPORT_IS_DISABLED' <<< "$error" && grep -q 'unfinished mutations' <<< "$error"; then
    echo SUPPORT_IS_DISABLED
else
    echo "$error" >&2
    exit 1
fi

${CLICKHOUSE_CLIENT} -q "DROP TABLE src, dst SYNC"
