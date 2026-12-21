#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
renamed="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_renamed')"

# Keep a patch after applying it. A later heavy mutation should use the ordinary backup path.
${CLICKHOUSE_CLIENT} -q "
CREATE TABLE src (k UInt64, v Int64) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, remove_unused_patch_parts = 0;
INSERT INTO src SELECT number, 0 FROM numbers(101);
SET enable_lightweight_update = 1;
UPDATE src SET v = k + 7 WHERE k % 3 = 0;
ALTER TABLE src APPLY PATCHES SETTINGS mutations_sync = 1;
SYSTEM STOP MERGES src;
SET alter_update_mode = 'heavy', mutations_sync = 0;
ALTER TABLE src UPDATE v = 999 WHERE k > 100;
SELECT countIf(is_patch), sumIf(rows, is_patch), minIf(data_version, NOT is_patch) >= maxIf(data_version, is_patch)
FROM (SELECT startsWith(name, 'patch-') AS is_patch, rows, data_version FROM system.parts
      WHERE active AND database = currentDatabase() AND table = 'src');
SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'src' AND NOT is_done;
BACKUP TABLE src TO ${backup} FORMAT Null;
RESTORE TABLE src AS dst FROM ${backup} FORMAT Null;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != if(k % 3 = 0, k + 7, 0)) FROM dst;
DROP TABLE src, dst SYNC;
"

# Compare the live definition with the original name even when the archive uses another name.
${CLICKHOUSE_CLIENT} -q "
CREATE TABLE src (k UInt64, v Int64) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;
SYSTEM STOP MERGES src;
INSERT INTO src SELECT number, 0 FROM numbers(101);
SET enable_lightweight_update = 1;
UPDATE src SET v = k + 7 WHERE k % 3 = 0;
SELECT sum(rows) FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active AND startsWith(name, 'patch-');
BACKUP TABLE src AS snapshot TO ${renamed} FORMAT Null;
RESTORE TABLE snapshot AS dst FROM ${renamed} FORMAT Null;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != if(k % 3 = 0, k + 7, 0)) FROM dst;
DROP TABLE src, dst SYNC;
"
