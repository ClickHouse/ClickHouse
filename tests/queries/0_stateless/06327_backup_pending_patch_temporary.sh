#!/usr/bin/env bash
# Tags: no-object-storage, no-replicated-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

# The session name differs from the internal name used by the storage.
${CLICKHOUSE_CLIENT} -q "
CREATE TEMPORARY TABLE tt (k UInt64, v Int64) ENGINE = MergeTree ORDER BY k
    SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1, apply_patches_on_merge = 0;
INSERT INTO tt VALUES (1, 0), (2, 3);
ALTER TABLE tt UPDATE v = 7 WHERE k = 1 SETTINGS alter_update_mode = 'lightweight_force', enable_lightweight_update = 1;
SELECT k, v FROM tt ORDER BY k;
BACKUP TEMPORARY TABLE tt AS snapshot TO ${backup} FORMAT Null;
SELECT k, v FROM tt ORDER BY k;
RESTORE TEMPORARY TABLE snapshot AS restored FROM ${backup} FORMAT Null;
SELECT k, v FROM restored ORDER BY k;
DROP TEMPORARY TABLE restored;
DROP TEMPORARY TABLE tt;
"
