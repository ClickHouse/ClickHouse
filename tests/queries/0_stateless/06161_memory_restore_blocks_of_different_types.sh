#!/usr/bin/env bash

# `ALTER TABLE ... MODIFY COLUMN` of a `Memory` table does not rewrite its blocks, so the blocks of a table, and of
# its backup, do not always have the same types of columns. The reader of the backup took the types from the first
# block and refused the blocks of other types, so such a table could not be restored from its own backup.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

$CLICKHOUSE_CLIENT -m <<EOS_SQL
CREATE TABLE source (x UInt64, s String) ENGINE = Memory;
INSERT INTO source VALUES (1000000, 'a');
ALTER TABLE source MODIFY COLUMN x String;
INSERT INTO source VALUES ('b', 'b');
SELECT x, toTypeName(x), s FROM source ORDER BY s;

BACKUP TABLE source TO $backup FORMAT Null;
RESTORE TABLE source AS restored FROM $backup FORMAT Null;
SELECT x, toTypeName(x), s FROM restored ORDER BY s;
EOS_SQL
