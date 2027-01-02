#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: tar archives need libarchive, which is not in the fast test build.

# `RESTORE` of a `Memory` table seeks to the start of every column in its data file. The reader of a tar archive is not
# seekable, but it has to report its position and accept a seek to it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}.tar')"

$CLICKHOUSE_CLIENT -m <<EOS_SQL
CREATE TABLE source (k UInt64, s String) ENGINE = Memory;
INSERT INTO source SELECT 1, 'a';
INSERT INTO source SELECT 2, 'b';

BACKUP TABLE source TO $backup FORMAT Null;
RESTORE TABLE source AS restored FROM $backup FORMAT Null;
SELECT * FROM restored ORDER BY k;

DROP TABLE source, restored;
EOS_SQL
