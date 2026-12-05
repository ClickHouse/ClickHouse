#!/usr/bin/env bash
# Tags: no-fasttest, no-encrypted-storage
# no-fasttest: tar archives need libarchive, which is not in the fast test build.

# Restoring from a tar backup has to skip over archive members larger than 64 KiB
# to reach the members after them. libarchive implements such skips with the seek
# callback and probes the archive size with `SEEK_END`, which the read buffers of
# the backup disk do not support, so the known archive size must reach the reader.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

backup_name="${CLICKHOUSE_TEST_UNIQUE_NAME}.tar"

$CLICKHOUSE_CLIENT -q "
DROP TABLE IF EXISTS t_large SYNC;
DROP TABLE IF EXISTS t_large_restored SYNC;

CREATE TABLE t_large (key UInt64, value String) ENGINE = MergeTree ORDER BY key
SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0;

INSERT INTO t_large SELECT number, randomString(1000) FROM numbers(2000);

BACKUP TABLE t_large TO Disk('backups', '$backup_name') FORMAT Null;
RESTORE TABLE t_large AS t_large_restored FROM Disk('backups', '$backup_name') FORMAT Null;

SELECT count(), (SELECT sum(cityHash64(*)) FROM t_large) = sum(cityHash64(*)) FROM t_large_restored;

DROP TABLE t_large SYNC;
DROP TABLE t_large_restored SYNC;
"
