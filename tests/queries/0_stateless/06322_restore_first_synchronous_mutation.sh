#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e -o pipefail

backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"

# A source mutation version can exceed the first mutation number allocated by the restored table.
# Test the first write before any restart, which would advance the destination's counter.
${CLICKHOUSE_CLIENT} -q "
SET mutations_sync = 1, apply_mutations_on_fly = 0;
CREATE TABLE src (k UInt64, v Int64) ENGINE = MergeTree ORDER BY k;
INSERT INTO src SELECT number, 0 FROM numbers(101);
ALTER TABLE src UPDATE v = 1 WHERE 1;

CREATE TABLE partitioned_src (k UInt64, v Int64) ENGINE = MergeTree PARTITION BY k % 2 ORDER BY k;
INSERT INTO partitioned_src SELECT number, 0 FROM numbers(101);
ALTER TABLE partitioned_src UPDATE v = 1 WHERE 1;
ALTER TABLE partitioned_src UPDATE v = 2 WHERE 1;
ALTER TABLE partitioned_src UPDATE v = 3 WHERE 1;
ALTER TABLE partitioned_src UPDATE v = 4 WHERE 1;
SELECT table, min(data_version > max_block_number) FROM system.parts
WHERE database = currentDatabase() AND table IN ('src', 'partitioned_src') AND active GROUP BY table ORDER BY table;
BACKUP TABLE src, TABLE partitioned_src TO ${backup} FORMAT Null;

RESTORE TABLE src AS dst FROM ${backup} FORMAT Null;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != 1) FROM dst;
ALTER TABLE dst UPDATE v = 123 WHERE 1;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != 123) FROM dst;

-- Keep the existing odd partition intact and restore only the even one.
CREATE TABLE partitioned_dst AS partitioned_src;
INSERT INTO partitioned_dst SELECT number, -1 FROM numbers(101) WHERE number % 2 = 1;
RESTORE TABLE partitioned_src AS partitioned_dst PARTITION 0 FROM ${backup} SETTINGS allow_non_empty_tables = 1 FORMAT Null;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != if(k % 2 = 0, 4, -1)) FROM partitioned_dst;
ALTER TABLE partitioned_dst UPDATE v = 123 WHERE 1;
SELECT count(), uniqExact(k), countIf(k > 100 OR v != 123) FROM partitioned_dst;

INSERT INTO partitioned_dst VALUES (101, 1000);
ALTER TABLE partitioned_dst UPDATE v = v + 1 WHERE 1;
SELECT count(), uniqExact(k), countIf(k > 101 OR v != if(k = 101, 1001, 124)) FROM partitioned_dst;
DROP TABLE src, dst, partitioned_src, partitioned_dst SYNC;
"
