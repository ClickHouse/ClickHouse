#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

workdir=$(mktemp -d "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.XXXXXX")
trap 'rm -rf "$workdir"' EXIT

${CLICKHOUSE_LOCAL} --path "$workdir" --multiquery -q "
    CREATE TABLE t (p UInt8, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k;
    SYSTEM STOP MERGES t;
    INSERT INTO t VALUES (1, 1);
    INSERT INTO t VALUES (1, 2);
"

# Save the first part so we can put it alongside the merged part that covers it.
part=$(find "$workdir" -type d -name '1_1_1_0')
cp -R "$part" "$workdir/saved"

${CLICKHOUSE_LOCAL} --path "$workdir" --multiquery -q "
    OPTIMIZE TABLE t FINAL;
    ALTER TABLE t DETACH PARTITION 1 SETTINGS drop_partition_removes_parts_immediately = 1;
"

mv "$workdir/saved" "$(dirname "$part")/detached/1_1_1_0"

${CLICKHOUSE_LOCAL} --path "$workdir" --multiquery -q "
    ALTER TABLE t ATTACH PARTITION 1;
    INSERT INTO t VALUES (2, 3);
    ALTER TABLE t DETACH PARTITION 2 SETTINGS drop_partition_removes_parts_immediately = 1;

    SELECT name, partition_id, reason, mergeTreePartInfo(name)
    FROM system.detached_parts WHERE table = 't' AND name = 'inactive_1_1_1_0';

    ALTER TABLE t ATTACH PARTITION ALL;
    SELECT p, k FROM t ORDER BY p, k;
    SELECT name FROM system.detached_parts WHERE table = 't';
"
