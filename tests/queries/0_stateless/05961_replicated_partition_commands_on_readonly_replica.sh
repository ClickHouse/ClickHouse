#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-ordinary-database
# Tag no-replicated-database, no-ordinary-database: the full-definition ATTACH below needs the explicit UUID of an Atomic database.
# Tag no-shared-merge-tree: the read-only replica state is ReplicatedMergeTree's.
# Random settings limits: force_primary_key_reverse_order=(0, 0)
# ^ it rewrites the sorting key on CREATE but not on ATTACH, and the moves below need equal keys.

# Partition commands on a read-only replica must fail before they change anything. A replica attached while
# Keeper holds no metadata for it stays read-only; its healthy sibling must keep all its rows.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Attaching a replica that Keeper holds no metadata for warns on stderr.
CLIENT="${CLICKHOUSE_CLIENT} --server_logs_file=/dev/null"

$CLIENT -q "
CREATE TABLE src_r2 (p UInt64, k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/src', 'r2') PARTITION BY p ORDER BY k;
CREATE TABLE dst_r2 (p UInt64, k UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/dst', 'r2') PARTITION BY p ORDER BY k;
CREATE TABLE src_mt (p UInt64, k UInt64) ENGINE = MergeTree PARTITION BY p ORDER BY k;
"

# Each r1 replica is created while the tables are empty, detached, and its Keeper metadata is dropped.
for t in src dst; do
    $CLIENT -q "
    CREATE TABLE ${t}_r1 (p UInt64, k UInt64)
        ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$t', 'r1') PARTITION BY p ORDER BY k;
    DETACH TABLE ${t}_r1 SYNC;
    SYSTEM DROP REPLICA 'r1' FROM ZKPATH '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/$t';
    "
done

$CLIENT -q "
INSERT INTO src_r2 SELECT 1 + number % 2, number FROM numbers(10);
INSERT INTO src_mt SELECT 2, number FROM numbers(5);
ATTACH TABLE src_r1;
ATTACH TABLE dst_r1;
"
$CLIENT -q "SELECT table, is_readonly FROM system.replicas WHERE database = currentDatabase() ORDER BY table"

$CLIENT -q "
ALTER TABLE src_r1 MOVE PARTITION 1 TO TABLE dst_r2; -- { serverError TABLE_IS_READ_ONLY }
SYSTEM SYNC REPLICA src_r2;
SYSTEM SYNC REPLICA dst_r2;
SELECT count() FROM src_r2 WHERE p = 1;
SELECT count() FROM dst_r2;

ALTER TABLE src_r2 MOVE PARTITION 2 TO TABLE dst_r1; -- { serverError TABLE_IS_READ_ONLY }
ALTER TABLE dst_r1 REPLACE PARTITION 2 FROM src_mt; -- { serverError TABLE_IS_READ_ONLY }
ALTER TABLE dst_r1 ATTACH PARTITION 2 FROM src_mt; -- { serverError TABLE_IS_READ_ONLY }
-- src_r1 holds no parts, so this form has no partition to attach.
ALTER TABLE dst_r1 ATTACH PARTITION ALL FROM src_r1; -- { serverError TABLE_IS_READ_ONLY }
SYSTEM SYNC REPLICA src_r2;
SELECT count() FROM src_r2 WHERE p = 2;
"

$CLIENT -q "
DROP TABLE src_r1 SYNC;
DROP TABLE dst_r1 SYNC;
DROP TABLE src_r2 SYNC;
DROP TABLE dst_r2 SYNC;
DROP TABLE src_mt;
"
