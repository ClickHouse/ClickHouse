#!/usr/bin/env bash
# Tags: zookeeper

# The rest of https://github.com/ClickHouse/ClickHouse/issues/44150: after the `ALTER` with a default that always fails,
# the issue drops the column and adds it again with the right type. Then the column was not visible, and a further
# `ADD COLUMN` failed with `CANNOT_ASSIGN_ALTER`. Both replicas must have the new column instead. The first `ALTER` is
# rejected now, so the setting lets it through, as on the server of the issue.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

ZK_PATH="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/06187_sphere"

for replica in 1 2; do
    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE sphere_$replica (id UUID, url String, title String, sha String, raw String, vector Array(Float32), PRIMARY KEY (url))
        ENGINE = ReplicatedMergeTree('$ZK_PATH', 'r$replica');
    "
done

$CLICKHOUSE_CLIENT --allow_default_expressions_that_always_fail=1 -q "
    INSERT INTO sphere_1 (url, vector) VALUES ('u', [1, 2]);
    ALTER TABLE sphere_1 ADD COLUMN vector16 Float32 MATERIALIZED arrayMap(x -> reinterpretAsFloat32(bitAnd(reinterpretAsUInt32(x), 0xFFFF0000)), vector);
    SELECT vector, vector16 FROM sphere_1; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
    ALTER TABLE sphere_1 DROP COLUMN vector16;
    ALTER TABLE sphere_1 ADD COLUMN vector16 Array(Float32) MATERIALIZED arrayMap(x -> reinterpretAsFloat32(bitAnd(reinterpretAsUInt32(x), 0xFFFF0000)), vector);
    SYSTEM SYNC REPLICA sphere_1;
    SYSTEM SYNC REPLICA sphere_2;
"

for replica in 1 2; do
    $CLICKHOUSE_CLIENT -q "
        SELECT 'r$replica', name, type FROM system.columns WHERE database = currentDatabase() AND table = 'sphere_$replica' AND name = 'vector16';
        SELECT 'r$replica', vector16 FROM sphere_$replica;
        SELECT 'r$replica queue', count() FROM system.replication_queue WHERE database = currentDatabase() AND table = 'sphere_$replica';
    "
done

$CLICKHOUSE_CLIENT -q "
    ALTER TABLE sphere_1 ADD COLUMN vector16 Array(Float32) MATERIALIZED arrayMap(x -> reinterpretAsFloat32(bitAnd(reinterpretAsUInt32(x), 0xFFFF0000)), vector); -- { serverError DUPLICATE_COLUMN }
    DROP TABLE sphere_1 SYNC;
    DROP TABLE sphere_2 SYNC;
"
