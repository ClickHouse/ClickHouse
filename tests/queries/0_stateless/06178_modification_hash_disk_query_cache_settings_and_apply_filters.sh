#!/usr/bin/env bash
# Tags: no-ordinary-database, no-parallel-replicas
# no-ordinary-database: a view has no modification hash without a table UUID.
# no-parallel-replicas: the replicas of `cluster_for_parallel_replicas` in that configuration are not local, so the `MergeTree` modification hash is `NULL` by design.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -u

# 1. `enable_reads_from_query_cache_on_disk` and `enable_writes_to_query_cache_on_disk` only choose whether
#    the on-disk query cache is used, so they must not move the modification hash of a view (nor discard a
#    `REFRESH ... IF CHANGED APPEND` watermark, which is keyed on the same hash of the stored query).
# 2. A non-deterministic aggregate function in `APPLY` of an `additional_table_filters` expression makes
#    the rows of the view change without any change of the tables, so the view has no modification hash.

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO src VALUES (0), (1);
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x;
    INSERT INTO t VALUES (0), (1);
"

# The hash of a view folds its UUID, so recreate one view under the same UUID with another query.
uuid=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
h()
{
    $CLICKHOUSE_CLIENT -q "
        CREATE VIEW v1 UUID '${uuid}' AS $1;
        SELECT modification_hash FROM system.tables WHERE database = currentDatabase() AND name = 'v1';
        DROP VIEW v1 SYNC;
    "
}
before=$(h "SELECT x FROM src")
disk_cache=$(h "SELECT x FROM src SETTINGS enable_reads_from_query_cache_on_disk = 0, enable_writes_to_query_cache_on_disk = 0")
[ -n "$before" ] && [ "$before" = "$disk_cache" ] && echo "view hash ignores the on-disk query cache settings: yes" || echo "view hash ignores the on-disk query cache settings: no ($before, $disk_cache)"

$CLICKHOUSE_CLIENT -q "
    CREATE VIEW v_apply SQL SECURITY INVOKER AS SELECT x FROM t
    SETTINGS additional_table_filters = {'t': 'has((SELECT * APPLY(groupArraySample(1)) FROM src), x)'};
    CREATE VIEW v_apply_seeded SQL SECURITY INVOKER AS SELECT x FROM t
    SETTINGS additional_table_filters = {'t': 'has((SELECT * APPLY(groupArraySample(1, 42)) FROM src), x)'};

    SELECT name, modification_hash IS NULL
    FROM system.tables
    WHERE database = currentDatabase() AND name LIKE 'v\\_apply%'
    ORDER BY name;

    DROP VIEW v_apply SYNC;
    DROP VIEW v_apply_seeded SYNC;
    DROP TABLE t SYNC;
    DROP TABLE src SYNC;
"
