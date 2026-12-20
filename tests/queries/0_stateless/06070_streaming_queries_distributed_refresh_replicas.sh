#!/usr/bin/env bash
# Tags: shard, zookeeper, atomic-database

# An incremental refresh from a `Distributed` source with several replicas of a shard can read the shard from another
# replica in the next refresh, so the table on the shards must be replicated: the cursor of a table that is not
# replicated (its block numbers) does not apply to the table on another replica.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./streaming.lib
. "$CUR_DIR"/streaming.lib

$STREAMING_CLIENT -q "
    CREATE TABLE t_plain (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS $STREAMING_TABLE_SETTINGS;
    CREATE TABLE t_replicated (a UInt64) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_replicated', 'r1') ORDER BY a SETTINGS $STREAMING_TABLE_SETTINGS;
    CREATE TABLE d_plain (a UInt64) ENGINE = Distributed(test_cluster_one_shard_two_replicas, currentDatabase(), t_plain);
    CREATE TABLE d_replicated (a UInt64) ENGINE = Distributed(test_cluster_one_shard_two_replicas, currentDatabase(), t_replicated);
    INSERT INTO t_plain VALUES (1), (2);
    INSERT INTO t_replicated VALUES (1), (2);
    CREATE TABLE tgt_plain (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE TABLE tgt_replicated (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE MATERIALIZED VIEW mv_plain REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt_plain EMPTY
        AS SELECT a FROM d_plain SETTINGS prefer_localhost_replica = 0;
    CREATE MATERIALIZED VIEW mv_replicated REFRESH EVERY 10 YEAR APPEND INCREMENTAL TO tgt_replicated EMPTY
        AS SELECT a FROM d_replicated SETTINGS prefer_localhost_replica = 0;
"

echo "plain: $($STREAMING_CLIENT -q "SYSTEM REFRESH VIEW mv_plain; SYSTEM WAIT VIEW mv_plain" 2>&1 | grep -o -m1 'requires the underlying table on the shards to be replicated')"
$STREAMING_CLIENT -q "SELECT 'plain', count() FROM tgt_plain"

for round in 1 2; do
    $STREAMING_CLIENT -q "
        INSERT INTO t_replicated VALUES ($round + 2);
        SYSTEM REFRESH VIEW mv_replicated; SYSTEM WAIT VIEW mv_replicated;
        SELECT 'replicated', $round, count(), sum(a) FROM tgt_replicated;
    "
done

$STREAMING_CLIENT -q "DROP TABLE mv_plain; DROP TABLE mv_replicated"
$STREAMING_CLIENT -q "DROP TABLE tgt_plain; DROP TABLE tgt_replicated; DROP TABLE d_plain; DROP TABLE d_replicated; DROP TABLE t_plain; DROP TABLE t_replicated"
