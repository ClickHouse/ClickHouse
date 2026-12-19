#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `parallel_distributed_insert_select = 2`, both shards of `test_cluster_two_shards` are this server, so
# two sub-inserts of one query, which share the initial query id, update the same `Join` table concurrently.
# A sub-insert must wait for its sibling to publish, instead of taking the sibling for a read of the table by
# the same query and failing with `DEADLOCK_AVOIDED`.

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS src;
    DROP TABLE IF EXISTS join_local;
    DROP TABLE IF EXISTS src_dist;
    DROP TABLE IF EXISTS join_dist;
    CREATE TABLE src (k UInt64, v String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO src SELECT number, toString(number) FROM numbers(200000);
    CREATE TABLE join_local (k UInt64, v String) ENGINE = Join(ANY, LEFT, k);
    CREATE TABLE src_dist AS src ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), src);
    CREATE TABLE join_dist AS join_local ENGINE = Distributed(test_cluster_two_shards, currentDatabase(), join_local);
"

for _ in {1..20}
do
    $CLICKHOUSE_CLIENT --parallel_distributed_insert_select 2 --prefer_localhost_replica 0 -q "INSERT INTO join_dist SELECT * FROM src_dist" 2>&1 | grep -o -m1 DEADLOCK_AVOIDED
done

$CLICKHOUSE_CLIENT -q "
    SELECT count(), sum(k) FROM join_local;
    DROP TABLE join_dist;
    DROP TABLE src_dist;
    DROP TABLE join_local;
    DROP TABLE src;
"
