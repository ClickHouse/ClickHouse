#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: `EXCHANGE TABLES`.
# no-replicated-database: it does not allow a refreshable view over a table that is not replicated.

# `Buffer` and materialized views ask their destination for the processing stage and then read from it. Both steps must
# use the same table, also when a DDL query in between gives the name of the destination to a table of another engine.
# `merge_tree_storage_snapshot_sleep_ms` makes the SELECT wait between the two steps.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# <reader>_<change of the destination>
CASES="buf_exchange mv_exchange rmv_exchange buf_mv_exchange buf_replace mv_replace buf_merge mv_merge"

MERGE_TREE="MergeTree ORDER BY x AS SELECT arrayJoin([10, 20, 30])"
DISTRIBUTED="Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard)"
MERGE="Merge(currentDatabase(), '^(shard|dist)\$')"
BUFFER_PARAMS="1, 1000, 1000, 1000000, 1000000, 100000000, 100000000"

create="
    CREATE TABLE shard (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT arrayJoin([1, 2, 3]);
    CREATE TABLE dist (x UInt64) ENGINE = $DISTRIBUTED;
    CREATE TABLE source (x UInt64) ENGINE = Null;"
change=""
drop="DROP TABLE shard, dist, source;"

for c in $CASES; do
    case $c in
        *_merge) old=$MERGE; new=$MERGE_TREE ;;
        *) old=$MERGE_TREE; new=$DISTRIBUTED ;;
    esac
    create+="CREATE TABLE dst_$c (x UInt64) ENGINE = $old;"

    case $c in
        buf_mv_*) create+="
            CREATE MATERIALIZED VIEW view_$c TO dst_$c AS SELECT x FROM source;
            CREATE TABLE $c (x UInt64) ENGINE = Buffer(currentDatabase(), view_$c, $BUFFER_PARAMS);" ;;
        buf_*) create+="CREATE TABLE $c (x UInt64) ENGINE = Buffer(currentDatabase(), dst_$c, $BUFFER_PARAMS);" ;;
        mv_*) create+="CREATE MATERIALIZED VIEW $c TO dst_$c AS SELECT x FROM source;" ;;
        rmv_*) create+="CREATE MATERIALIZED VIEW $c REFRESH EVERY 10 YEAR TO dst_$c (x UInt64) EMPTY AS SELECT x FROM shard;" ;;
    esac

    case $c in
        *_replace) change+="CREATE OR REPLACE TABLE dst_$c (x UInt64) ENGINE = $new;" ;;
        *)
            create+="CREATE TABLE new_$c (x UInt64) ENGINE = $new;"
            change+="EXCHANGE TABLES dst_$c AND new_$c;" ;;
    esac
    drop+="DROP TABLE $c; DROP TABLE IF EXISTS view_$c; DROP TABLE dst_$c; DROP TABLE IF EXISTS new_$c;"
done

$CLICKHOUSE_CLIENT -m -q "$create"

for c in $CASES; do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&merge_tree_storage_snapshot_sleep_ms=1500" -d "SELECT count(), sum(x) FROM $c" \
        > "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$c" 2>&1 &
done
sleep 0.7
$CLICKHOUSE_CLIENT -m -q "$change"
wait

for c in $CASES; do
    answer=$(cat "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$c")
    rm "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_$c"
    case "$answer" in
        # `MergeTree`, `Distributed` and `Merge`: the answer is right when all of it comes from one of the two tables.
        $'3\t60' | $'6\t12' | $'9\t18') echo "$c ok" ;;
        *) echo "$c $answer" ;;
    esac
done

# The shards that one child of a `Merge` skips must not be skipped in another one, which has no sharding key.
$CLICKHOUSE_CLIENT -m -q "
    $drop
    CREATE TABLE shard (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT arrayJoin([1, 2, 3]);
    CREATE TABLE dist_a (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard, x);
    CREATE TABLE dist_b (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard);
    SELECT count() FROM merge(currentDatabase(), '^dist_[ab]\$') WHERE x = 1 SETTINGS optimize_skip_unused_shards = 1;
    DROP TABLE dist_a, dist_b, shard;
"
