#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database
# no-ordinary-database: `EXCHANGE TABLES`.
# no-replicated-database: it does not allow a refreshable view over a table that is not replicated.

# `Buffer` and materialized views ask their destination for the processing stage and then read from it. Both steps must
# use the same table, also when a DDL query in between gives the name of the destination to another table.
# `merge_tree_storage_snapshot_sleep_ms` makes the SELECT wait between the two steps.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06506_${CLICKHOUSE_DATABASE}"

# The user of `buf` and the definer of `mv` have grants on `dst`, not on `new`.
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE shard (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT 1;
    CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT 10;
    CREATE TABLE new (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard);
    CREATE TABLE source (x UInt64) ENGINE = Null;

    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT SELECT, INSERT ON dst TO $user;
    GRANT SELECT ON buf TO $user;
    GRANT SELECT ON source TO $user;
    GRANT SELECT ON shard TO $user;

    CREATE TABLE buf (x UInt64) ENGINE = Buffer(currentDatabase(), dst, 1, 1000, 1000, 1000000, 1000000, 100000000, 100000000);
    CREATE MATERIALIZED VIEW mv TO dst DEFINER = $user SQL SECURITY DEFINER AS SELECT x FROM source;
    CREATE MATERIALIZED VIEW rmv REFRESH EVERY 10 YEAR TO dst (x UInt64) EMPTY AS SELECT x FROM shard;

    -- With parallel replicas the initiator plans its own part again, and it must not use the index analysis of the other table.
    CREATE TABLE dst_replicas (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT 10;
    CREATE MATERIALIZED VIEW mv_replicas TO dst_replicas AS SELECT x FROM source;
"

# select_from <table> <label> [<url parameters>]
function select_from()
{
    local answer
    answer=$(${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&merge_tree_storage_snapshot_sleep_ms=1000$3" -d "SELECT count(), sum(x) FROM $1" 2>&1)
    case "$answer" in
        $'1\t10' | $'2\t2') answer="the rows of one table" ;;
    esac
    echo "$2: $answer"
}

replicas="&enable_parallel_replicas=1&parallel_replicas_plan_based=0&automatic_parallel_replicas_mode=0&max_parallel_replicas=3"
replicas+="&cluster_for_parallel_replicas=test_cluster_one_shard_three_replicas_localhost"
replicas+="&parallel_replicas_for_non_replicated_merge_tree=1&parallel_replicas_local_plan=1"

{
    select_from buf "Buffer" "&user=$user" &
    select_from mv "view" &
    select_from rmv "refreshable view" &
    select_from mv_replicas "view with parallel replicas" "$replicas" &
    sleep 0.5
    ${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" -d "EXCHANGE TABLES dst AND new"
    # The last one: it can wait for the SELECT that reads the old table.
    ${CLICKHOUSE_CURL} -sS "$CLICKHOUSE_URL" \
        -d "CREATE OR REPLACE TABLE dst_replicas (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT arrayJoin([1, 1])"
    wait
} | LC_ALL=C sort

# The shards that one child of a `Merge` skips must not be skipped in another one, which has no sharding key.
$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE buf, mv, rmv, mv_replicas, source, dst, new, dst_replicas;
    DROP USER $user;
    INSERT INTO shard VALUES (2), (3);
    CREATE TABLE dist_a (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard, x);
    CREATE TABLE dist_b (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard);
    SELECT count() FROM merge(currentDatabase(), '^dist_[ab]\$') WHERE x = 1 SETTINGS optimize_skip_unused_shards = 1;
    DROP TABLE dist_a, dist_b, shard;
"
