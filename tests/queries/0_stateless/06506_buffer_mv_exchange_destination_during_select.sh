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

# <reader>_<change of the destination>. In the `grant` cases the reading user has grants on the name `dst_*`, not on `new_*`.
CASES="buf_exchange mv_exchange rmv_exchange buf_mv_exchange buf_replace mv_replace buf_merge mv_merge buf_grant mv_grant mv_replicas rmv_refresh"

MERGE_TREE="MergeTree ORDER BY x AS SELECT arrayJoin([10, 20, 30])"
DISTRIBUTED="Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard)"
MERGE="Merge(currentDatabase(), '^(shard|dist)\$')"
BUFFER_PARAMS="1, 1000, 1000, 1000000, 1000000, 100000000, 100000000"

user="user_06506_${CLICKHOUSE_DATABASE}"
answer_file="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE shard (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT arrayJoin([1, 2, 3]);
    CREATE TABLE dist (x UInt64) ENGINE = $DISTRIBUTED;
    CREATE TABLE source (x UInt64) ENGINE = Null;
    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT SELECT ON buf_grant TO $user;
    GRANT SELECT ON dst_buf_grant TO $user;
    GRANT SELECT ON source TO $user;
    GRANT SELECT ON shard TO $user;
    GRANT SELECT, INSERT ON dst_mv_grant TO $user;
"

declare -A create change drop old_answer new_answer expected url_params result

for c in $CASES; do
    old=$MERGE_TREE; old_answer[$c]=$'3\t60'
    new=$DISTRIBUTED; new_answer[$c]=$'6\t12'
    case $c in
        *_merge) old=$MERGE; old_answer[$c]=$'9\t18'; new=$MERGE_TREE; new_answer[$c]=$'3\t60' ;;
        *_replicas) new="MergeTree ORDER BY x AS SELECT 7"; new_answer[$c]=$'1\t7' ;;
        rmv_refresh) new_answer[$c]=$'3\t6' ;;
    esac
    create[$c]="CREATE TABLE dst_$c (x UInt64) ENGINE = $old;"

    case $c in
        buf_mv_*) create[$c]+="
            CREATE MATERIALIZED VIEW view_$c TO dst_$c AS SELECT x FROM source;
            CREATE TABLE $c (x UInt64) ENGINE = Buffer(currentDatabase(), view_$c, $BUFFER_PARAMS);" ;;
        buf_*) create[$c]+="CREATE TABLE $c (x UInt64) ENGINE = Buffer(currentDatabase(), dst_$c, $BUFFER_PARAMS);" ;;
        mv_grant) create[$c]+="
            CREATE MATERIALIZED VIEW $c TO dst_$c DEFINER = $user SQL SECURITY DEFINER AS SELECT x FROM source;" ;;
        mv_*) create[$c]+="CREATE MATERIALIZED VIEW $c TO dst_$c AS SELECT x FROM source;" ;;
        rmv_*) create[$c]+="CREATE MATERIALIZED VIEW $c REFRESH EVERY 10 YEAR TO dst_$c (x UInt64) EMPTY AS SELECT x FROM shard;" ;;
    esac

    case $c in
        *_replace) change[$c]="CREATE OR REPLACE TABLE dst_$c (x UInt64) ENGINE = $new;" ;;
        *_refresh) change[$c]="SYSTEM REFRESH VIEW $c; SYSTEM WAIT VIEW $c;" ;;
        *)
            create[$c]+="CREATE TABLE new_$c (x UInt64) ENGINE = $new;"
            change[$c]="EXCHANGE TABLES dst_$c AND new_$c;" ;;
    esac
    drop[$c]="DROP TABLE $c; DROP TABLE IF EXISTS view_$c; DROP TABLE dst_$c; DROP TABLE IF EXISTS new_$c;"
done
url_params[buf_grant]="&user=$user"
# With parallel replicas every replica finds the table by its name when it plans its part, so all of them read the new one.
url_params[mv_replicas]="&enable_parallel_replicas=1&parallel_replicas_plan_based=0&automatic_parallel_replicas_mode=0&max_parallel_replicas=3"
url_params[mv_replicas]+="&cluster_for_parallel_replicas=test_cluster_one_shard_three_replicas_localhost"
url_params[mv_replicas]+="&parallel_replicas_for_non_replicated_merge_tree=1&parallel_replicas_local_plan=1"
expected[mv_replicas]="new rows"

pending=$CASES
for _ in {1..5}; do
    # `CREATE OR REPLACE` would wait for the SELECT that uses the old table, and the changes after it would come too late.
    create_all=""; change_all="SET database_atomic_wait_for_drop_and_detach_synchronously = 0;"; drop_all=""
    for c in $pending; do
        create_all+=${create[$c]}; change_all+=${change[$c]}; drop_all+=${drop[$c]}
    done

    $CLICKHOUSE_CLIENT -m -q "$create_all"
    SECONDS=0
    for c in $pending; do
        ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&merge_tree_storage_snapshot_sleep_ms=3000${url_params[$c]}" \
            -d "SELECT count(), sum(x) FROM $c" > "${answer_file}_$c" 2>&1 &
    done
    sleep 0.7
    $CLICKHOUSE_CLIENT -m -q "$change_all"
    late=$(( SECONDS >= 3 ))
    wait
    $CLICKHOUSE_CLIENT -m -q "$drop_all"

    again=""
    for c in $pending; do
        answer=$(cat "${answer_file}_$c")
        rm "${answer_file}_$c"
        case "$answer" in
            "${old_answer[$c]}") result[$c]="old rows" ;;
            "${new_answer[$c]}") result[$c]="new rows" ;;
            *) result[$c]=$answer; continue ;;
        esac
        # The SELECT started after the change, or the change came after the first sleep: this attempt says nothing.
        if [ "$late" = 1 ] || [ "${result[$c]}" != "${expected[$c]:-old rows}" ]; then again+=" $c"; fi
    done
    pending=$again
    [ -z "$pending" ] && break
done

for c in $CASES; do
    echo "$c ${result[$c]}"
done

# The shards that one child of a `Merge` skips must not be skipped in another one, which has no sharding key.
$CLICKHOUSE_CLIENT -m -q "
    DROP USER $user;
    CREATE TABLE dist_a (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard, x);
    CREATE TABLE dist_b (x UInt64) ENGINE = Distributed(test_cluster_two_shards_localhost, currentDatabase(), shard);
    SELECT count() FROM merge(currentDatabase(), '^dist_[ab]\$') WHERE x = 1 SETTINGS optimize_skip_unused_shards = 1;
    DROP TABLE dist_a, dist_b, dist, shard, source;
"
