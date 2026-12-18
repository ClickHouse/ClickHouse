#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `ttl_group_by_only_fully_expired_parts` a background merge applies a `GROUP BY` rule of the table TTL to a part
# only when all its rows have expired for the rule, and each rule is considered separately.
# The merges are asynchronous, and OPTIMIZE bypasses the merge selector this test is about, so the test waits for them.

# The first `GROUP BY` rule keeps one row per key, the second one is not due for any row.
# `max_number_of_merges_with_ttl_in_pool` is compared with a server-global count of merges, so it is raised
# for the merges of this test not to depend on the other tests.
create_table()
{
    local name=$1
    local settings=$2
    local delete_ttl=$3
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS ${name};
        CREATE TABLE ${name} (k UInt8, d DateTime, v UInt64)
        ENGINE = MergeTree ORDER BY (k, d)
        TTL ${delete_ttl}
            d + INTERVAL 1 DAY GROUP BY k SET v = sum(v),
            d + INTERVAL 100 YEAR GROUP BY k SET v = max(v)
        SETTINGS merge_with_ttl_timeout = 0, max_number_of_merges_with_ttl_in_pool = 100, ${settings};"
}

# All the rows have expired for the first rule.
insert_fully_expired()
{
    $CLICKHOUSE_CLIENT --query "INSERT INTO $1 VALUES (1, '2020-01-01 00:00:00', 1), (1, '2020-01-02 00:00:00', 2), (1, '2020-01-03 00:00:00', 4)"
}

# One row out of three has not expired for the first rule.
insert_partly_expired()
{
    $CLICKHOUSE_CLIENT --query "INSERT INTO $1 SELECT 1, d, v FROM values('d DateTime, v UInt64', ('2020-01-01 00:00:00', 1), ('2020-01-02 00:00:00', 2), (now() + INTERVAL 1 YEAR, 4))"
}

# The tables which must not be merged go first, so that the selector has had its chance on them
# by the time the merges of the other tables are done.
create_table partly_expired_enabled "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 0" ""
# With `ttl_only_drop_parts` alone a part is taken only when its rows have expired for every rule of the TTL.
create_table fully_expired_disabled_drop_parts "ttl_group_by_only_fully_expired_parts = 0, ttl_only_drop_parts = 1" ""
insert_partly_expired partly_expired_enabled
insert_fully_expired fully_expired_disabled_drop_parts

create_table partly_expired_disabled "ttl_group_by_only_fully_expired_parts = 0, ttl_only_drop_parts = 0" ""
create_table fully_expired_enabled "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 0" ""
# The rule deleting the rows is not due either: the part is aggregated long before it is dropped.
create_table fully_expired_enabled_drop_parts_delete "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 1" "d + INTERVAL 200 YEAR,"
insert_partly_expired partly_expired_disabled
insert_fully_expired fully_expired_enabled
insert_fully_expired fully_expired_enabled_drop_parts_delete

# Wait for the merges which must happen: the expired rows of a key become one row.
wait_for_rows()
{
    local name=$1
    local expected=$2
    for _ in {1..300}
    do
        result=$($CLICKHOUSE_CLIENT --query "SELECT count() FROM ${name}")
        [[ "$result" == "$expected" ]] && break
        sleep 0.3
    done
}

wait_for_rows partly_expired_disabled 2
# Without the setting the part stays eligible while it has both expired and unexpired rows: it is merged again and again.
$CLICKHOUSE_CLIENT --query "SYSTEM STOP TTL MERGES partly_expired_disabled"
wait_for_rows fully_expired_enabled 1
wait_for_rows fully_expired_enabled_drop_parts_delete 1

# A merge of a fully expired part finishes the rule for the part: give the selector time to take it again if it would.
sleep 3
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log"

tables="partly_expired_disabled fully_expired_enabled fully_expired_enabled_drop_parts_delete partly_expired_enabled fully_expired_disabled_drop_parts"
for name in $tables
do
    # The table merged again and again has an unknown number of merges.
    merges="count()"
    [[ "$name" == "partly_expired_disabled" ]] && merges="count() > 0"

    echo "${name}"
    $CLICKHOUSE_CLIENT --query "
        SELECT count(), sum(v), groupArray(v) FROM (SELECT v FROM ${name} ORDER BY d);
        SELECT 'merges', ${merges}, groupUniqArray(merge_reason) FROM system.part_log
        WHERE database = currentDatabase() AND table = '${name}' AND event_type = 'MergeParts' AND error = 0;"
done

# A merge started for another reason applies the rule to the expired rows of a partly expired part.
echo "other merges apply the rule too"
$CLICKHOUSE_CLIENT --query "
    OPTIMIZE TABLE partly_expired_enabled FINAL;
    SELECT count(), sum(v), groupArray(v) FROM (SELECT v FROM partly_expired_enabled ORDER BY d);"

# A TTL before 1970 is negative: the part keeps no maximum of such TTLs, but all its rows have expired.
echo "expired before 1970"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE expired_before_1970 (k UInt8, d DateTime64(0, 'UTC'), v UInt64)
    ENGINE = MergeTree ORDER BY (k, d)
    TTL d + INTERVAL 1 DAY GROUP BY k SET v = sum(v)
    SETTINGS merge_with_ttl_timeout = 0, max_number_of_merges_with_ttl_in_pool = 100, ttl_group_by_only_fully_expired_parts = 1;
    INSERT INTO expired_before_1970 VALUES (1, '1960-01-01 00:00:00', 1), (1, '1960-01-02 00:00:00', 2), (1, '1960-01-03 00:00:00', 4);"
wait_for_rows expired_before_1970 1
$CLICKHOUSE_CLIENT --query "SELECT count(), sum(v) FROM expired_before_1970"

# The same for a TTL deleting rows: the part is taken for its row expired before 1970 while its other row has not expired.
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE deleted_before_1970 (k UInt8, d DateTime64(0, 'UTC'))
    ENGINE = MergeTree ORDER BY k TTL d
    SETTINGS merge_with_ttl_timeout = 0, max_number_of_merges_with_ttl_in_pool = 100;
    INSERT INTO deleted_before_1970 VALUES (1, '1960-01-01 00:00:00'), (2, '2100-01-01 00:00:00');"
wait_for_rows deleted_before_1970 1
$CLICKHOUSE_CLIENT --query "SELECT k FROM deleted_before_1970"

# The merges aggregating rows and the ones deleting rows are postponed separately. The first part stays partly expired
# for the `GROUP BY` rule, so it is due again after every `merge_with_ttl_timeout`; its merge does not postpone the
# deletion of the expired row of the second part. `min_parts_to_merge_at_once` keeps the regular merges away.
echo "deletion is not postponed"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE deletion_not_postponed (k UInt8, g DateTime, d DateTime, v UInt64)
    ENGINE = MergeTree ORDER BY (k, g)
    TTL g GROUP BY k SET v = sum(v), d DELETE
    SETTINGS merge_with_ttl_timeout = 86400, persist_ttl_merge_times = 1, max_number_of_merges_with_ttl_in_pool = 100, min_parts_to_merge_at_once = 3,
        ttl_group_by_only_fully_expired_parts = 0;
    SYSTEM STOP MERGES deletion_not_postponed;
    INSERT INTO deletion_not_postponed VALUES (1, '2020-01-01 00:00:00', '2100-01-01 00:00:00', 1), (1, '2020-01-02 00:00:00', '2100-01-01 00:00:00', 2), (1, '2100-01-01 00:00:00', '2100-01-01 00:00:00', 4);
    INSERT INTO deletion_not_postponed VALUES (2, '2100-01-01 00:00:00', '2000-01-01 00:00:00', 8);
    SYSTEM START MERGES deletion_not_postponed;"
wait_for_rows deletion_not_postponed 2

# The time of the `GROUP BY` merge is stored in the part: after a restart of the table the part is still postponed.
$CLICKHOUSE_CLIENT --query "DETACH TABLE deletion_not_postponed"
$CLICKHOUSE_CLIENT --query "ATTACH TABLE deletion_not_postponed"
sleep 3
$CLICKHOUSE_CLIENT --query "
    SYSTEM FLUSH LOGS part_log;
    SELECT k, count(), sum(v) FROM deletion_not_postponed GROUP BY k ORDER BY k;
    SELECT 'merges', count(), arraySort(groupUniqArray(merge_reason)) FROM system.part_log
    WHERE database = currentDatabase() AND table = 'deletion_not_postponed' AND event_type = 'MergeParts' AND error = 0;"

for name in $tables expired_before_1970 deleted_before_1970 deletion_not_postponed
do
    $CLICKHOUSE_CLIENT --query "DROP TABLE ${name}"
done
