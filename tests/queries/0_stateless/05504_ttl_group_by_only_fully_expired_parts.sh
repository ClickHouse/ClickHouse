#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `ttl_group_by_only_fully_expired_parts` makes the background merges apply a `GROUP BY` rule of the table TTL to a part only
# when all its rows have expired for the rule, instead of rewriting the part again and again while its rows expire.
# Each rule is considered on its own: a part is merged for one rule even if other rules of the TTL are not due for it yet.
# The merges are asynchronous, and OPTIMIZE bypasses the merge selector which this test is about, so the test waits for them.

# The first rule of the TTL keeps one row per key, the second rule is not due for any row.
# `fully_expired`: all the rows have expired for the first rule.
# `partly_expired`: one row out of three has not expired for the first rule.
create_table()
{
    local name=$1
    local settings=$2
    local extra_ttl=$3
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS ${name};
        CREATE TABLE ${name} (k UInt8, d DateTime, v UInt64)
        ENGINE = MergeTree ORDER BY (k, d)
        TTL ${extra_ttl}
            d + INTERVAL 1 DAY GROUP BY k SET v = sum(v),
            d + INTERVAL 100 YEAR GROUP BY k SET v = max(v)
        SETTINGS merge_with_ttl_timeout = 0, ${settings};"
}

insert_fully_expired()
{
    $CLICKHOUSE_CLIENT --query "INSERT INTO $1 VALUES (1, '2020-01-01 00:00:00', 1), (1, '2020-01-02 00:00:00', 2), (1, '2020-01-03 00:00:00', 4)"
}

insert_partly_expired()
{
    $CLICKHOUSE_CLIENT --query "INSERT INTO $1 SELECT 1, d, v FROM values('d DateTime, v UInt64', ('2020-01-01 00:00:00', 1), ('2020-01-02 00:00:00', 2), (now() + INTERVAL 1 YEAR, 4))"
}

# The tables which must not be merged are created first, so that the selector has had its chance on them
# by the time the merges of the other tables are done.
create_table partly_expired_enabled "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 0" ""
create_table partly_expired_enabled_drop_parts "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 1" ""
# With `ttl_only_drop_parts` alone a part is taken only when its rows have expired for every rule of the TTL.
create_table fully_expired_disabled_drop_parts "ttl_group_by_only_fully_expired_parts = 0, ttl_only_drop_parts = 1" ""
insert_partly_expired partly_expired_enabled
insert_partly_expired partly_expired_enabled_drop_parts
insert_fully_expired fully_expired_disabled_drop_parts

create_table partly_expired_disabled "ttl_group_by_only_fully_expired_parts = 0, ttl_only_drop_parts = 0" ""
create_table fully_expired_enabled "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 0" ""
create_table fully_expired_enabled_drop_parts "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 1" ""
# The rule deleting the rows is not due either: the part is aggregated long before it is dropped.
create_table fully_expired_enabled_drop_parts_delete "ttl_group_by_only_fully_expired_parts = 1, ttl_only_drop_parts = 1" "d + INTERVAL 200 YEAR,"
insert_partly_expired partly_expired_disabled
insert_fully_expired fully_expired_enabled
insert_fully_expired fully_expired_enabled_drop_parts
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
wait_for_rows fully_expired_enabled_drop_parts 1
wait_for_rows fully_expired_enabled_drop_parts_delete 1

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log"

for name in partly_expired_disabled fully_expired_enabled fully_expired_enabled_drop_parts fully_expired_enabled_drop_parts_delete \
            partly_expired_enabled partly_expired_enabled_drop_parts fully_expired_disabled_drop_parts
do
    echo "${name}"
    $CLICKHOUSE_CLIENT --query "
        SELECT count(), sum(v), groupArray(v) FROM (SELECT v FROM ${name} ORDER BY d);
        SELECT 'merged', count() > 0 FROM system.part_log
        WHERE database = currentDatabase() AND table = '${name}' AND event_type = 'MergeParts';"
done

# A merge of a fully expired part finishes the rule for the part: it is not merged again and again.
echo "the rule is applied once"
sleep 3
$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS part_log"
$CLICKHOUSE_CLIENT --query "
    SELECT table, count() FROM system.part_log
    WHERE database = currentDatabase() AND table LIKE 'fully\_expired\_enabled%' AND event_type = 'MergeParts'
    GROUP BY table ORDER BY table;"

# A merge started for another reason applies the rule to the expired rows of a partly expired part.
echo "other merges apply the rule too"
$CLICKHOUSE_CLIENT --query "
    OPTIMIZE TABLE partly_expired_enabled FINAL;
    SELECT count(), sum(v), groupArray(v) FROM (SELECT v FROM partly_expired_enabled ORDER BY d);"

for name in partly_expired_disabled fully_expired_enabled fully_expired_enabled_drop_parts fully_expired_enabled_drop_parts_delete \
            partly_expired_enabled partly_expired_enabled_drop_parts fully_expired_disabled_drop_parts
do
    $CLICKHOUSE_CLIENT --query "DROP TABLE ${name}"
done
