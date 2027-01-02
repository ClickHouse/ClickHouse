#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, long
# no-shared-merge-tree: the test is about another table engine.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Concurrent inserts into all replicas along with merges, mutations and removal of parts.
# All replicas must have the same data in the end.

CH="$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1"

for i in 1 2 3; do
    $CH -q "DROP TABLE IF EXISTS r$i SYNC"
done

for i in 1 2 3; do
    $CH -q "
        CREATE TABLE r$i (key UInt64, value String, p UInt8, n UInt64 DEFAULT 0)
        ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/t', 'r$i')
        PARTITION BY p ORDER BY key
        SETTINGS old_parts_lifetime = 1, cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, cleanup_thread_preferred_points_per_iteration = 0"
done

TIMEOUT=8

function insert_thread()
{
    local id=$1
    local n=0
    local end=$((SECONDS + TIMEOUT))
    while [ $SECONDS -lt $end ]; do
        local replica=$((RANDOM % 3 + 1))
        # The keys are unique, so the number of rows in the table is known.
        $CH --deduplicate_insert disable -q "INSERT INTO r$replica (key, value, p) SELECT $id * 1000000 + $n * 100 + number, toString(number), number % 3 FROM numbers(10)" \
            && echo 10 >> "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.rows"
        n=$((n + 1))
    done
}

function optimize_thread()
{
    local end=$((SECONDS + TIMEOUT))
    while [ $SECONDS -lt $end ]; do
        $CH -q "OPTIMIZE TABLE r$((RANDOM % 3 + 1)) PARTITION $((RANDOM % 3))" 2>/dev/null
        sleep 0.$((RANDOM % 5 + 1))
    done
}

function mutate_thread()
{
    local end=$((SECONDS + TIMEOUT))
    while [ $SECONDS -lt $end ]; do
        $CH -q "ALTER TABLE r$((RANDOM % 3 + 1)) UPDATE n = n + 1 WHERE 1"
        sleep 0.$((RANDOM % 5 + 5))
    done
}

function drop_part_thread()
{
    # Parts of the last partition are removed, the data of this partition is not checked.
    local end=$((SECONDS + TIMEOUT))
    while [ $SECONDS -lt $end ]; do
        local replica=$((RANDOM % 3 + 1))
        local part
        part=$($CH -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'r$replica' AND active AND partition = '2' ORDER BY rand() LIMIT 1")
        if [ -n "$part" ]; then
            $CH -q "ALTER TABLE r$replica DROP PART '$part'" 2>/dev/null
        fi
        sleep 0.$((RANDOM % 5 + 5))
    done
}

rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.rows"

insert_thread 1 &
insert_thread 2 &
insert_thread 3 &
optimize_thread &
mutate_thread &
drop_part_thread &
wait

# Wait for the replicas to obtain all parts and to apply all mutations.
for _ in $(seq 1 100); do
    for i in 1 2 3; do
        $CH -q "SYSTEM SYNC REPLICA r$i"
    done

    not_done=$($CH -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done")
    [ "$not_done" = "0" ] && break
    sleep 0.5
done

for i in 1 2 3; do
    $CH -q "SYSTEM SYNC REPLICA r$i"
done

echo "Mutations that are not done: $($CH -q "SELECT count() FROM system.mutations WHERE database = currentDatabase() AND NOT is_done")"

# The data that was not removed is in the table.
inserted_rows=$(awk '{ rows += $1 } END { print rows + 0 }' "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.rows")
rm -f "${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.rows"

# An insert of 10 rows puts 4 rows into the partition 0, 3 rows into the partition 1 and 3 rows into the partition 2.
$CH -q "SELECT 'All rows of the partitions 0 and 1 are in the table:', count() = $inserted_rows / 10 * 7 FROM r1 WHERE p != 2"

echo "The replicas have the same data:"
$CH -q "
    SELECT uniqExact(c, s, h) FROM
    (
        SELECT count() AS c, sum(key) AS s, sum(cityHash64(key, value, p, n)) AS h FROM r1
        UNION ALL SELECT count(), sum(key), sum(cityHash64(key, value, p, n)) FROM r2
        UNION ALL SELECT count(), sum(key), sum(cityHash64(key, value, p, n)) FROM r3
    )"

echo "The replicas have the same parts:"
$CH -q "
    SELECT uniqExact(parts) FROM
    (
        SELECT table, groupArray(name) AS parts
        FROM (SELECT table, name FROM system.parts WHERE database = currentDatabase() AND active ORDER BY table, name)
        GROUP BY table
    )"

for i in 1 2 3; do
    $CH -q "DROP TABLE r$i SYNC"
done
