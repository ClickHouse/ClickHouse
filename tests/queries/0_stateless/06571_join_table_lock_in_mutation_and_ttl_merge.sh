#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The subquery locks the `Join` table for the whole JOIN, and `joinGet` locks it again for every one-row block.
# An INSERT that arrives in between must wait for the subquery, and the subquery must not wait for the INSERT.
subquery="
    SELECT n.number FROM (SELECT number FROM system.numbers LIMIT 20) AS n
    ANY LEFT JOIN ${CLICKHOUSE_DATABASE}.j AS j ON n.number = j.k
    WHERE joinGet('${CLICKHOUSE_DATABASE}.j', 'v', n.number) = 0 AND sleepEachRow(0.1) = 0
    SETTINGS max_block_size = 1, max_threads = 1"

$CLICKHOUSE_CLIENT --query "
    CREATE TABLE j (k UInt64, v UInt64) ENGINE = Join(ANY, LEFT, k);
    INSERT INTO j SELECT number, 0 FROM numbers(20);

    CREATE TABLE m (k UInt64, v UInt64, id String) ENGINE = MergeTree ORDER BY k;
    INSERT INTO m SELECT number, 0, '' FROM numbers(20);

    -- Only the OPTIMIZE below may remove the expired rows.
    CREATE TABLE t (k UInt64, d DateTime) ENGINE = MergeTree ORDER BY k
    TTL d DELETE WHERE k IN ($subquery)
    SETTINGS max_number_of_merges_with_ttl_in_pool = 0;
    INSERT INTO t SELECT number, '2020-01-01 00:00:00' FROM numbers(20);
"

function run_with_inserts()
{
    $CLICKHOUSE_CLIENT --query "$1" &
    while kill -0 $! 2>/dev/null; do
        $CLICKHOUSE_CLIENT --async_insert 0 --lock_acquire_timeout 20 --query "INSERT INTO j VALUES (100, 0)" || break
    done
    wait
}

run_with_inserts "ALTER TABLE m UPDATE v = 1 WHERE k IN ($subquery) SETTINGS mutations_sync = 1, allow_nondeterministic_mutations = 1"
$CLICKHOUSE_CLIENT --query "SELECT 'mutation', sum(v) FROM m"

run_with_inserts "OPTIMIZE TABLE t FINAL"
$CLICKHOUSE_CLIENT --query "SELECT 'merge', count() FROM t"

# The id is shown to other users in lock timeout errors, so it must not contain the name of the part.
$CLICKHOUSE_CLIENT --query "
    ALTER TABLE m UPDATE id = initialQueryID() WHERE 1 SETTINGS mutations_sync = 1, allow_nondeterministic_mutations = 1;
    SELECT 'not a UUID', countIf(toUUIDOrNull(id) IS NULL) FROM m;

    DROP TABLE t;
    DROP TABLE m;
    DROP TABLE j;
"
