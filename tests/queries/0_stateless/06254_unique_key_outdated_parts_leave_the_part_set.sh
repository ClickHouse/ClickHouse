#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-random-detach
# Tag no-random-detach: counts the in-memory parts of the table, and a reattached table loads them from disk again
# UNIQUE KEY: merged-away parts that hold delete bitmaps for each other are all removed once no reader sees them.
# Red if an outdated part waits for another outdated part to be removed first (`waiting_for_another_part` above 0).
# no-parallel: a transaction of another test that began before the merge keeps the merged parts until it ends.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --enable_unique_key 1"

PINNED_STATE='Holds the delete bitmap of another part'

# `max_bytes_to_merge_at_max_space_in_pool = 0` keeps each INSERT a part of its own until the OPTIMIZE below.
# The three cleanup settings: a cleanup round comes every 10 s, with no random add, so the rounds below can be counted.
$CLICKHOUSE_CLIENT --query "
CREATE TABLE uk_chain (id UInt64, v UInt64)
ENGINE = MergeTree
UNIQUE KEY (id)
ORDER BY (id)
SETTINGS old_parts_lifetime = 0,
         cleanup_delay_period = 10,
         max_cleanup_delay_period = 10,
         cleanup_delay_period_random_add = 0,
         max_bytes_to_merge_at_max_space_in_pool = 0"

# Each INSERT overwrites one key of the part before it, so each part but the first holds the
# kills of the previous one.
$CLICKHOUSE_CLIENT -m --query "
    INSERT INTO uk_chain SELECT number, 1 FROM numbers(0, 2);
    INSERT INTO uk_chain SELECT number, 2 FROM numbers(1, 2);
    INSERT INTO uk_chain SELECT number, 3 FROM numbers(2, 2);
    INSERT INTO uk_chain SELECT number, 4 FROM numbers(3, 2);
    INSERT INTO uk_chain SELECT number, 5 FROM numbers(4, 2);

    SELECT 'parts_holding_kills_of_another_part', countIf(notEmpty(unique_key_bitmap_versions)), count()
    FROM system.parts WHERE database = currentDatabase() AND table = 'uk_chain' AND active;

    OPTIMIZE TABLE uk_chain FINAL SETTINGS optimize_throw_if_noop = 1;"

# One cleanup round removes all five parts. The deadline leaves three: a round removes nothing while a query,
# this poll included, holds the parts. Removing one part of the chain per round takes five rounds, past the deadline.
left='' waiting='' pause='' deadline=$((SECONDS + 35))
while [ "$left" != "0" ] && [ "$SECONDS" -lt "$deadline" ]
do
    read -r left waiting <<< "$($CLICKHOUSE_CLIENT -m --query "$pause
        SELECT count(), countIf(startsWith(removal_state, '$PINNED_STATE')) FROM system.parts
        WHERE database = currentDatabase() AND table = 'uk_chain' AND NOT active")"
    pause="SELECT sleepEachRow(0.1) FROM numbers(2) FORMAT Null;"   # paces the next turn
done
echo -e "outdated_parts_left\t$left"
echo -e "waiting_for_another_part\t$waiting"

$CLICKHOUSE_CLIENT --query "SELECT 'rows', count(), uniqExact(id), sum(v) FROM uk_chain"

$CLICKHOUSE_CLIENT --query "DROP TABLE uk_chain SYNC"
