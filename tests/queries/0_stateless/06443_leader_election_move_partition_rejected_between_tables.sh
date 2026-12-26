#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`
# Tag no-parallel: the failpoints reject every `MOVE PARTITION ... TO TABLE` of the server

# `MOVE PARTITION ... TO TABLE` between two tables with `leader_election` is rejected in the two windows between the
# sides: after the destination has published its copies of the parts and before the source publishes the empty parts
# that cover the moved ones, and after the destination has prepared its commit and before the source prepares its own.
# Every row must stay in at least one of the tables, also after both tables are loaded from the storage again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk="disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
failpoints="merge_tree_leader_election_stale_lease_between_move_publishes merge_tree_leader_election_stale_lease_between_move_commits"

function disable_failpoints()
{
    for failpoint in ${failpoints}; do
        $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    done
}

trap disable_failpoints EXIT

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS src;
DROP TABLE IF EXISTS dst;

CREATE TABLE src (key UInt64, value UInt64) ENGINE = MergeTree PARTITION BY key % 2 ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 1, leader_election_session_timeout = 4;

CREATE TABLE dst (key UInt64, value UInt64) ENGINE = MergeTree PARTITION BY key % 2 ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1, leader_election_heartbeat_interval = 1, leader_election_session_timeout = 4;
"

# Runs the query when the only node of each table is its leader.
function run_when_writable()
{
    while clickhouse_test_time_left; do
        $CLICKHOUSE_CLIENT -q "$1" 2>/dev/null && break
        sleep 1
    done
}

# Every key of the source is in at least one table; the counts of the rows in each table.
function show_tables()
{
    $CLICKHOUSE_CLIENT -m -q "
        SELECT 'src', count(), sum(value) FROM src;
        SELECT 'dst', count(), sum(value) FROM dst;
        SELECT 'keys in either table', uniqExact(key) FROM (SELECT key FROM src UNION ALL SELECT key FROM dst);"
}

run_when_writable "INSERT INTO src SELECT number, number FROM numbers(10)"
run_when_writable "INSERT INTO dst SELECT number + 100, number + 100 FROM numbers(2)"

for failpoint in ${failpoints}; do
    echo "-- ${failpoint}"
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
    $CLICKHOUSE_CLIENT -q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst" 2>&1 \
        | grep -o -m 1 'Simulated leadership loss between the two [a-z]* of MOVE PARTITION TO TABLE'
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
    show_tables
done

echo '-- the same after both tables are loaded from the storage again'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE src;
DETACH TABLE dst;
ATTACH TABLE src;
ATTACH TABLE dst;
"
run_when_writable "INSERT INTO src VALUES (1000, 0)"
run_when_writable "INSERT INTO dst VALUES (1001, 0)"
show_tables

echo '-- the move succeeds without the failpoints'
$CLICKHOUSE_CLIENT -q "ALTER TABLE src MOVE PARTITION 0 TO TABLE dst"
show_tables

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE src;
DROP TABLE dst;
"
