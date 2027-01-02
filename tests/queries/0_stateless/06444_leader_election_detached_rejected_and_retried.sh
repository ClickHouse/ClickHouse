#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-parallel
# Tag no-fasttest: requires S3
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: `leader_election` is a setting of the non-replicated `MergeTree`
# Tag no-parallel: the failpoint rejects every batch of renames of detached parts of the server

# `ATTACH PARTITION` and `DROP DETACHED PARTITION` of a table with `leader_election` are rejected after they renamed
# the first of two detached parts. The rename is taken back: both detached parts keep their names, no row is
# published, and the same `ATTACH PARTITION` succeeds when it is run again and restores all the rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk="disk(name = '${CLICKHOUSE_TEST_UNIQUE_NAME}', type = s3_plain_rewritable, metadata_snapshot_enabled = 0, endpoint = 'http://localhost:11111/test/${CLICKHOUSE_TEST_UNIQUE_NAME}/', access_key_id = clickhouse, secret_access_key = clickhouse)"
failpoint="merge_tree_leader_election_stale_lease_mid_detached_rename"

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"' EXIT

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE IF EXISTS elected;
CREATE TABLE elected (key UInt64, value UInt64) ENGINE = MergeTree PARTITION BY key % 2 ORDER BY key
SETTINGS disk = ${disk}, leader_election = 1;
SYSTEM STOP MERGES elected;
"

# Runs the query when the only node of the table is its leader.
function run_when_writable()
{
    while clickhouse_test_time_left; do
        $CLICKHOUSE_CLIENT -q "$1" 2>/dev/null && break
        sleep 1
    done
}

function detached_names()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT arrayStringConcat(groupArray(name), ',') FROM (
            SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'elected' ORDER BY name)"
}

# The rows of the table, and the detached parts compared to the two parts detached at first.
function show_table()
{
    $CLICKHOUSE_CLIENT -q "SELECT 'rows', count(), sum(value) FROM elected"
    local names
    names=$(detached_names)
    if [ -z "${names}" ]; then
        echo 'no detached parts'
    elif [ "${names}" = "${initial_names}" ]; then
        echo 'the two detached parts keep their names'
    else
        echo "unexpected detached parts: ${names}, expected: ${initial_names}"
    fi
}

# Two parts in the partition 0 and one in the partition 1.
run_when_writable "INSERT INTO elected SELECT number * 2, number * 2 FROM numbers(5)"
run_when_writable "INSERT INTO elected SELECT number * 2 + 10, number * 2 + 10 FROM numbers(5)"
run_when_writable "INSERT INTO elected VALUES (1, 1)"

$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DETACH PARTITION 0"
initial_names=$(detached_names)
$CLICKHOUSE_CLIENT -q "SELECT 'detached parts', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'elected'"
show_table

echo '-- ATTACH PARTITION is rejected after the first rename'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected ATTACH PARTITION 0" 2>&1 \
    | grep -o -m 1 'Simulated leadership loss in the middle of renaming detached part directories'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
show_table

echo '-- DROP DETACHED PARTITION is rejected after the first rename'
$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT ${failpoint}"
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected DROP DETACHED PARTITION 0 SETTINGS allow_drop_detached = 1" 2>&1 \
    | grep -o -m 1 'Simulated leadership loss in the middle of renaming detached part directories'
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT ${failpoint}"
show_table

echo '-- ATTACH PARTITION succeeds without the failpoint'
$CLICKHOUSE_CLIENT -q "ALTER TABLE elected ATTACH PARTITION 0"
show_table

echo '-- the same after the table is loaded from the storage again'
$CLICKHOUSE_CLIENT -m -q "
DETACH TABLE elected;
ATTACH TABLE elected;
"
run_when_writable "INSERT INTO elected VALUES (3, 0)"
show_table

$CLICKHOUSE_CLIENT -q "DROP TABLE elected"
