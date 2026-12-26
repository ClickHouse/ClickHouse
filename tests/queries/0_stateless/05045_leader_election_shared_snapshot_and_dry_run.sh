#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree, no-random-detach
# Tag no-random-detach: a reattached table starts the leader election again and is read-only until it wins
# `OPTIMIZE ... DRY RUN` runs a real merge and commits the temporary merged part on the table's
# disks, bypassing the leadership check of a regular `OPTIMIZE`. For a
# `leader_election` table those disks are shared, so the command is rejected outright.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS test_leader_election_dry_run"

# A per-database endpoint (see `04065_leader_election_basic.sh` for why the shared
# `s3_plain_rewritable` disk is not used here).
# The leader-election timeouts are left at their defaults on purpose. The write-admission gate
# refuses a write whose last successful lease renewal is older than 2x
# `leader_election_heartbeat_interval`, so a 1 s interval leaves only a 2 s margin and any
# heartbeat jitter on a loaded or sanitized build turns the statements below into
# `TABLE_IS_READ_ONLY`. Shortening the interval buys nothing here: the first heartbeat is
# scheduled immediately at startup, so leadership is acquired just as fast either way, and this
# test never fails over.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE test_leader_election_dry_run (x UInt64, s String)
    ENGINE = MergeTree ORDER BY x
    SETTINGS
        disk = disk(
            name = '05045_le_${CLICKHOUSE_DATABASE}',
            type = s3_plain_rewritable,
            enable_hard_links = 0,
            metadata_snapshot_enabled = 0,
            endpoint = 'http://localhost:11111/test/05045_le_${CLICKHOUSE_DATABASE}/',
            access_key_id = clickhouse,
            secret_access_key = clickhouse),
        leader_election = true
"

# Wait until this instance becomes the leader by retrying the INSERT (no fixed sleeps).
deadline=$((SECONDS + 60))
while (( SECONDS < deadline )); do
    if $CLICKHOUSE_CLIENT -q "INSERT INTO test_leader_election_dry_run SELECT number, toString(number) FROM numbers(10)" 2>/dev/null; then
        break
    fi
    sleep 1
done
$CLICKHOUSE_CLIENT -q "INSERT INTO test_leader_election_dry_run SELECT number, toString(number) FROM numbers(10, 10)"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM test_leader_election_dry_run"

# `OPTIMIZE ... DRY RUN` is rejected even here, on the leader.
part_names=$($CLICKHOUSE_CLIENT -q "
    SELECT concat('''', arrayStringConcat(groupArray(name), ''', '''), '''')
    FROM system.parts
    WHERE database = currentDatabase() AND table = 'test_leader_election_dry_run' AND active
    FORMAT TSVRaw")
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE test_leader_election_dry_run DRY RUN PARTS ${part_names}" 2>&1 | grep -o -m1 -F "SUPPORT_IS_DISABLED"

# A regular `OPTIMIZE` on the leader still works, and the data is intact.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE test_leader_election_dry_run FINAL"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM test_leader_election_dry_run"

$CLICKHOUSE_CLIENT -q "DROP TABLE test_leader_election_dry_run"
