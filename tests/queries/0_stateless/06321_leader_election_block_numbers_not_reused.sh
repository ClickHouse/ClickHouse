#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# no-fasttest: needs S3.
# no-replicated-database, no-shared-merge-tree: `leader_election` is a feature of the plain `MergeTree` on an own disk.

# Under `leader_election`, a block number, and with it the name of a part, is never assigned twice. The counter
# of block numbers is in the memory of the leader, and the parts in the storage do not tell how far it went when
# the parts with the highest numbers are already removed. So the lease records up to which block number the
# leader may assign, and the next leader continues above it. Here the next leader is the same server after
# a re-attach of the table: its first block number is above the reservation of the previous lease, not the
# number that follows the parts in the storage.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t_le_block_numbers"

# The intervals are short, because the re-attached table waits for `leader_election_session_timeout` before it
# takes the lease of its previous instance. Every write below is retried until the table is the writable leader.
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE t_le_block_numbers (x UInt64)
    ENGINE = MergeTree ORDER BY x
    SETTINGS
        disk = disk(
            name = '06321_le_${CLICKHOUSE_DATABASE}',
            type = s3_plain_rewritable,
            enable_hard_links = 0,
            metadata_snapshot_enabled = 0,
            endpoint = 'http://localhost:11111/test/06321_le_${CLICKHOUSE_DATABASE}/',
            access_key_id = clickhouse,
            secret_access_key = clickhouse),
        leader_election = true,
        leader_election_heartbeat_interval = 1,
        leader_election_session_timeout = 3
"

function insert_when_leader()
{
    local deadline=$((SECONDS + 120))
    while (( SECONDS < deadline )); do
        if $CLICKHOUSE_CLIENT -q "INSERT INTO t_le_block_numbers VALUES ($1)" 2>/dev/null; then
            return
        fi
        sleep 0.5
    done
    echo "The table did not become the writable leader"
}

function max_block_number_is_above_reservation()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT max(max_block_number) > 1000 FROM system.parts
        WHERE database = currentDatabase() AND table = 't_le_block_numbers' AND active"
}

insert_when_leader 1
echo "the first leader: $(max_block_number_is_above_reservation)"

$CLICKHOUSE_CLIENT -q "DETACH TABLE t_le_block_numbers SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE t_le_block_numbers"

insert_when_leader 2
echo "the next leader: $(max_block_number_is_above_reservation)"

$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM t_le_block_numbers"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_le_block_numbers"
