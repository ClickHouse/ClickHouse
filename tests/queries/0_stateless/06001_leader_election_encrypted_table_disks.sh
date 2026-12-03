#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Two `leader_election` tables with `table_disk` on encrypted disks that keep their files in different
# directories of one object storage disk have leases of their own. The lease is written to the object
# storage directly, not through the disk, and the object storage of an encrypted disk is the one of the
# disk under it, so the key of the lease has to include the path of the encrypted disk. With one lease
# for both tables, the second table would stay read-only for as long as the first one renews the lease.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A per-database endpoint: see `04065_leader_election_basic.sh` for why the shared `s3_plain_rewritable`
# disk is not used. Both tables name the same object storage disk, and differ in the path of the
# encrypted disk on top of it.
function create_table()
{
    local table=$1
    local directory=$2

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE ${table} (x UInt64, s String)
        ENGINE = MergeTree ORDER BY x
        SETTINGS
            disk = disk(
                type = encrypted,
                disk = disk(
                    name = '06001_le_${CLICKHOUSE_DATABASE}',
                    type = s3_plain_rewritable,
                    endpoint = 'http://localhost:11111/test/06001_le_${CLICKHOUSE_DATABASE}/',
                    access_key_id = clickhouse,
                    secret_access_key = clickhouse),
                path = '${directory}/',
                key = '1234567812345678'),
            table_disk = 1,
            leader_election = true
    "
}

# The table becomes writable once its node has acquired the lease: the insert is repeated until then
# (see `04065_leader_election_basic.sh`).
function insert_when_writable()
{
    local table=$1
    local query=$2

    local deadline=$((SECONDS + 60))
    while (( SECONDS < deadline )); do
        if $CLICKHOUSE_CLIENT -q "INSERT INTO ${table} ${query}" 2>/dev/null; then
            return
        fi
        sleep 1
    done

    echo "Table ${table} did not become writable"
    $CLICKHOUSE_CLIENT -q "INSERT INTO ${table} ${query}" 2>&1 | grep -o -m1 -E "Code: [0-9]+.*\(leader_election\)|Code: [0-9]+"
}

create_table test_leader_election_encrypted_a enc_a
insert_when_writable test_leader_election_encrypted_a "SELECT number, 'a' FROM numbers(10)"

# The first table holds its lease and keeps renewing it. The second one has to acquire a lease of its own.
create_table test_leader_election_encrypted_b enc_b
insert_when_writable test_leader_election_encrypted_b "SELECT number, 'b' FROM numbers(20)"

# Both are leaders at the same time: the first table is still writable.
insert_when_writable test_leader_election_encrypted_a "SELECT number + 10, 'a' FROM numbers(10)"

# A mutation in the directory of a `leader_election` table copies the files that it does not change
# (a hard link is made as a copy there), here through the encrypted disk.
$CLICKHOUSE_CLIENT -q "ALTER TABLE test_leader_election_encrypted_b UPDATE s = 'u' WHERE x < 5 SETTINGS mutations_sync = 1"

$CLICKHOUSE_CLIENT -q "SELECT 'a', count(), sum(x), groupUniqArray(s) FROM test_leader_election_encrypted_a"
$CLICKHOUSE_CLIENT -q "SELECT 'b', count(), sum(x), arraySort(groupUniqArray(s)) FROM test_leader_election_encrypted_b"

$CLICKHOUSE_CLIENT -q "DROP TABLE test_leader_election_encrypted_a"
$CLICKHOUSE_CLIENT -q "DROP TABLE test_leader_election_encrypted_b"
