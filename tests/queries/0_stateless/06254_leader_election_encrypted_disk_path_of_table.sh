#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# An encrypted disk takes a path that starts with the path of the disk for a path that is already inside it.
# The directory of a table with such a path is not the path of the table inside the root of the disk, where
# the lease of `leader_election` is kept, so another table could write to the same directory under another
# lease. Such a table is refused.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The first component of the paths of the tables of the database: `store/` in `Atomic`, `data/` in `Ordinary`.
if [[ $($CLICKHOUSE_CLIENT -q "SELECT engine FROM system.databases WHERE name = currentDatabase()") == "Ordinary" ]]; then
    path_of_tables="data/"
else
    path_of_tables="store/"
fi

# A per-database endpoint: see `04065_leader_election_basic.sh` for why the shared `s3_plain_rewritable` disk is not used.
function create_table()
{
    local path_of_disk=$1

    $CLICKHOUSE_CLIENT -q "
        CREATE TABLE test_leader_election_encrypted_path (x UInt64)
        ENGINE = MergeTree ORDER BY x
        SETTINGS
            disk = disk(
                type = encrypted,
                disk = disk(
                    name = '06254_le_${CLICKHOUSE_DATABASE}',
                    type = s3_plain_rewritable,
                    endpoint = 'http://localhost:11111/test/06254_le_${CLICKHOUSE_DATABASE}/',
                    access_key_id = clickhouse,
                    secret_access_key = clickhouse),
                path = '${path_of_disk}',
                key = '1234567812345678'),
            leader_election = true
    " 2>&1 | grep -o -m1 -E "BAD_ARGUMENTS|Code: [0-9]+"
}

echo "the path of the disk is the beginning of the path of the table"
create_table "${path_of_tables}"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE test_leader_election_encrypted_path"

echo "another path of the disk"
create_table "enc/"
$CLICKHOUSE_CLIENT -q "EXISTS TABLE test_leader_election_encrypted_path"

$CLICKHOUSE_CLIENT -q "DROP TABLE test_leader_election_encrypted_path"
