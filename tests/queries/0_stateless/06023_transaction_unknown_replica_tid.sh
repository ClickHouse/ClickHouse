#!/usr/bin/env bash
# Tags: no-ordinary-database, no-replicated-database, no-shared-merge-tree, no-object-storage
# Tag no-ordinary-database: a transaction refuses a table of an Ordinary database (MergeTreeTransaction::checkNotOrdinaryDatabase throws NOT_IMPLEMENTED).
# Tag no-replicated-database: there ATTACH TABLE runs as replicated DDL, which recreates the table instead of reloading the part prepared below.
# Tag no-shared-merge-tree: SharedMergeTree keeps part metadata in Keeper and cannot use the custom local disk this test defines.
# Tag no-object-storage: those runs replace the disk of a MergeTree table, so the part would not land in the local directory below.

# Specification: TransactionSession::isTIDInvalid, src/Interpreters/TransactionSession.cpp. A TID
# whose host_id is neither our own replica nor a replica of the cached replica map is treated as
# alive ("Usually bootstrap lag. loadReplicaMap re-checks and warns if it is not."), so
# VersionMetadata::tryGetCSN reports the CSN of that transaction as unknown instead of rolled back.
# The part is therefore kept with an unresolved creation instead of being loaded as Outdated, and
# it stays invisible to transactions until the session state of that replica is known.
# A one-server test cannot mint a TID of another replica, but it can load one: the part is prepared
# with a txn_version.txt in the format of VersionInfo::writeToBuffer
# (src/Interpreters/MergeTreeTransaction/VersionInfo.cpp) and read back by ATTACH TABLE, which
# resolves the CSN in MergeTreeData::loadDataPart.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The table lives on a local disk that this test defines, so the part is a plain directory whatever
# the server's default storage is, and only files this test created itself are written.
DISK_ROOT="${CLICKHOUSE_DISKS_FILES}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# A server UUID is a random UUIDv4, so this one is the UUID of no replica of the test server.
REPLICA="00000000-0000-4000-8000-0000ffff0001"
# start_csn 33 is the first CSN above the reserved range (Tx::MaxReservedCSN) and local_tid 33 is
# above Tx::MaxReservedLocalTID, so this is a regular transactional TID and not one of the
# non-transactional sentinels. session_node_version 1 is what a replica carries once its _session
# node has been bumped. creation_csn 0 is Tx::UnknownCSN: the creating transaction is unresolved.
TID="(33, 33, '${REPLICA}', 1)"

# DETACH SYNC in the same session: the metadata of a loaded part is validated against the file on
# disk while the table lives, so the rewrite below must not race that check.
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_unknown_replica;
    CREATE TABLE t_unknown_replica (n Int64) ENGINE = MergeTree ORDER BY n
        SETTINGS disk = disk(type = local, path = '${DISK_ROOT}/'),
                 old_parts_lifetime = 3600, merge_tree_clear_old_parts_interval_seconds = 100000;
    INSERT INTO t_unknown_replica SETTINGS async_insert = 0, wait_for_async_insert = 1 VALUES (1);
    DETACH TABLE t_unknown_replica SYNC;
"

# store/<prefix>/<table uuid>/<part>, the only part directory of the disk. `detached` sits at the
# same depth and is the only other directory there.
part_dir=$(find "${DISK_ROOT}/store" -mindepth 3 -maxdepth 3 -type d ! -name detached)
cat > "${part_dir}/txn_version.txt" <<EOF
version: 1
storing_version: 1
creation_tid: (33, 33, ${REPLICA}, 1)
creation_csn: 0
removal_tid: (0, 0, 00000000-0000-0000-0000-000000000000)
removal_csn: 0
EOF
$CLICKHOUSE_CLIENT -q "ATTACH TABLE t_unknown_replica; SYSTEM STOP MERGES t_unknown_replica"

# The part is kept: an invalid TID would have resolved to Tx::RolledBackCSN and the part would have
# been loaded as Outdated instead.
$CLICKHOUSE_CLIENT -q "
    SELECT 'active parts', count() FROM system.parts
        WHERE database = currentDatabase() AND table = 't_unknown_replica' AND active;
    SELECT 'tid kept, creation unresolved', creation_tid = ${TID}, creation_csn = 0
        FROM system.parts
        WHERE database = currentDatabase() AND table = 't_unknown_replica' AND active;
    SELECT 'rows outside a transaction', count() FROM t_unknown_replica;
"

# A transaction does not see a part whose creation is unresolved, while the table stays writable and
# the transaction sees what it writes itself.
# Both inserts pin async_insert = 0 and wait_for_async_insert = 1: an asynchronous insert inside a
# transaction is rejected with NOT_IMPLEMENTED ("Async inserts inside transactions are not
# supported", src/Interpreters/executeQuery.cpp), and an unawaited asynchronous insert would not
# have flushed the part before the DETACH above. Stress runs enable both settings.
$CLICKHOUSE_CLIENT -q "
    BEGIN TRANSACTION;
    SELECT 'rows inside a transaction', count() FROM t_unknown_replica;
    INSERT INTO t_unknown_replica SETTINGS async_insert = 0, wait_for_async_insert = 1 VALUES (2);
    SELECT 'rows after own insert', count() FROM t_unknown_replica;
    COMMIT;
"

$CLICKHOUSE_CLIENT -q "
    SELECT 'rows after commit', count() FROM t_unknown_replica;
    DROP TABLE t_unknown_replica;
"
