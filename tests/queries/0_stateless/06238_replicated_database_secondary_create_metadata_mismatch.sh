#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# Tag zookeeper: the DDL log of the `Replicated` database and the table metadata live in Keeper.
# Tag no-replicated-database: the test creates and drops its own `Replicated` databases and names
#   the replica of its `ReplicatedMergeTree` table explicitly, which a second test replica repeats.
# Tag no-shared-merge-tree: the test is about the `metadata` node that `ReplicatedMergeTree` keeps
#   in Keeper; `SharedMergeTree` does not take the engine arguments the test gives.

# A `Replicated` database replicates "metadata via DDL log being written to ZooKeeper and executed
# on all of the replicas for a given database" (docs/reference/engines/database-engines/replicated.mdx).
# A replica therefore re-executes a `CREATE TABLE` that another replica wrote to the log, and by then
# the table may have been altered: the second replica is created against newer metadata than its own
# `CREATE` describes. That is accepted, not refused -- "Allow structure mismatch for secondary queries
# from Replicated database. It may happen if the table was altered just after creation. Metadata will
# be updated in cloneMetadataIfNeeded(...)", at the `checkTableStructure` call in
# `StorageReplicatedMergeTree::StorageReplicatedMergeTree`.
# The test drives all five comparisons of `ReplicatedMergeTreeTableMetadata::checkEquals` into that
# tolerant branch at once and asserts that the replica is usable afterwards.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A reversed sorting key makes `MODIFY ORDER BY a` refuse to flip `a` back to ASC, so the
# mismatch could not be built; the test needs the plain ascending key it writes itself.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --force_primary_key_reverse_order=0"

DB1="${CLICKHOUSE_DATABASE}_1"
DB2="${CLICKHOUSE_DATABASE}_2"
ZK_DB="/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/db"

COLUMNS="(a UInt64, b UInt64, c UInt64, dt Date, CONSTRAINT ck CHECK b < 1000, PROJECTION p (SELECT c ORDER BY c))"
DEFINITION="PRIMARY KEY a ORDER BY (a, c) SAMPLE BY a TTL dt + INTERVAL 1 MONTH
            SETTINGS index_granularity = 8192, index_granularity_bytes = 10485760"

# The second replica of the database is parked before the table is created, so that it replays the
# `CREATE TABLE` later. Its DDL log pointer stays where it is while it is detached.
$CLICKHOUSE_CLIENT -q "CREATE DATABASE $DB2 ENGINE = Replicated('$ZK_DB', 's1', 'r2')"
$CLICKHOUSE_CLIENT -q "DETACH DATABASE $DB2"

$CLICKHOUSE_CLIENT -q "CREATE DATABASE $DB1 ENGINE = Replicated('$ZK_DB', 's1', 'r1')"
# `{shard}` and `{replica}` of a table in a `Replicated` database are the shard and the replica name
# of that database, so both database replicas name the same table in Keeper and `sibling` can too.
$CLICKHOUSE_CLIENT --distributed_ddl_output_mode none_only_active --database_replicated_allow_replicated_engine_arguments 3 \
    -q "CREATE TABLE $DB1.t $COLUMNS
        ENGINE = ReplicatedMergeTree('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/tbl/{shard}', '{replica}') $DEFINITION"

# A replica of the same table outside the database: it keeps the table in Keeper alive when the
# first database replica goes away, and it is the one that alters the metadata.
$CLICKHOUSE_CLIENT -q "CREATE TABLE sibling $COLUMNS
    ENGINE = ReplicatedMergeTree('/test/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/tbl/s1', 'sibling') $DEFINITION"

# Strip the sampling expression, the sorting key suffix, the TTL, the projection and the constraint
# from the metadata node in Keeper. None of the five is part of the `CREATE` that is in the DDL log.
$CLICKHOUSE_CLIENT -q "ALTER TABLE sibling MODIFY ORDER BY a, DROP PROJECTION p, DROP CONSTRAINT ck"
$CLICKHOUSE_CLIENT -q "ALTER TABLE sibling REMOVE SAMPLE BY"
$CLICKHOUSE_CLIENT -q "ALTER TABLE sibling REMOVE TTL"

# Release the name and the replica of the first database replica, then let the parked one catch up.
$CLICKHOUSE_CLIENT -q "DROP DATABASE $DB1 SYNC"
$CLICKHOUSE_CLIENT -q "ATTACH DATABASE $DB2"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC DATABASE REPLICA $DB2"

# Creating the table only waits for the first attempt to activate its replica ("It only means that
# an attempt to startup replication was made", `StorageReplicatedMergeTree::startupImpl`). A first
# attempt that fails leaves the table readonly, and `ReplicatedMergeTreeRestartingThread` repeats it
# after 100 ms. Wait for an active replica, because `SYSTEM SYNC REPLICA` refuses a readonly one.
# The round trip of each query paces the loop, so it needs no wait of its own.
for _ in $(seq 1 100); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = '$DB2' AND table = 't'")" = "0" ] && break
done

$CLICKHOUSE_CLIENT -q "SHOW TABLES FROM $DB2"

# The replica that was created against the newer metadata replicates.
$CLICKHOUSE_CLIENT -q "INSERT INTO sibling VALUES (1, 1, 1, '2100-01-01'), (2, 2, 2, '2100-01-02'), (3, 3, 3, '2100-01-03')"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA $DB2.t"
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(a), max(dt) FROM $DB2.t"

# Both replicas end up with the metadata that is in Keeper: one distinct key description.
$CLICKHOUSE_CLIENT -q "
    SELECT countDistinct((sorting_key, sampling_key, primary_key)), any(sorting_key), any(sampling_key)
    FROM system.tables
    WHERE (database = '$DB2' AND name = 't') OR (database = currentDatabase() AND name = 'sibling')"

$CLICKHOUSE_CLIENT -q "DROP TABLE sibling SYNC"
$CLICKHOUSE_CLIENT -q "DROP DATABASE $DB2 SYNC"
