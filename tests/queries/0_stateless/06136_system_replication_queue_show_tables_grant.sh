#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag zookeeper: the fixture needs ReplicatedMergeTree tables, which need a Keeper.
# Tag no-shared-merge-tree: SharedMergeTree replicas share the data, so a stopped fetch leaves no GET_PART entry behind.
# Tag no-replicated-database: it replaces the ZooKeeper path and the replica name, so the two tables of a database would not be replicas of one shard.
# Tag no-simple-replicated-merge-tree: `SimpleReplicatedMergeTree` has no replication queue, so its tables have no entries in `system.replication_queue`.

# `system.replication_queue` applies the `SHOW TABLES` privilege to every row it returns: a user
# without the global privilege sees a queue entry only when it holds `SHOW TABLES` on the whole
# database, or on that very table. `SHOW TABLES` has the level `TABLE` and is implied by any other
# privilege on the object (docs/reference/statements/grant.mdx, section SHOW). The table "contains
# information about tasks from replication queues" of the replicated tables of the server
# (docs/reference/system-tables/replication_queue.mdx), where a part that a replica still has to
# download has the type `GET_PART`. An external database (here the `Dictionary` engine) cannot hold
# a replicated table at all, so it is skipped before any table of it is resolved.
#
# The restricted user reads the table without a condition on `database`, so one query enumerates
# every database and takes the per-database and the per-table decision in the same block: the
# database-wide grant skips the per-table check, the single-table grant turns it on and keeps only
# the granted row.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db_full="${CLICKHOUSE_DATABASE}_full"   # the user holds SHOW TABLES on the whole database
db_part="${CLICKHOUSE_DATABASE}_part"   # the user holds SHOW TABLES on one of its three tables
db_ext="${CLICKHOUSE_DATABASE}_ext"   # an external database: it can never hold a replicated table
reader="reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The randomizer sets `insert_keeper_fault_injection_probability`; a retried insert would commit a
# second part and with it a second queue entry.
client="${CLICKHOUSE_CLIENT} --insert_keeper_fault_injection_probability=0"

# Each shard gets exactly one part, written by a replica whose fetches still run: it executes its
# own log entry as a no-op and `SYSTEM SYNC REPLICA` waits for that, so only the replicas with
# stopped fetches keep a `GET_PART` entry. One part per shard also rules out any merge entry.
${client} <<EOL
DROP USER IF EXISTS ${reader};
CREATE DATABASE ${db_full} ENGINE = Atomic;
CREATE DATABASE ${db_part} ENGINE = Atomic;
CREATE DATABASE ${db_ext} ENGINE = Dictionary;
CREATE TABLE ${db_full}.a1 (x UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY x;
CREATE TABLE ${db_full}.a2 (x UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY x;
CREATE TABLE ${db_part}.visible (x UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY x;
CREATE TABLE ${db_part}.hidden (x UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY x;
CREATE TABLE ${db_part}.writer (x UInt32) ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') ORDER BY x;
SYSTEM STOP FETCHES ${db_full}.a2;
SYSTEM STOP FETCHES ${db_part}.visible;
SYSTEM STOP FETCHES ${db_part}.hidden;
INSERT INTO ${db_full}.a1 VALUES (1);
INSERT INTO ${db_part}.writer VALUES (1);
SYSTEM SYNC REPLICA ${db_full}.a1;
SYSTEM SYNC REPLICA ${db_part}.writer;
SYSTEM SYNC REPLICA ${db_full}.a2 PULL;
SYSTEM SYNC REPLICA ${db_part}.visible PULL;
SYSTEM SYNC REPLICA ${db_part}.hidden PULL;
CREATE USER ${reader} IDENTIFIED WITH no_password;
GRANT SELECT ON system.replication_queue TO ${reader};
GRANT SHOW TABLES ON ${db_full}.* TO ${reader};
GRANT SHOW TABLES ON ${db_part}.visible TO ${reader};
EOL

columns="if(database = '${db_full}', 'db_full', 'db_part') AS db, table, type"

echo "=== the default user holds the global privilege: every queue entry of the two databases ==="
${client} -q "SELECT ${columns} FROM system.replication_queue
    WHERE database IN ('${db_full}', '${db_part}') ORDER BY db, table"

echo "=== the external database holds no replicated table ==="
${client} -q "SELECT count() FROM system.replication_queue WHERE database = '${db_ext}'"

# The restricted user needs a session of its own; the HTTP interface gives it one.
echo "=== granted on one whole database and on one table of the other ==="
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -H "X-ClickHouse-User: ${reader}" \
    -d "SELECT ${columns} FROM system.replication_queue ORDER BY db, table"

${client} -q "DROP USER ${reader}"
${client} -q "DROP DATABASE ${db_ext}"
${client} -q "DROP DATABASE ${db_full}"
${client} -q "DROP DATABASE ${db_part}"
