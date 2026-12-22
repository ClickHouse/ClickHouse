#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree, no-ordinary-database
# Tag zookeeper: a Replicated*MergeTree table needs Keeper.
# Tag no-replicated-database: a Replicated database rejects an explicit UUID and warns about explicit engine arguments.
# Tag no-shared-merge-tree: the rewriting under test applies to the arguments of Replicated*MergeTree only.
# Tag no-ordinary-database: "CREATE TABLE ... UUID" needs an Atomic database.

# Before a Replicated*MergeTree definition goes into a backup it is rewritten: the table's own UUID inside the
# ZooKeeper path argument becomes the {uuid} macro again, and the path and replica name arguments are dropped
# when they are exactly default_replica_path / default_replica_name and no literal argument follows them.
# So a table restored under a new name gets a ZooKeeper path of its own instead of inheriting the original's.
# The assertion reads the definitions the backup stored. A restored definition cannot show this: CREATE puts
# the two defaults back into any Replicated*MergeTree definition that comes without them, which makes a kept
# and a dropped argument pair indistinguishable once the table exists again.
# Behaviour source: docs/reference/settings/server-settings/settings/default-replica.mdx (the two defaults
# /clickhouse/tables/{uuid}/{shard} and {replica}) and
# docs/reference/engines/table-engines/mergetree-family/replication.mdx, which says that a definition
# converted from an Ordinary database stores the path with the UUID expanded into it literally.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Every path below is keyed by a fresh UUID, so the znodes are unique even when copies of this test run together.
u_literal=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
u_other=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
u_version=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
u_graphite=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")
u_both=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT --query "
-- The rewriting compares the stored arguments with these two server settings.
SELECT name, value FROM system.server_settings
    WHERE name IN ('default_replica_path', 'default_replica_name') ORDER BY name;

-- Both arguments are the defaults and nothing follows them: both can go.
CREATE TABLE both_defaults UUID '$u_both' (k UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}') ORDER BY k;
-- The path spells the table's own UUID out, the shape a definition converted from an Ordinary database has.
CREATE TABLE uuid_in_path UUID '$u_literal' (k UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/$u_literal/{shard}', '{replica}') ORDER BY k;
-- The default path, but a replica name that is not the default: the arguments have to stay.
CREATE TABLE other_replica UUID '$u_other' (k UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{uuid}/{shard}', 'r_other') ORDER BY k;
-- Both defaults, followed by a third argument that is a column name: the two defaults can still go.
CREATE TABLE version_column UUID '$u_version' (k UInt64, ver UInt64)
    ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/{uuid}/{shard}', '{replica}', ver) ORDER BY k;
-- The defaults are injected here, and the third argument is a literal: the arguments have to stay.
CREATE TABLE graphite_section UUID '$u_graphite' (Path String, Time DateTime, Value Float64, Version UInt64)
    ENGINE = ReplicatedGraphiteMergeTree('graphite_rollup') ORDER BY (Path, Time);

INSERT INTO both_defaults VALUES (9);
INSERT INTO uuid_in_path VALUES (1);
INSERT INTO other_replica VALUES (2);
INSERT INTO version_column VALUES (3, 1);
INSERT INTO graphite_section VALUES ('p', '2020-01-01 00:00:00', 4, 1);

BACKUP TABLE both_defaults, TABLE uuid_in_path, TABLE other_replica, TABLE version_column,
    TABLE graphite_section TO Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME') FORMAT Null;
"

# The engine clause of every definition the backup stored, with the database name masked back into its macro.
# A backup keeps one metadata file per table, as a plain CREATE statement; only the engine clause is read from
# it, so the randomized MergeTree settings behind ORDER BY do not reach the output.
backups_dir=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = 'backups'")
meta_dir="${backups_dir}${CLICKHOUSE_TEST_UNIQUE_NAME}/metadata/${CLICKHOUSE_DATABASE}"
for table in both_defaults graphite_section other_replica uuid_in_path version_column; do
    engine=$(sed -n "s/.* ENGINE = \(.*\) ORDER BY .*/\1/p" "${meta_dir}/${table}.sql" \
        | sed "s/${CLICKHOUSE_DATABASE}/{database}/g")
    printf '%s\t%s\n' "${table}" "${engine}"
done

$CLICKHOUSE_CLIENT --query "
-- The two definitions the rewriting changed are restored under new names while the originals stay in place,
-- so a restored table that had reused the original's ZooKeeper path could not have been created at all.
RESTORE TABLE uuid_in_path AS uuid_in_path_restored, TABLE version_column AS version_column_restored
    FROM Disk('backups', '$CLICKHOUSE_TEST_UNIQUE_NAME') FORMAT Null;

-- Each of them owns a path built from its own UUID, and neither took the original's UUID over.
SELECT t.name, position(r.zookeeper_path, toString(t.uuid)) > 0, r.zookeeper_path LIKE '%$u_literal%'
    FROM system.tables AS t JOIN system.replicas AS r
        ON t.database = r.database AND t.name = r.table
    WHERE t.database = currentDatabase() AND endsWith(t.name, '_restored') ORDER BY t.name;
-- The rows came back too.
SELECT (SELECT sum(k) FROM uuid_in_path_restored), (SELECT sum(k) FROM version_column_restored);

DROP TABLE both_defaults SYNC;
DROP TABLE uuid_in_path SYNC;
DROP TABLE other_replica SYNC;
DROP TABLE version_column SYNC;
DROP TABLE graphite_section SYNC;
DROP TABLE uuid_in_path_restored SYNC;
DROP TABLE version_column_restored SYNC;
"
