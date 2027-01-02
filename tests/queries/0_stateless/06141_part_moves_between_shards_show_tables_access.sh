#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-simple-replicated-merge-tree
# Tag zookeeper: ReplicatedMergeTree and the part move entries live in Keeper.
# Tag no-shared-merge-tree: SharedMergeTree does not move parts between shards.
# Tag no-simple-replicated-merge-tree: `MOVE PARTITION TO SHARD` is not supported
# Tag no-replicated-database: the tables name their Keeper path and replica themselves, which a
# Replicated database assigns instead.

# `system.part_moves_between_shards` reports the queued "MOVE PART ... TO SHARD" of the replicated
# tables of the server (docs/reference/system-tables/part_moves_between_shards.mdx). Building it
# walks the whole database catalog, so it has to decide per database and per table what the current
# user may be shown. `SHOW TABLES` is a table-level privilege and "a user has the SHOW privilege if
# it has any other privilege concerning the specified table ... or database"
# (docs/reference/statements/grant.mdx), so a user without a server-wide `SHOW TABLES` must be shown
# a table only when a grant covers its database or that table itself. A database that cannot hold
# replicated tables at all is left out before any of its tables is resolved.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
shown_db="${db}_shown"
ext_db="${db}_ext"
user="u_${db}"

# A `Filesystem` database is external: it holds no ClickHouse tables at all. A relative path
# resolves inside user_files, which the server has already created.
#
# `t_denied` and `t_shown` each queue a move of their own part to the other one's shard, so each is
# a replicated table with exactly one entry to report. Neither replica may become a leader, so
# `PartMovesBetweenShardsOrchestrator::step()` never runs: both entries stay queued for the whole
# test and nothing advances in the background.
settings="part_moves_between_shards_enable = 1, assign_part_uuids = 1, replicated_can_become_leader = 0"

$CLICKHOUSE_CLIENT -q "
CREATE DATABASE $ext_db ENGINE = Filesystem('.');
CREATE DATABASE $shown_db;
CREATE TABLE $db.t_denied (id UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/denied', 'r1')
    ORDER BY id SETTINGS $settings;
CREATE TABLE $shown_db.t_shown (id UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/shown', 'r1')
    ORDER BY id SETTINGS $settings;
INSERT INTO $db.t_denied VALUES (1);
INSERT INTO $shown_db.t_shown VALUES (2);
"

part_denied=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts
    WHERE database = '$db' AND table = 't_denied' AND active")
part_shown=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts
    WHERE database = '$shown_db' AND table = 't_shown' AND active")

# The user is granted the read of the system table and `SHOW TABLES` on one of the two databases.
# It gets nothing at all on the other one, not even on a single table of it.
$CLICKHOUSE_CLIENT -q "
ALTER TABLE $db.t_denied MOVE PART '$part_denied'
    TO SHARD '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/shown';
ALTER TABLE $shown_db.t_shown MOVE PART '$part_shown'
    TO SHARD '/clickhouse/$CLICKHOUSE_TEST_ZOOKEEPER_PREFIX/denied';
CREATE USER $user;
GRANT SELECT ON system.part_moves_between_shards TO $user;
GRANT SHOW TABLES ON $shown_db.* TO $user;
"

# In range: the `Filesystem` database really is the external one that the walk has to leave out.
$CLICKHOUSE_CLIENT -q "SELECT is_external FROM system.databases WHERE name = '$ext_db'"

# Every read is scoped to this test's own databases, so no other test's replicated table can answer
# for them and this test disturbs none. The database of a row is reported by its role rather than by
# its generated name.
moves="SELECT if(database = '$db', 'own', 'shown') AS role, table
    FROM system.part_moves_between_shards WHERE database IN ('$db', '$shown_db', '$ext_db')
    ORDER BY role, table"

# A user with a server-wide `SHOW TABLES` is shown both tables: the full answer the two restricted
# reads below are measured against.
$CLICKHOUSE_CLIENT -q "$moves"

# The restricted user holds `SHOW TABLES` on one database and nothing on the other, so only the
# table of the granted database is left.
$CLICKHOUSE_CLIENT --user "$user" -q "$moves"

# A grant on that single table confers `SHOW TABLES` on it and brings it back, while the database
# around it still never becomes visible as a whole.
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON $db.t_denied TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$moves"

$CLICKHOUSE_CLIENT -q "
DROP TABLE $db.t_denied SYNC;
DROP TABLE $shown_db.t_shown SYNC;
DROP DATABASE $shown_db;
DROP DATABASE $ext_db;
DROP USER $user;
"
