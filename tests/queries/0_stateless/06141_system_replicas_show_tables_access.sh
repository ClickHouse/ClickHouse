#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# Tag zookeeper: a ReplicatedMergeTree table registers its replica in Keeper.
# Tag no-shared-merge-tree: the rows asserted below are those of ReplicatedMergeTree tables, and the private CI rewrites that engine into SharedMergeTree.
# Tag no-replicated-database: the tables name one explicit Keeper path and one replica name, which a Replicated database would create on each of its own replicas.

# `SHOW TABLES` has level `TABLE` (docs/reference/statements/grant.mdx:552) and `system.replicas`
# holds one row per Replicated* table of the local server (docs/reference/system-tables/replicas.mdx:13).
# A user that holds the privilege neither globally nor on the database must therefore still get the
# row of a table that was granted to it by name, and get no other row: not the row of a sibling
# table of the same database, not a row for a table that is not replicated, and not a row from a
# database whose engine cannot hold a replicated table at all.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

db1="${CLICKHOUSE_DATABASE}"
db2="${CLICKHOUSE_DATABASE}_granted"
db3="${CLICKHOUSE_DATABASE}_external"
user="u_${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS ${user};
    DROP DATABASE IF EXISTS ${db2};
    DROP DATABASE IF EXISTS ${db3};
    CREATE DATABASE ${db2};
    -- An external database engine: its tables are not ClickHouse tables, so no replica lives there.
    CREATE DATABASE ${db3} ENGINE = Dictionary;

    CREATE TABLE ${db1}.rep_by_name (x UInt8)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r1') ORDER BY tuple();
    CREATE TABLE ${db1}.rep_sibling (x UInt8)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r1') ORDER BY tuple();
    CREATE TABLE ${db2}.rep_by_database (x UInt8)
        ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', 'r1') ORDER BY tuple();
    CREATE TABLE ${db1}.not_replicated (x UInt8) ENGINE = Memory;

    CREATE USER ${user} NOT IDENTIFIED;
    GRANT SELECT ON system.replicas TO ${user};
    -- One table of db1 by name, and all of db2. Nothing globally, and nothing on db1 itself.
    GRANT SHOW TABLES ON ${db1}.rep_by_name TO ${user};
    GRANT SHOW TABLES ON ${db1}.not_replicated TO ${user};
    GRANT SHOW TABLES ON ${db2}.* TO ${user};
"

# The database names are random, so every row is read through this mapping. The two derived names are
# replaced before the name they are derived from, which is a prefix of both.
db="replaceAll(replaceAll(replaceAll(database, '${db3}', 'EXTERNAL'), '${db2}', 'GRANTED'), '${db1}', 'OWN')"

echo "--- the fixture, as the administrator sees it ---"
$CLICKHOUSE_CLIENT -q "
    SELECT ${db} AS d, table FROM system.replicas
    WHERE database IN ('${db1}', '${db2}', '${db3}') ORDER BY d, table;
    SELECT engine FROM system.databases WHERE name = '${db3}';"

echo "--- without SHOW TABLES globally: only the granted tables, over every database ---"
$CLICKHOUSE_CLIENT --user="${user}" -q "
    SELECT ${db} AS d, table FROM system.replicas ORDER BY d, table;"

$CLICKHOUSE_CLIENT -q "
    DROP USER ${user};
    DROP DATABASE ${db2};
    DROP DATABASE ${db3};"
