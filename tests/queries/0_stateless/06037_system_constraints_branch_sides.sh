#!/usr/bin/env bash
# Conditions in ConstraintsSource::generate (src/Storages/System/StorageSystemConstraints.cpp)
# that the suite only ever takes one way:
#   * a query that does not ask for the `table` column, so its mask entry is 0;
#   * max_block_size = 1, so a block fills in the middle of a database and the next
#     block resumes the saved tables iterator instead of opening a new one, and a
#     block also fills in the middle of the temporary-table phase: the two temporary
#     tables land in two blocks and each is listed exactly once;
#   * a query with no condition on `table` that still lists the temporary tables;
#   * a user that may see one table of the database but not the other one.
# Expected behaviour, docs/reference/system-tables/constraints.mdx: one row per
# constraint; constraints of a temporary table are visible only in the session that
# created it and carry an empty `database`. The row count is asserted with a block
# that holds every row, so the block boundary stays invisible to the reader.
# `SHOW TABLES` is a privilege of level `TABLE` (docs/reference/statements/grant.mdx),
# so a user granted it on one table of a database sees that table only.
# max_block_size is pinned in every query: the suite randomizes it and the point of
# the test is the block boundary.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

one_table_user="u_${CLICKHOUSE_DATABASE}"

# One client call, so the temporary table still exists for the SELECTs of the same session.
${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP TABLE IF EXISTS t_one, t_two;
    DROP USER IF EXISTS ${one_table_user};

    CREATE TABLE t_one (a UInt8, b UInt8, CONSTRAINT c_a CHECK a < 10, CONSTRAINT c_b ASSUME b > 0) ENGINE = Memory;
    CREATE TABLE t_two (x UInt8, CONSTRAINT c_x CHECK x > 0) ENGINE = Memory;
    CREATE TEMPORARY TABLE tmp_one (y UInt8, CONSTRAINT c_y CHECK y > 0);
    CREATE TEMPORARY TABLE tmp_two (z UInt8, CONSTRAINT c_z ASSUME z < 100);

    SELECT 'one row per constraint of the database, in blocks of one row';
    SELECT name FROM system.constraints WHERE database = currentDatabase() ORDER BY name
        SETTINGS max_block_size = 1;

    SELECT 'their number, unchanged by a block that holds them all';
    SELECT count() FROM system.constraints WHERE database = currentDatabase()
        SETTINGS max_block_size = 1000;

    SELECT 'the two temporary tables of this session, each once, with an empty database';
    SELECT empty(database), table, name, type FROM system.constraints WHERE database = ''
        ORDER BY table SETTINGS max_block_size = 1;

    CREATE USER ${one_table_user} NOT IDENTIFIED;
    GRANT SELECT ON system.constraints TO ${one_table_user};
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.t_one TO ${one_table_user};
"

echo 'a user that may see t_one but not t_two sees the constraints of t_one only'
${CLICKHOUSE_CLIENT} --user="${one_table_user}" --query "
    SELECT table, name, type FROM system.constraints WHERE database = currentDatabase()
        ORDER BY table, name SETTINGS max_block_size = 1;
"

${CLICKHOUSE_CLIENT} --multiquery --query "
    DROP USER ${one_table_user};
    DROP TABLE t_one, t_two;
"
