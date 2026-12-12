#!/usr/bin/env bash

# A materialized view hidden behind an `Alias` writes into another `Alias` of the destination table, so its sink
# is an `AliasSink` created by the nested INSERT only during the execution, possibly after a sibling branch with
# looser limits has made the `Too many parts` decision of the destination. With `materialized_views_ignore_errors`
# the check of the hidden view, which runs with the limits of its `SQL SECURITY` definer, must still reject the
# hidden view: whichever branch starts first, it does not write, and the sibling branch does.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06070_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password SETTINGS parts_to_throw_insert = 1;

    CREATE TABLE t_06070_dst (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1000;
    SYSTEM STOP MERGES t_06070_dst;
    CREATE TABLE t_06070_dst_alias ENGINE = Alias('t_06070_dst');

    CREATE TABLE t_06070_hidden (n UInt64) ENGINE = Null;
    CREATE TABLE t_06070_alias ENGINE = Alias('t_06070_hidden');
    CREATE TABLE t_06070_src (n UInt64) ENGINE = Null;

    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06070_hidden TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_06070_dst_alias TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_06070_dst TO $user;

    CREATE MATERIALIZED VIEW t_06070_mv_hidden TO t_06070_dst_alias DEFINER = $user SQL SECURITY DEFINER
        AS SELECT n + 1000 AS n FROM t_06070_hidden;
    CREATE MATERIALIZED VIEW t_06070_mv_direct TO t_06070_dst AS SELECT n FROM t_06070_src;
    CREATE MATERIALIZED VIEW t_06070_mv_alias TO t_06070_alias AS SELECT n FROM t_06070_src;

    INSERT INTO t_06070_dst VALUES (100);
"

# Both orders of the branches: the hidden view never writes, the direct branch always does.
for parallel in 0 1
do
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
        INSERT INTO t_06070_src SETTINGS materialized_views_ignore_errors = 1, parallel_view_processing = $parallel,
            max_insert_threads = 1 VALUES ($parallel + 1);
    "
done

$CLICKHOUSE_CLIENT -q "
    SELECT n FROM t_06070_dst ORDER BY n;

    DROP TABLE t_06070_mv_alias;
    DROP TABLE t_06070_mv_direct;
    DROP TABLE t_06070_mv_hidden SYNC;
    DROP TABLE t_06070_src;
    DROP TABLE t_06070_alias;
    DROP TABLE t_06070_hidden;
    DROP TABLE t_06070_dst_alias;
    DROP TABLE t_06070_dst;
    DROP USER $user;
"
