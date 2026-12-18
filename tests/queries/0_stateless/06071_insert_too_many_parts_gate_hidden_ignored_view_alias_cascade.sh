#!/usr/bin/env bash

# A materialized view hidden behind an `Alias` writes into another `Alias`, of a `Null` table with its own view,
# which writes into the destination table with the limits of its `SQL SECURITY` definer. The sink of that view is
# created by the nested INSERT of the `AliasSink` only during the execution, possibly after a sibling branch with
# looser limits has made the `Too many parts` decision of the destination. With `materialized_views_ignore_errors`
# the check of that view must still reject it: whichever branch starts first, the hidden cascade does not write,
# and the sibling branches do.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06071_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password SETTINGS parts_to_throw_insert = 1;

    CREATE TABLE t_06071_dst (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1000;
    SYSTEM STOP MERGES t_06071_dst;

    CREATE TABLE t_06071_mid (n UInt64) ENGINE = Null;
    CREATE TABLE t_06071_mid_alias ENGINE = Alias('t_06071_mid');
    CREATE TABLE t_06071_hidden (n UInt64) ENGINE = Null;
    CREATE TABLE t_06071_hidden_alias ENGINE = Alias('t_06071_hidden');
    CREATE TABLE t_06071_src_1 (n UInt64) ENGINE = Null;
    CREATE TABLE t_06071_src_2 (n UInt64) ENGINE = Null;

    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06071_mid TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_06071_dst TO $user;

    CREATE MATERIALIZED VIEW t_06071_mv_final TO t_06071_dst DEFINER = $user SQL SECURITY DEFINER
        AS SELECT n + 2000 AS n FROM t_06071_mid;
    CREATE MATERIALIZED VIEW t_06071_mv_hidden TO t_06071_mid_alias AS SELECT n + 1000 AS n FROM t_06071_hidden;
    CREATE MATERIALIZED VIEW t_06071_mv_alias_1 TO t_06071_hidden_alias AS SELECT n FROM t_06071_src_1;
    CREATE MATERIALIZED VIEW t_06071_mv_direct_1 TO t_06071_dst AS SELECT n FROM t_06071_src_1;
    CREATE MATERIALIZED VIEW t_06071_mv_direct_2 TO t_06071_dst AS SELECT n FROM t_06071_src_2;
    CREATE MATERIALIZED VIEW t_06071_mv_alias_2 TO t_06071_hidden_alias AS SELECT n FROM t_06071_src_2;

    INSERT INTO t_06071_dst VALUES (100);
"

# Both orders of the branches: the hidden cascade never writes, the direct branch always does.
for src in 1 2
do
    for parallel in 0 1
    do
        $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
            INSERT INTO t_06071_src_$src SETTINGS materialized_views_ignore_errors = 1, parallel_view_processing = $parallel,
                max_insert_threads = 1 VALUES ($src * 10 + $parallel);
        "
    done
done

$CLICKHOUSE_CLIENT -q "
    SELECT n FROM t_06071_dst ORDER BY n;

    DROP TABLE t_06071_mv_alias_2;
    DROP TABLE t_06071_mv_direct_2;
    DROP TABLE t_06071_mv_direct_1;
    DROP TABLE t_06071_mv_alias_1;
    DROP TABLE t_06071_mv_hidden;
    DROP TABLE t_06071_mv_final SYNC;
    DROP TABLE t_06071_src_2;
    DROP TABLE t_06071_src_1;
    DROP TABLE t_06071_hidden_alias;
    DROP TABLE t_06071_hidden;
    DROP TABLE t_06071_mid_alias;
    DROP TABLE t_06071_mid;
    DROP TABLE t_06071_dst;
    DROP USER $user;
"
