#!/usr/bin/env bash

# With `materialized_views_ignore_errors` the nested INSERT behind an `Alias` runs the whole cascade of views
# with the errors ignored, and the sink of every view of the cascade may be created after the `Too many parts`
# decision of its target table has been made. So the checks of all of them are registered in advance, and not
# only of the views reading from the table behind the `Alias`: here the first hidden view writes into a `Null`
# table, and it is the view reading from that table that writes into the destination, with the strict limits
# of the definer of the first view. Its rows must not be written, whichever branch starts first, while the
# sibling branch writing into the destination directly with loose limits is not affected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_05899_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password SETTINGS parts_to_throw_insert = 1;

    CREATE TABLE t_05899_dst (n UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1000;
    SYSTEM STOP MERGES t_05899_dst;

    CREATE TABLE t_05899_mid (n UInt64) ENGINE = Null;
    CREATE TABLE t_05899_hidden (n UInt64) ENGINE = Null;
    CREATE TABLE t_05899_alias ENGINE = Alias('t_05899_hidden');
    CREATE TABLE t_05899_src (n UInt64) ENGINE = Null;

    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_05899_hidden TO $user;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_05899_mid TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_05899_mid TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_05899_dst TO $user;

    CREATE MATERIALIZED VIEW t_05899_mv_final TO t_05899_dst SQL SECURITY NONE AS SELECT n + 2000 AS n FROM t_05899_mid;
    CREATE MATERIALIZED VIEW t_05899_mv_definer TO t_05899_mid DEFINER = $user SQL SECURITY DEFINER
        AS SELECT n FROM t_05899_hidden;
    CREATE MATERIALIZED VIEW t_05899_mv_direct TO t_05899_dst AS SELECT n FROM t_05899_src;
    CREATE MATERIALIZED VIEW t_05899_mv_alias TO t_05899_alias AS SELECT n FROM t_05899_src;

    INSERT INTO t_05899_dst VALUES (100);
"

for parallel in 0 1
do
    # The ignored error of the hidden branch is logged.
    $CLICKHOUSE_CLIENT --send_logs_level=fatal -q "
        INSERT INTO t_05899_src SETTINGS materialized_views_ignore_errors = 1, parallel_view_processing = $parallel,
            max_insert_threads = 1 VALUES ($parallel + 1);
    "
done

$CLICKHOUSE_CLIENT -q "
    SELECT n FROM t_05899_dst ORDER BY n;

    DROP TABLE t_05899_mv_alias;
    DROP TABLE t_05899_mv_direct;
    DROP TABLE t_05899_mv_definer SYNC;
    DROP TABLE t_05899_mv_final;
    DROP TABLE t_05899_src;
    DROP TABLE t_05899_alias;
    DROP TABLE t_05899_hidden;
    DROP TABLE t_05899_mid;
    DROP TABLE t_05899_dst;
    DROP USER $user;
"
