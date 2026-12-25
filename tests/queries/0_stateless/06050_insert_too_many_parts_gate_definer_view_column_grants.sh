#!/usr/bin/env bash
# The `Too many parts` checks of the tables behind a forwarding storage run before the nested INSERT checks the
# access rights, so they are registered only behind the storages the nested INSERT may write into. A definer view
# writing into a table checks `INSERT` on the columns it writes, and a grant on some other column of the table must
# not let the check through: here the definer of the view may insert only into the column `other` of a destination
# that is already at its part limit, and the user must receive `ACCESS_DENIED` rather than `TOO_MANY_PARTS`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06050_${CLICKHOUSE_DATABASE}"
definer="definer_06050_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "
    DROP USER IF EXISTS $user;
    DROP USER IF EXISTS $definer;

    CREATE TABLE t_06050_dst (n UInt64, other UInt64) ENGINE = MergeTree ORDER BY n SETTINGS parts_to_throw_insert = 1;
    CREATE TABLE t_06050_src (n UInt64) ENGINE = Null;
    CREATE TABLE t_06050_dist (n UInt64) ENGINE = Distributed(test_shard_localhost, currentDatabase(), t_06050_src);
    INSERT INTO t_06050_dst VALUES (100, 0);

    CREATE USER $definer IDENTIFIED WITH no_password;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_06050_src TO $definer;
    GRANT INSERT(other) ON ${CLICKHOUSE_DATABASE}.t_06050_dst TO $definer;
    CREATE MATERIALIZED VIEW t_06050_mv TO t_06050_dst DEFINER = $definer SQL SECURITY DEFINER
        AS SELECT n FROM t_06050_src;

    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_06050_dist TO $user;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t_06050_src TO $user;
"

run()
{
    for foreground in 0 1; do
        $CLICKHOUSE_CLIENT --user "$user" -q "
            INSERT INTO t_06050_dist SETTINGS distributed_foreground_insert = $foreground, prefer_localhost_replica = 1 VALUES (1)
        " 2>&1 | grep -o -m1 -E 'ACCESS_DENIED|TOO_MANY_PARTS'
    done
}

run

# With the right to insert into every column of the destination the limit of the destination applies.
$CLICKHOUSE_CLIENT -q "GRANT INSERT(n) ON ${CLICKHOUSE_DATABASE}.t_06050_dst TO $definer"

run

$CLICKHOUSE_CLIENT -q "
    SELECT n FROM t_06050_dst ORDER BY n;
    DROP TABLE t_06050_mv;
    DROP TABLE t_06050_dist;
    DROP TABLE t_06050_src;
    DROP TABLE t_06050_dst;
    DROP USER $user;
    DROP USER $definer;
"
