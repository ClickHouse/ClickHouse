#!/usr/bin/env bash
# Tags: no-object-storage, no-ordinary-database
# no-object-storage: the TTL moves to the disk named 'default'.
# no-ordinary-database: the dropped table must stay in system.dropped_tables_parts after DROP.

# The TTL expressions of system.parts need SHOW COLUMNS on the table, and the TTL values need SELECT on it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

u_col="u_col_${CLICKHOUSE_DATABASE}"
u_show="u_show_${CLICKHOUSE_DATABASE}"
u_sel="u_sel_${CLICKHOUSE_DATABASE}"
u_each="u_each_${CLICKHOUSE_DATABASE}"

cleanup()
{
    for user in "$u_col" "$u_show" "$u_sel" "$u_each"; do
        $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${user}"
    done
}

trap cleanup EXIT

cleanup

# The TTLs are after 2080, the latest time of the clocks in the "clock offset" CI job, so no TTL merge starts.
for table in t t_dropped; do
    $CLICKHOUSE_CLIENT -m -q "
        CREATE TABLE ${table} (id UInt64, secret DateTime('UTC'), secret2 UInt64) ENGINE = MergeTree ORDER BY id
        TTL secret + INTERVAL 1 YEAR RECOMPRESS CODEC(ZSTD(3)),
            secret + INTERVAL 2 YEAR GROUP BY id SET secret = max(secret),
            secret + INTERVAL 3 YEAR TO DISK 'default',
            secret + INTERVAL 4 YEAR DELETE WHERE secret2 > 100,
            secret + INTERVAL 5 YEAR;
        INSERT INTO ${table} VALUES (1, '2095-01-01 00:00:00', 200);
    "
done

$CLICKHOUSE_CLIENT -m -q "
    CREATE USER ${u_col} IDENTIFIED WITH no_password;
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.t TO ${u_col};
    GRANT SELECT(id) ON ${CLICKHOUSE_DATABASE}.t_dropped TO ${u_col};
    GRANT SELECT ON system.dropped_tables_parts TO ${u_col};

    CREATE USER ${u_show} IDENTIFIED WITH no_password;
    GRANT SHOW COLUMNS ON ${CLICKHOUSE_DATABASE}.t TO ${u_show};

    CREATE USER ${u_sel} IDENTIFIED WITH no_password;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${u_sel};

    CREATE USER ${u_each} IDENTIFIED WITH no_password;
    GRANT SELECT(id, secret, secret2) ON ${CLICKHOUSE_DATABASE}.t TO ${u_each};

    GRANT SELECT ON system.parts TO ${u_col}, ${u_show}, ${u_sel}, ${u_each};
"

# The TTL values are printed as UInt32, so that the session time zone does not change the output.
probe()
{
    local label=$1 system_table=$2 table=$3 condition=$4
    shift 4
    $CLICKHOUSE_CLIENT "$@" -q "
        SELECT '${label}',
            move_ttl_info.expression, recompression_ttl_info.expression, group_by_ttl_info.expression, rows_where_ttl_info.expression,
            arrayMap(x -> toUInt32(x), arrayConcat(
                move_ttl_info.min, move_ttl_info.max, recompression_ttl_info.min, recompression_ttl_info.max,
                group_by_ttl_info.min, group_by_ttl_info.max, rows_where_ttl_info.min, rows_where_ttl_info.max)),
            toUInt32(delete_ttl_info_min), toUInt32(delete_ttl_info_max)
        FROM system.${system_table}
        WHERE database = '${CLICKHOUSE_DATABASE}' AND table = '${table}' AND ${condition}"
}

probe 'admin' parts t active
probe 'SELECT(id)' parts t active --user "${u_col}"
probe 'SHOW COLUMNS' parts t active --user "${u_show}"
probe 'SELECT' parts t active --user "${u_sel}"
probe 'SELECT on each column' parts t active --user "${u_each}"

# The arrays of each TTL group stay of the same size, so ARRAY JOIN over the groups still works.
for user in "$u_col" "$u_show"; do
    $CLICKHOUSE_CLIENT --user "${user}" -q "
        SELECT count()
        FROM system.parts ARRAY JOIN move_ttl_info, recompression_ttl_info, group_by_ttl_info, rows_where_ttl_info
        WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 't' AND active"
done

$CLICKHOUSE_CLIENT --database_atomic_wait_for_drop_and_detach_synchronously=0 -q "DROP TABLE t_dropped"

probe 'dropped, admin' dropped_tables_parts t_dropped 1
probe 'dropped, SELECT(id)' dropped_tables_parts t_dropped 1 --user "${u_col}"

$CLICKHOUSE_CLIENT -q "DROP TABLE t"
