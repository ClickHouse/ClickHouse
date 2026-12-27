#!/usr/bin/env bash
# `system.parts_columns` shows a column only with `SHOW COLUMNS` on it, and its values only with `SELECT` on it.
# `system.projection_parts_columns` needs `SHOW COLUMNS` on the table, not only on each of its columns.
# Under a row policy that filters the user's rows, `system.parts_columns` shows no values of the table.
# The policies are those of the name the table was listed by, also when `EXCHANGE TABLES` renames it during the query.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

u_col="u_col_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_show="u_show_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_each="u_each_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_rp="u_rp_${CLICKHOUSE_TEST_UNIQUE_NAME}"
u_all="u_all_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rp="rp_${CLICKHOUSE_TEST_UNIQUE_NAME}"
rp_all="rp_all_${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP USER IF EXISTS $u_col, $u_show, $u_each, $u_rp, $u_all;

    SET materialize_statistics_on_insert = 1;
    CREATE TABLE t (id UInt64, secret UInt64 DEFAULT 7, n Nullable(UInt64), v UInt64 TTL toDateTime(secret + 4000000000),
                    j JSON(max_dynamic_paths = 16, a UInt64),
                    PROJECTION p (SELECT id, secret ORDER BY secret))
    ENGINE = MergeTree ORDER BY id
    SETTINGS auto_statistics_types = 'basic, uniq', enable_block_number_column = 0, enable_block_offset_column = 0,
             min_bytes_for_wide_part = 0, replace_long_file_name_to_hash = 0;
    CREATE TABLE t_policy (id UInt64, secret UInt64, v UInt64 TTL toDateTime(secret + 4000000000), d Dynamic,
                           PROJECTION p (SELECT id, secret ORDER BY secret))
    ENGINE = MergeTree ORDER BY id
    SETTINGS auto_statistics_types = 'basic', enable_block_number_column = 0, enable_block_offset_column = 0,
             min_bytes_for_wide_part = 0;
    CREATE TABLE t_map (id UInt64, m Map(String, UInt64), d Dynamic) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0, min_bytes_for_wide_part = 0;
    INSERT INTO t VALUES (1, 42, 42, 5, '{\"a\": 1, \"k_secret\": 1}');
    INSERT INTO t_policy VALUES (1, 42, 5, 42::UInt64), (2, 43, 6, 43::UInt64);
    INSERT INTO t_map VALUES (1, map('x', 1), 42::UInt64);

    CREATE USER $u_col IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $u_show IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $u_each IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $u_rp IDENTIFIED WITH plaintext_password BY 'password';
    CREATE USER $u_all IDENTIFIED WITH plaintext_password BY 'password';
    GRANT SELECT ON system.parts_columns TO $u_col, $u_show, $u_each, $u_rp, $u_all;
    GRANT SELECT ON system.projection_parts_columns TO $u_col, $u_show, $u_each, $u_rp, $u_all;
    GRANT SELECT(id, v, j) ON t TO $u_col;
    GRANT SELECT(d) ON t_map TO $u_col;
    GRANT SELECT(id) ON t TO $u_show;
    GRANT SHOW COLUMNS ON t TO $u_show;
    GRANT SHOW COLUMNS ON t_map TO $u_show;
    GRANT SHOW COLUMNS(id, secret, n, v, j) ON t TO $u_each;
    GRANT SELECT ON t_policy TO $u_rp;
    GRANT SHOW COLUMNS ON a_slow TO $u_rp;
    GRANT SELECT ON t_policy TO $u_all;
    GRANT SELECT ON t TO $u_all;
"

function as_user()
{
    local user=$1; shift
    if [ "$user" = default ]; then
        $CLICKHOUSE_CLIENT -q "$@"
    else
        $CLICKHOUSE_CLIENT --user "$user" --password password -q "$@"
    fi
}

function columns_of()
{
    as_user "$1" "SELECT arraySort(groupArray(column)) FROM system.parts_columns WHERE database = currentDatabase() AND table = '$2' AND active"
}

function values_of()
{
    as_user "$1" "SELECT column, estimates.min, estimates.max, estimates.cardinality, estimates.null_count, estimates.default_count,
        toUnixTimestamp(column_ttl_min), toUnixTimestamp(column_ttl_max)
        FROM system.parts_columns WHERE database = currentDatabase() AND table = 't' AND active AND column != 'j' ORDER BY column"
}

function streams_of()
{
    as_user "$1" "SELECT arrayExists(s -> s LIKE '%k\\_secret%', substreams), length(substreams) > 0, length(filenames) > 0, subcolumns.names,
        arrayAll(l -> l = length(subcolumns.names), [length(subcolumns.types), length(subcolumns.serializations), length(subcolumns.bytes_on_disk),
            length(subcolumns.data_compressed_bytes), length(subcolumns.data_uncompressed_bytes), length(subcolumns.marks_bytes)])
        FROM system.parts_columns WHERE database = currentDatabase() AND table = 't' AND active AND column = 'j'"
}

function map_streams_of()
{
    as_user "$1" "SELECT length(substreams) > 0, length(filenames) > 0, length(subcolumns.names) > 0
        FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_map' AND active AND column = 'm'"
}

function dynamic_streams_of()
{
    as_user "$1" "SELECT length(substreams) > 0, length(filenames) > 0
        FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_map' AND active AND column = 'd'"
}

function policy_values_of()
{
    as_user "$1" "SELECT column, estimates.min, estimates.max, toUnixTimestamp(column_ttl_min), toUnixTimestamp(column_ttl_max)
        FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_policy' AND active AND column IN ('secret', 'v') ORDER BY column"
}

function policy_streams_of()
{
    as_user "$1" "SELECT length(substreams) > 0, length(filenames) > 0
        FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_policy' AND active AND column = 'd'"
}

function projection_columns_of()
{
    as_user "$1" "SELECT count(), arraySort(groupArray(column)) FROM system.projection_parts_columns WHERE database = currentDatabase() AND table = '$2' AND active"
}

echo "--- default"
columns_of default t
values_of default
streams_of default
projection_columns_of default t
columns_of default t_policy
projection_columns_of default t_policy
map_streams_of default
dynamic_streams_of default

echo "--- column grant"
columns_of "$u_col" t
values_of "$u_col"
streams_of "$u_col"
projection_columns_of "$u_col" t
dynamic_streams_of "$u_col"

echo "--- SHOW COLUMNS without SELECT"
columns_of "$u_show" t
values_of "$u_show"
streams_of "$u_show"
projection_columns_of "$u_show" t
map_streams_of "$u_show"
dynamic_streams_of "$u_show"

echo "--- SHOW COLUMNS on each column"
columns_of "$u_each" t
projection_columns_of "$u_each" t

echo "--- table grant"
values_of "$u_all"

echo "--- before the row policy"
columns_of "$u_rp" t_policy
projection_columns_of "$u_rp" t_policy
policy_values_of "$u_rp"
policy_streams_of "$u_rp"

$CLICKHOUSE_CLIENT --multiline -q "
    CREATE ROW POLICY $rp ON ${CLICKHOUSE_DATABASE}.t_policy USING id = 1 TO $u_rp;
    CREATE ROW POLICY $rp_all ON ${CLICKHOUSE_DATABASE}.t_policy USING 1 TO $u_all;
"

echo "--- under the row policy"
columns_of "$u_rp" t_policy
projection_columns_of "$u_rp" t_policy
policy_values_of "$u_rp"
policy_streams_of "$u_rp"
as_user "$u_rp" "SELECT count() FROM t_policy"

echo "--- always-true row policy"
columns_of "$u_all" t_policy
projection_columns_of "$u_all" t_policy
policy_values_of "$u_all"
policy_streams_of "$u_all"
as_user "$u_all" "SELECT count() FROM t_policy"

echo "--- default, a row policy of another user exists"
as_user default "SELECT countIf(table = 't') > 0 FROM system.parts_columns WHERE database = currentDatabase()"
as_user default "SELECT countIf(table = 't') > 0 FROM system.projection_parts_columns WHERE database = currentDatabase()"
columns_of default t_policy
projection_columns_of default t_policy
if as_user default "SELECT count() FROM t_policy" >/dev/null 2>&1; then can_read=1; else can_read=0; fi
shown=$(as_user default "SELECT countIf(estimates.min IS NOT NULL) > 0 FROM system.parts_columns WHERE database = currentDatabase() AND table = 't_policy' AND active")
if [ "$shown" = "$can_read" ]; then echo "t_policy values shown iff readable"; else echo "values shown=$shown readable=$can_read"; fi

echo "--- EXCHANGE TABLES during the query"
# The parts of `a_slow` are listed first, one per block, so the query prepares `t_policy` only after the exchange.
$CLICKHOUSE_CLIENT --multiline -q "
    CREATE TABLE a_slow (id UInt64) ENGINE = MergeTree ORDER BY id
    SETTINGS enable_block_number_column = 0, enable_block_offset_column = 0;
    SYSTEM STOP MERGES a_slow;
    INSERT INTO a_slow SELECT number FROM numbers(10)
    SETTINGS max_block_size = 1, max_insert_threads = 1, min_insert_block_size_rows = 1, min_insert_block_size_bytes = 1;
    CREATE TABLE t_policy_other AS t_policy;
"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_exchange"
out="${CLICKHOUSE_TMP}/${query_id}.out"
$CLICKHOUSE_CLIENT --user "$u_rp" --password password --query_id "$query_id" -q "
    SELECT countIf(table = 't_policy') > 0, countIf(table = 't_policy' AND (estimates.min IS NOT NULL OR column_ttl_min IS NOT NULL)),
        sum(sleepEachRow(0.3)) = 0
    FROM (SELECT * FROM system.parts_columns WHERE database = '${CLICKHOUSE_DATABASE}' AND table IN ('a_slow', 't_policy') AND active)
    SETTINGS max_block_size = 1, max_threads = 1" > "$out" 2>&1 &
for _ in {1..300}
do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['SleepFunctionCalls'] > 0")" = 1 ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "EXCHANGE TABLES t_policy AND t_policy_other"
wait
cat "$out"
rm -f "$out"

$CLICKHOUSE_CLIENT --multiline -q "
    DROP ROW POLICY $rp ON ${CLICKHOUSE_DATABASE}.t_policy;
    DROP ROW POLICY $rp_all ON ${CLICKHOUSE_DATABASE}.t_policy;
    DROP USER $u_col, $u_show, $u_each, $u_rp, $u_all;
    DROP TABLE t;
    DROP TABLE t_policy;
    DROP TABLE t_policy_other;
    DROP TABLE a_slow;
    DROP TABLE t_map;
"
