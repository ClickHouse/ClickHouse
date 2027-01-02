#!/usr/bin/env bash

# With the server setting `migrate_tables_as_table_function_to_engine`, a table that is stored as `AS f(...)` gets the
# table engine of `f` in its stored definition when the server loads it. The tables that cannot be rewritten keep loading
# from their definitions as written.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir"

# Reads the tables that the migration rewrites. Each run ends with it.
read_tables="
    SELECT '--- read';
    SELECT sum(x) FROM d.t_merge;
    SELECT * FROM d.t_random LIMIT 3 SETTINGS max_threads = 1, max_block_size = 1000;
    INSERT INTO d.t_null_empty VALUES (1);
    SELECT count() FROM d.t_null_empty;
"

# With the server setting off the tables are stored as written. No source is read to create them: every table has a
# column list or a structure argument.
${CLICKHOUSE_LOCAL} --path "$dir" -q "
    CREATE DATABASE d ENGINE = Atomic;

    CREATE TABLE d.src_1 (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO d.src_1 VALUES (1), (2);
    CREATE TABLE d.src_2 (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO d.src_2 VALUES (3);

    CREATE TABLE d.t_merge (x UInt8) AS merge('d', '^src');
    CREATE TABLE d.t_merge_one (x UInt8) AS merge('^src');
    CREATE TABLE d.t_merge_bad (x UInt8) AS merge('d', '^bad(');

    CREATE TABLE d.t_null AS null('x UInt8');
    CREATE TABLE d.t_null_empty (a Int32) AS null();
    CREATE TABLE d.t_null_auto_expr (a Int32) AS null(concat('au', 'to'));

    CREATE TABLE d.t_random AS generateRandom('x UInt8', 1, 10, 2);
    CREATE TABLE d.t_random_other (y String) AS generateRandom('x UInt8', 1, 10, 2);

    CREATE TABLE d.t_url AS url('http://localhost:1/a.csv', 'CSV', 'x UInt8');

    CREATE TABLE d.t_remote (dummy UInt8) AS remote('127.0.0.2', system.one);
    CREATE TABLE d.t_remote_view (dummy UInt8) AS remote('127.0.0.2', view(SELECT 1 AS dummy));

    CREATE DICTIONARY d.dict (id UInt64, value String) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE d.t_dict (id UInt64, value String) AS dictionary('d.dict');

    CREATE DICTIONARY d.ttl_dict (id UInt64, days UInt8) PRIMARY KEY id SOURCE(NULL()) LAYOUT(FLAT()) LIFETIME(0);
    CREATE TABLE d.t_null_ttl (a DateTime TTL a + toIntervalDay(dictGet('d.ttl_dict', 'days', 1))) AS null();

    CREATE TABLE d.t_numbers AS numbers(3);
    CREATE TABLE d.t_view AS view(SELECT number AS x FROM numbers(2));

    $read_tables
" -- --create_table_as_table_function_with_engine=0

# The tables are loaded with the migration. `t_merge_bad` has an engine form that the `Merge` engine refuses: it is loaded
# as written.
echo "--- loaded with the migration"
${CLICKHOUSE_LOCAL} --path "$dir" -q "
    SELECT name, engine, create_table_query FROM system.tables WHERE database = 'd' ORDER BY name FORMAT TSVRaw;
    SELECT count() FROM d.t_view;
    SELECT count() FROM d.t_numbers;
    SELECT count() FROM d.t_null;

    DETACH TABLE d.t_merge;
    ATTACH TABLE d.t_merge;
    SHOW CREATE TABLE d.t_merge FORMAT TSVRaw;

    -- The rewritten definition has no TTL, so the table does not depend on the dictionary.
    DROP DICTIONARY d.ttl_dict;

    $read_tables
" -- --migrate_tables_as_table_function_to_engine=1

# The default settings: the definitions were stored.
echo "--- loaded without the migration"
${CLICKHOUSE_LOCAL} --path "$dir" -q "
    SELECT name, engine, create_table_query FROM system.tables WHERE database = 'd' ORDER BY name FORMAT TSVRaw;

    $read_tables
"

rm -rf "$dir"
