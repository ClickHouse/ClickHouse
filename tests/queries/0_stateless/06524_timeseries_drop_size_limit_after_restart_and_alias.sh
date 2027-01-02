#!/usr/bin/env bash
# The size limit of a `TimeSeries` table covers inner tables that are not loaded yet, and the target of an `Alias`
# that stands in place of an inner table. `DROP DATABASE` also checks an inner table moved to another database.
# One `force_drop_table` flag allows the whole statement.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$path"

echo "--- DROP as the first query after a restart"
$CLICKHOUSE_LOCAL --path "$path" --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE d ENGINE = Atomic;
    CREATE TABLE d.ts ENGINE = TimeSeries;
    INSERT INTO d.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(now64(3), 1)]);
"
$CLICKHOUSE_LOCAL --path "$path" -q "DROP TABLE d.ts SYNC SETTINGS max_table_size_to_drop = 1" 2>&1 | grep -oE '\([A-Z_]+\)' | head -n1
$CLICKHOUSE_LOCAL --path "$path" -q "SELECT count() FROM system.tables WHERE database = 'd' AND name = 'ts'"
rm -rf "$path"

echo "--- an Alias in place of an inner table"
$CLICKHOUSE_LOCAL --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE m ENGINE = Memory;
    CREATE TABLE m.ts ENGINE = TimeSeries;
    CREATE TABLE m.big (s String) ENGINE = MergeTree ORDER BY tuple();
    INSERT INTO m.big SELECT randomPrintableASCII(1000) FROM numbers(1000);
    DROP TABLE m.\`.inner.tags.ts\`;
    CREATE TABLE m.\`.inner.tags.ts\` ENGINE = Alias(m, big);

    TRUNCATE TABLE m.ts SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
    SELECT 'refused', count() FROM m.big;
    TRUNCATE TABLE m.ts SETTINGS max_table_size_to_drop = 0;
    SELECT 'no limit', count() FROM m.big;

    -- DROP leaves the target of the alias intact, so its size does not matter.
    INSERT INTO m.big SELECT randomPrintableASCII(1000) FROM numbers(1000);
    DROP TABLE m.ts SETTINGS max_table_size_to_drop = 300000;
    SELECT 'dropped', count() FROM m.big;
"

echo "--- the target of an Alias in place of an inner table is missing"
$CLICKHOUSE_LOCAL --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE m ENGINE = Memory;
    CREATE TABLE m.big (x UInt64) ENGINE = Memory;
    CREATE TABLE m.ts ENGINE = TimeSeries;
    INSERT INTO m.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(now64(3), 1)]);
    DROP TABLE m.\`.inner.tags.ts\`;
    CREATE TABLE m.\`.inner.tags.ts\` ENGINE = Alias(m, big);
    DROP TABLE m.big SETTINGS check_table_dependencies = 0, check_referential_table_dependencies = 0;

    TRUNCATE TABLE m.ts; -- { serverError UNKNOWN_TABLE }
    SELECT 'samples', count() FROM m.\`.inner.samples.ts\`;
"

echo "--- DROP DATABASE with an inner table moved to another database"
$CLICKHOUSE_LOCAL --path "$path" --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE d ENGINE = Atomic;
    CREATE DATABASE outside ENGINE = Atomic;
    CREATE TABLE d.ts UUID '11111111-1111-4111-8111-111111111111' ENGINE = TimeSeries;
    INSERT INTO d.ts (metric_name, tags, samples)
    SELECT 'm', map('host', randomPrintableASCII(1000)), [(now64(3), 1)] FROM numbers(1000);
    RENAME TABLE d.\`.inner_id.tags.11111111-1111-4111-8111-111111111111\` TO outside.tags;

    DROP DATABASE d SYNC SETTINGS max_table_size_to_drop = 300000; -- { serverError TABLE_SIZE_EXCEEDS_MAX_DROP_SIZE_LIMIT }
    SELECT 'refused', count() FROM system.tables WHERE database IN ('d', 'outside');
    SELECT 'samples', sum(length(samples)) FROM d.ts;
"
mkdir -p "$path/flags"
touch "$path/flags/force_drop_table"
# The first query loads the moved table.
$CLICKHOUSE_LOCAL --path "$path" --multiline -q "
    SELECT 'moved', count() FROM outside.tags;
    DROP DATABASE d SYNC SETTINGS max_table_size_to_drop = 300000;
    SELECT 'one flag', count() FROM system.tables WHERE database IN ('d', 'outside');
"
rm -rf "$path"

# Truncates with one flag a table whose inner tables `samples` and `tags` are replaced by aliases of tables above the limit.
function truncate_with_one_flag()
{
    mkdir -p "$path/flags"
    touch "$path/flags/force_drop_table"
    $CLICKHOUSE_LOCAL --path "$path" --multiline -q "
        SET allow_experimental_time_series_table = 1;
        CREATE DATABASE m ENGINE = Memory;
        CREATE TABLE m.ts ENGINE = TimeSeries;
        CREATE TABLE m.ts_alias ENGINE = Alias(m, ts);
        $2
        CREATE TABLE m.big_samples (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
        CREATE TABLE m.big_tags (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
        DROP TABLE m.\`.inner.samples.ts\` SETTINGS max_table_size_to_drop = 0;
        DROP TABLE m.\`.inner.tags.ts\` SETTINGS max_table_size_to_drop = 0;
        CREATE TABLE m.\`.inner.samples.ts\` ENGINE = Alias(m, big_samples);
        CREATE TABLE m.\`.inner.tags.ts\` ENGINE = Alias(m, big_tags);

        TRUNCATE TABLE m.$1 SETTINGS max_table_size_to_drop = 1;
        SELECT '$1', (SELECT count() FROM m.\`.inner.recentsamples.ts\`), (SELECT count() FROM m.big_samples), (SELECT count() FROM m.big_tags);
    " 2>&1 | grep -oE '\([A-Z_]+\)|^ts.*' | head -n1
    rm -rf "$path"
}

echo "--- one flag, only the targets of two aliases are above the limit"
truncate_with_one_flag ts ""

echo "--- one flag, an ordinary inner table is above the limit too"
insert="INSERT INTO m.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(now64(3), 1)]);"
truncate_with_one_flag ts "$insert"
truncate_with_one_flag ts_alias "$insert"

echo "--- an Alias of another TimeSeries table, which has an Alias of a table above the limit"
for flag in "" force_drop_table
do
    mkdir -p "$path/flags"
    [ -n "$flag" ] && touch "$path/flags/$flag"
    $CLICKHOUSE_LOCAL --path "$path" --multiline --ignore-error -q "
        SET allow_experimental_time_series_table = 1;
        CREATE DATABASE m ENGINE = Memory;
        CREATE TABLE m.big (s String) ENGINE = MergeTree ORDER BY tuple();
        INSERT INTO m.big SELECT randomPrintableASCII(1000) FROM numbers(1000);
        CREATE TABLE m.nested ENGINE = TimeSeries;
        DROP TABLE m.\`.inner.tags.nested\`;
        CREATE TABLE m.\`.inner.tags.nested\` ENGINE = Alias(m, big);
        CREATE TABLE m.ts ENGINE = TimeSeries;
        INSERT INTO m.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(now64(3), 1)]);
        DROP TABLE m.\`.inner.tags.ts\`;
        CREATE TABLE m.\`.inner.tags.ts\` ENGINE = Alias(m, nested);

        TRUNCATE TABLE m.ts SETTINGS max_table_size_to_drop = 300000;
        SELECT 'nested', (SELECT count() FROM m.\`.inner.samples.ts\`), (SELECT count() FROM m.big);
    " 2>&1 | grep -oE '\([A-Z_]+\)|^nested.*'
    rm -rf "$path"
done

echo "--- the grant on a table behind the nested Alias is checked before the sizes"
db="${CLICKHOUSE_DATABASE}_m"
user="user_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT --multiline -q "
    SET allow_experimental_time_series_table = 1;
    CREATE DATABASE $db ENGINE = Memory;
    CREATE TABLE $db.big (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE TABLE $db.nested ENGINE = TimeSeries;
    DROP TABLE $db.\`.inner.tags.nested\`;
    CREATE TABLE $db.\`.inner.tags.nested\` ENGINE = Alias('$db', 'big');
    CREATE TABLE $db.ts ENGINE = TimeSeries;
    INSERT INTO $db.ts (metric_name, tags, samples) VALUES ('m', map('a', 'b'), [(now64(3), 1)]);
    DROP TABLE $db.\`.inner.tags.ts\` SETTINGS max_table_size_to_drop = 0;
    CREATE TABLE $db.\`.inner.tags.ts\` ENGINE = Alias('$db', 'nested');

    DROP USER IF EXISTS $user;
    CREATE USER $user;
    GRANT TRUNCATE ON $db.ts TO $user;
    GRANT TRUNCATE ON $db.nested TO $user;
"
truncate="TRUNCATE TABLE $db.ts SETTINGS max_table_size_to_drop = 1"
$CLICKHOUSE_CLIENT --user "$user" -q "$truncate" 2>&1 | grep -oE '\([A-Z_]+\)' | head -n1
$CLICKHOUSE_CLIENT -q "GRANT TRUNCATE ON $db.big TO $user"
$CLICKHOUSE_CLIENT --user "$user" -q "$truncate" 2>&1 | grep -oE '\([A-Z_]+\)' | head -n1
$CLICKHOUSE_CLIENT --user "$user" -q "TRUNCATE TABLE $db.ts SETTINGS max_table_size_to_drop = 0"
$CLICKHOUSE_CLIENT --multiline -q "
    SELECT 'granted', (SELECT count() FROM $db.\`.inner.samples.ts\`), (SELECT count() FROM $db.big);
    DROP DATABASE $db;
    DROP USER $user;
"
