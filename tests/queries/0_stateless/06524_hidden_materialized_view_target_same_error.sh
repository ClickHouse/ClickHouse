#!/usr/bin/env bash
# Tags: no-replicated-database
#       no-replicated-database: a refreshable materialized view.

# The definer of a materialized view has no right on its target table.
# The error of a query over the view is the same whether the target exists or not.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

own="${CLICKHOUSE_DATABASE}"
hidden="${CLICKHOUSE_DATABASE}_hidden"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"
reader="reader_${CLICKHOUSE_TEST_UNIQUE_NAME}"

queries="
    CREATE DATABASE $hidden;
    CREATE USER $definer, $reader NOT IDENTIFIED;
    CREATE TABLE plain (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO plain VALUES (1);
    GRANT SELECT ON $own.plain TO $reader;"
for name in existing dropped
do
    queries+="
        CREATE TABLE source_$name (x UInt8) ENGINE = Memory;
        CREATE TABLE $hidden.$name (x UInt8) ENGINE = MergeTree ORDER BY x;
        CREATE MATERIALIZED VIEW view_$name TO $hidden.$name DEFINER = $definer SQL SECURITY DEFINER AS SELECT x FROM source_$name;
        CREATE MATERIALIZED VIEW refreshable_view_$name REFRESH EVERY 1 YEAR APPEND TO $hidden.$name DEFINER = $definer SQL SECURITY DEFINER EMPTY AS SELECT x FROM source_$name;
        CREATE MATERIALIZED VIEW view_none_$name TO $hidden.$name SQL SECURITY NONE AS SELECT x FROM plain;
        CREATE TABLE alias_$name ENGINE = Alias('$own', 'view_$name');
        GRANT SELECT ON $own.source_$name TO $definer;
        GRANT INSERT ON $own.source_$name, SELECT, INSERT ON $own.view_$name, SELECT, INSERT ON $own.refreshable_view_$name, SELECT ON $own.view_none_$name, INSERT ON $own.alias_$name TO $reader;"
done
${CLICKHOUSE_CLIENT} -m -q "$queries DROP TABLE $hidden.dropped SYNC;"

# The rows, or the error without the names of the tables.
function run()
{
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=$1" -d "$2" \
        | sed -E "s/ \(version .*//; s/^Code.*DB::Exception: //; s/$definer/{definer}/g; s/$hidden\.\`?(existing|dropped)\`?/{target}/g; s/$own\.//g; s/: Child table: .*\)\././" \
        | tr '\n' ' '
}

# One answer for both views, or the two different ones.
function same()
{
    echo "$2"
    for name in existing dropped
    do
        run "$1" "${2//%T/$name}"
        echo
    done | uniq | sed -E 's/^/    /; s/ +$//'
}

function result()
{
    local answer
    answer=$(run "$1" "$2")
    echo "$2: $(grep -o -E '\([A-Z_]+\) $' <<< "$answer" || echo "$answer")" | sed -E 's/ +$//'
}

echo "-- The definer has no right on the target"
for query in \
    "SELECT x FROM view_%T" \
    "SELECT count() FROM view_%T PREWHERE x" \
    "SELECT _part FROM view_%T" \
    "SELECT 1 WHERE 1 IN (SELECT x FROM view_%T)" \
    "EXPLAIN SELECT x FROM view_%T" \
    "EXPLAIN QUERY TREE SELECT x FROM view_%T" \
    "DESCRIBE TABLE (SELECT x FROM view_%T)" \
    "INSERT INTO view_%T SELECT 1" \
    "INSERT INTO view_%T SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (1)" \
    "INSERT INTO alias_%T SELECT 1" \
    "INSERT INTO source_%T SELECT 1" \
    "SELECT x FROM refreshable_view_%T" \
    "INSERT INTO refreshable_view_%T SELECT 1" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$')" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$') WHERE x > 0" \
    "SELECT count() FROM merge(currentDatabase(), '^(plain|view_%T)\$') PREWHERE x" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$') FINAL" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$') WHERE _table = 'plain'" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$') PREWHERE x WHERE _table = 'plain'"
do
    same "$reader" "$query"
done

echo "-- A dropped target is skipped when the setting asks for it"
result "$reader" "INSERT INTO source_dropped SELECT 1 SETTINGS ignore_materialized_views_with_dropped_target_table = 1"

echo "-- A view without a check on its target"
result "$reader" "SELECT count() FROM view_none_existing"
result "$reader" "SELECT count() FROM view_none_dropped"

echo "-- The definer has a right on the target"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON $hidden.* TO $definer"
result "$reader" "INSERT INTO view_existing SELECT 1"
result "$reader" "INSERT INTO source_existing SELECT 2"
result "$reader" "SELECT x FROM view_existing ORDER BY x"
result "$reader" "INSERT INTO view_dropped SELECT 1"
result "$reader" "INSERT INTO source_dropped SELECT 1"
result "$reader" "SELECT x FROM view_dropped"
result "$reader" "SELECT x FROM merge(currentDatabase(), '^(plain|view_existing)\$') ORDER BY x"
result "$reader" "SELECT x FROM merge(currentDatabase(), '^(plain|view_dropped)\$') ORDER BY x"

${CLICKHOUSE_CLIENT} -m -q "
    DROP TABLE alias_existing, alias_dropped, view_existing, view_dropped, refreshable_view_existing, refreshable_view_dropped, view_none_existing, view_none_dropped;
    DROP DATABASE $hidden;
    DROP USER $definer, $reader;
"

echo "-- The target is in a database on a server that does not answer"
# This database is not created on the server, because there it breaks every other query that reads system.tables.
local_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.local"
${CLICKHOUSE_LOCAL} --path "$local_dir" --ignore-error -m -q "
    CREATE USER definer NOT IDENTIFIED;
    CREATE DATABASE hidden;
    CREATE TABLE plain (x UInt8) ENGINE = MergeTree ORDER BY x;
    INSERT INTO plain VALUES (1);
    CREATE TABLE source (x UInt8) ENGINE = Memory;
    CREATE TABLE hidden.t (x UInt8) ENGINE = Memory;
    CREATE MATERIALIZED VIEW view TO hidden.t DEFINER = definer SQL SECURITY DEFINER AS SELECT x FROM source;
    CREATE TABLE alias_source ENGINE = Alias('default', 'source');
    GRANT SELECT ON default.source TO definer;
    DROP DATABASE hidden;
    CREATE DATABASE hidden ENGINE = Remote('127.0.0.1:1', 'default', 'default', '');

    SELECT x FROM view;
    SELECT x FROM merge('default', '^(plain|view)\$');
    SELECT 'plain', x FROM merge('default', '^(plain|view)\$') WHERE _table = 'plain';
    DESCRIBE TABLE view;
    SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name = 'view';
    INSERT INTO view VALUES (1);
    INSERT INTO source SELECT 1;
    INSERT INTO source SELECT 1 SETTINGS ignore_materialized_views_with_dropped_target_table = 1;
    INSERT INTO alias_source SELECT 1;
    OPTIMIZE TABLE view;
" 2>&1 | grep -v -E '^(Received exception|$)' | sed 's/^Code.*DB::Exception: //'
rm -rf "$local_dir"
