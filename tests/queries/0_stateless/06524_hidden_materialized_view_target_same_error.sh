#!/usr/bin/env bash
# Tags: no-replicated-database
#       no-replicated-database: a refreshable materialized view.

# The definer of a materialized view has no right on its target table.
# The error of a query over the view is the same whether the target exists or not.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./06505_parallel_http_queries.lib
. "$CUR_DIR"/06505_parallel_http_queries.lib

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
        CREATE MATERIALIZED VIEW over_none_view_$name TO view_none_$name SQL SECURITY NONE AS SELECT x FROM plain;
        CREATE TABLE over_none_buffer_$name (x UInt8) ENGINE = Buffer('$own', 'view_none_$name', 1, 1, 1, 1, 1, 1, 1);
        CREATE TABLE over_none_alias_$name ENGINE = Alias('$own', 'view_none_$name');
        CREATE TABLE alias_$name ENGINE = Alias('$own', 'view_$name');
        GRANT SELECT ON $own.source_$name TO $definer;
        GRANT INSERT ON $own.source_$name, SELECT, INSERT ON $own.view_$name, SELECT, INSERT ON $own.refreshable_view_$name, SELECT ON $own.view_none_$name, INSERT ON $own.alias_$name TO $reader;"
done
queries+="
    CREATE TABLE alias_of_target ENGINE = Alias('$hidden', 'existing');
    CREATE DATABASE ${hidden}_files ENGINE = Filesystem;
    CREATE TABLE merge_of_target (x UInt8) ENGINE = Merge(REGEXP('^$hidden(_files)?\$'), '^existing\$');
    CREATE MATERIALIZED VIEW view_over_alias TO alias_of_target SQL SECURITY NONE AS SELECT x FROM plain;
    CREATE MATERIALIZED VIEW view_over_merge TO merge_of_target SQL SECURITY NONE AS SELECT x FROM plain;
    GRANT SELECT(_part) ON $own.view_over_alias, SELECT(_part) ON $own.view_over_merge TO $reader;
    CREATE DATABASE ${hidden}_remote;
    CREATE TABLE ${hidden}_remote.t (x UInt8) ENGINE = Memory;
    CREATE MATERIALIZED VIEW view_to_remote TO ${hidden}_remote.t DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x FROM plain;
    GRANT SELECT, INSERT ON $own.view_to_remote TO $reader;
    DROP DATABASE ${hidden}_remote;
    CREATE DATABASE ${hidden}_remote ENGINE = Remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', '${hidden}_no_such_database', 'default', '');"
${CLICKHOUSE_CLIENT} -m -q "$queries DROP TABLE $hidden.dropped SYNC;"

# The rows, or the error without the names of the tables.
function normalize()
{
    sed -E "s/ \(version .*//; s/^Code.*DB::Exception: //; s/$definer/{definer}/g; s/$hidden\.\`?(existing|dropped)\`?/{target}/g; s/$own\.//g; s/: Child table: .*\)\././"
}

function results()
{
    local user=$1 query
    shift
    for query in "$@"
    do
        query_result "$user" "$query"
    done
}

section "The definer has no right on the target"
for query in \
    "SELECT x FROM view_%T" \
    "SELECT count() FROM view_%T PREWHERE x" \
    "SELECT _part FROM view_%T" \
    "SELECT 1 WHERE 1 IN (SELECT x FROM view_%T)" \
    "EXPLAIN SELECT x FROM view_%T" \
    "EXPLAIN QUERY TREE SELECT x FROM view_%T" \
    "DESCRIBE TABLE (SELECT x FROM view_%T)" \
    "DESCRIBE TABLE view_%T SETTINGS describe_include_virtual_columns = 1" \
    "SELECT count(_part) FROM merge(currentDatabase(), '^(view_%T|view_none_existing)\$') WHERE _table = 'view_none_existing'" \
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
    "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$') PREWHERE x WHERE _table = 'plain'" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|over_none_.*_%T)\$') WHERE _table = 'plain'" \
    "SELECT x FROM merge(currentDatabase(), '^(plain|over_none_.*_%T)\$') PREWHERE x WHERE _table = 'plain'"
do
    start compare_tables "$reader" "$query" existing dropped
done

section "A dropped target is skipped when the setting asks for it"
start query_result "$reader" "INSERT INTO source_dropped SELECT 1 SETTINGS ignore_materialized_views_with_dropped_target_table = 1"

section "A view without a check on its target"
start query_result "$reader" "SELECT count() FROM view_none_existing"
start query_result "$reader" "SELECT count() FROM view_none_dropped"

section "The external database of the target answers with an error"
for query in \
    "DESCRIBE TABLE view_to_remote" \
    "SELECT x FROM view_to_remote" \
    "INSERT INTO view_to_remote SETTINGS async_insert = 0 VALUES (1)" \
    "INSERT INTO view_to_remote SETTINGS async_insert = 1, wait_for_async_insert = 0 VALUES (1)"
do
    start query_result "$reader" "$query"
done

no_such_column='SELECT(no_such_column, `x.no_such_subcolumn`), INSERT(no_such_column), SHOW COLUMNS(no_such_column)'

for right in "SHOW TABLES" "$no_such_column"
do
    section "The definer can see the name of the target, but none of its columns: $right"
    finish
    ${CLICKHOUSE_CLIENT} -m -q "GRANT $right ON $hidden.existing TO $definer; GRANT $right ON $hidden.dropped TO $definer;"
    for query in \
        "SELECT x FROM view_%T" \
        "SELECT _part FROM view_%T" \
        "EXPLAIN QUERY TREE SELECT x FROM view_%T" \
        "SELECT x FROM merge(currentDatabase(), '^(plain|view_%T)\$') WHERE _table = 'plain'" \
        "INSERT INTO view_%T SELECT 1" \
        "INSERT INTO source_%T SELECT 1"
    do
        start compare_tables "$reader" "$query" existing dropped
    done
done

section "A right only on a virtual column, which a view, an Alias and a Merge take from another table"
finish
${CLICKHOUSE_CLIENT} -q "GRANT SELECT(_part) ON $hidden.existing TO $definer, $reader"
for view in view_existing view_over_alias view_over_merge
do
    start results "$reader" "SELECT count(_part) FROM $view" "SELECT x FROM $view"
done

section "The definer has a right on the target"
finish
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON $hidden.* TO $definer"
for name in existing dropped
do
    start results "$reader" \
        "INSERT INTO view_$name SELECT 1" \
        "INSERT INTO source_$name SELECT 2" \
        "SELECT x FROM view_$name ORDER BY x" \
        "SELECT x FROM merge(currentDatabase(), '^(plain|view_$name)\$') ORDER BY x"
done

function server_that_does_not_answer()
{
    local queries_without_columns="
        SELECT x FROM view;
        SELECT x FROM over_view;
        SELECT x FROM over_alias;
        SELECT 'plain', x FROM merge('default', '^(plain|over_view|over_alias)\$') WHERE _table = 'plain';
        SELECT x FROM as_reader_view;
        SELECT x FROM as_reader_buffer;
        EXPLAIN SELECT x FROM as_reader_buffer;
        SELECT x FROM as_reader_buffer_over_table;
        SELECT x FROM as_reader_merge;
        SELECT x FROM as_reader_distributed;
        INSERT INTO source SELECT 1;
        INSERT INTO over_view SELECT 1;
        INSERT INTO source_of_nested SELECT 1;
        INSERT INTO source_of_nested SELECT 1 SETTINGS ignore_materialized_views_with_dropped_target_table = 1;
        SYSTEM REFRESH VIEW refreshable;
        SYSTEM WAIT VIEW refreshable;"
    local queries_with_other_columns="
        SELECT x FROM over_other;
        SELECT _part FROM over_other;
        EXPLAIN QUERY TREE SELECT x FROM over_other;
        DESCRIBE TABLE over_other;
        SELECT x FROM merge('default', '^(plain|over_other)\$');
        SELECT 'plain', x FROM merge('default', '^(plain|over_other)\$') WHERE _table = 'plain';
        SELECT x FROM as_reader_buffer_over_other;
        SELECT x FROM as_reader_distributed_over_other;
        INSERT INTO over_other SELECT 1;
        INSERT INTO source_of_other SELECT 1;"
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
        CREATE DATABASE between;
        CREATE MATERIALIZED VIEW between.view TO hidden.t DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x FROM plain;
        CREATE TABLE between.alias ENGINE = Alias('hidden', 't');
        CREATE TABLE source_of_nested (x UInt8) ENGINE = Memory;
        CREATE MATERIALIZED VIEW over_view TO between.view DEFINER = definer SQL SECURITY DEFINER AS SELECT x FROM source_of_nested;
        CREATE MATERIALIZED VIEW over_alias TO between.alias DEFINER = definer SQL SECURITY DEFINER AS SELECT x FROM source_of_nested;
        CREATE TABLE between.tree (x UInt8) ENGINE = MergeTree ORDER BY x;
        CREATE MATERIALIZED VIEW over_tree TO between.tree DEFINER = definer SQL SECURITY DEFINER AS SELECT x FROM plain;
        CREATE DATABASE dropped;
        CREATE USER without_database NOT IDENTIFIED DEFAULT DATABASE dropped;
        CREATE MATERIALIZED VIEW stale TO between.tree DEFINER = without_database SQL SECURITY DEFINER AS SELECT x FROM plain;
        DROP DATABASE dropped;
        CREATE USER trusted, reader NOT IDENTIFIED;
        CREATE MATERIALIZED VIEW a_view TO hidden.t DEFINER = trusted SQL SECURITY DEFINER AS SELECT x FROM plain;
        CREATE MATERIALIZED VIEW a_view_over_view TO a_view DEFINER = trusted SQL SECURITY DEFINER AS SELECT x FROM plain;
        CREATE DATABASE refusing;
        CREATE TABLE refusing.t (x UInt8) ENGINE = Memory;
        CREATE MATERIALIZED VIEW a_refused_view TO refusing.t DEFINER = trusted SQL SECURITY DEFINER AS SELECT x FROM plain;
        CREATE MATERIALIZED VIEW a_view_over_refused_view TO a_refused_view DEFINER = trusted SQL SECURITY DEFINER AS SELECT x FROM plain;
        CREATE TABLE both (x UInt8) ENGINE = Merge('default', '^(a_view|a_view_over_view|a_refused_view|a_view_over_refused_view|plain)\$');
        CREATE VIEW as_reader_columns DEFINER = reader SQL SECURITY DEFINER AS SELECT name FROM system.columns WHERE database = 'default' AND table = 'both';
        CREATE VIEW as_reader_select DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM both;
        CREATE VIEW as_reader_prewhere DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM both PREWHERE x;
        CREATE VIEW as_reader_count DEFINER = reader SQL SECURITY DEFINER AS SELECT count() AS c FROM both;
        CREATE TABLE merge_of_a_view (x UInt8) ENGINE = Merge('default', '^a_view\$');
        CREATE VIEW as_reader_merge_of_a_view DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM merge_of_a_view;
        CREATE VIEW as_reader_count_of_a_view DEFINER = reader SQL SECURITY DEFINER AS SELECT count() AS c FROM merge_of_a_view;
        GRANT SELECT ON default.merge_of_a_view TO reader;
        GRANT SELECT ON default.plain, SELECT ON default.a_view, SELECT ON default.a_refused_view, SELECT ON hidden.t, SELECT ON refusing.t TO trusted;
        CREATE VIEW as_reader_a_view DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM a_view;
        GRANT SELECT ON default.plain, SELECT, SHOW COLUMNS ON default.both TO reader;
        CREATE MATERIALIZED VIEW refreshable REFRESH EVERY 1 YEAR APPEND TO between.view DEFINER = definer SQL SECURITY DEFINER EMPTY AS SELECT x FROM plain;
        CREATE TABLE buffer (x UInt8) ENGINE = Buffer('between', 'view', 1, 1, 1, 1, 1, 1, 1);
        CREATE VIEW as_reader_buffer DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM buffer;
        CREATE VIEW as_reader_view DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM between.view;
        CREATE TABLE buffer_over_table (x UInt8) ENGINE = Buffer('hidden', 't', 1, 1, 1, 1, 1, 1, 1);
        CREATE VIEW as_reader_buffer_over_table DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM buffer_over_table;
        CREATE TABLE merge_over_view (x UInt8) ENGINE = Merge('between', '^view\$');
        CREATE VIEW as_reader_merge DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM merge_over_view;
        CREATE TABLE distributed (x UInt8) ENGINE = Distributed('this_server', 'between', 'view');
        CREATE VIEW as_reader_distributed DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM distributed ORDER BY x;
        GRANT SELECT ON default.buffer, SELECT ON default.buffer_over_table, SELECT ON default.merge_over_view, SELECT ON default.distributed TO reader;
        CREATE TABLE source_of_other (x UInt8) ENGINE = Memory;
        CREATE TABLE hidden.other (y UInt8) ENGINE = MergeTree ORDER BY y;
        CREATE MATERIALIZED VIEW between.other TO hidden.other DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT x AS y FROM plain;
        CREATE MATERIALIZED VIEW over_other TO between.other (x UInt8) DEFINER = definer SQL SECURITY DEFINER AS SELECT x AS y FROM source_of_other;
        CREATE TABLE buffer_over_other (x UInt8) ENGINE = Buffer('between', 'other', 1, 1, 1, 1, 1, 1, 1);
        CREATE VIEW as_reader_buffer_over_other DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM buffer_over_other;
        CREATE TABLE distributed_over_other (x UInt8) ENGINE = Distributed('this_server', 'between', 'other');
        CREATE VIEW as_reader_distributed_over_other DEFINER = reader SQL SECURITY DEFINER AS SELECT x FROM distributed_over_other ORDER BY x;
        GRANT SELECT ON default.source_of_other TO definer;
        GRANT SELECT ON default.buffer_over_other, SELECT ON default.distributed_over_other TO reader;
        GRANT SELECT ON default.source, SELECT ON default.source_of_nested, SELECT ON default.plain TO definer;

        SELECT 'The users have rights only on a column that the outer view has and the view behind it does not have';
        GRANT SELECT(x), INSERT(x), SHOW COLUMNS(x) ON between.other TO definer, reader;
        $queries_with_other_columns
        SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name = 'over_other';

        SELECT 'The server does not answer';
        DROP DATABASE hidden;
        CREATE DATABASE hidden ENGINE = Remote('127.0.0.1:1', 'default', 'default', '');
        DROP DATABASE refusing;
        CREATE DATABASE refusing ENGINE = Remote('${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_TCP}', 'default', 'no_such_user', '');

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

        SELECT 'The target is a view or an Alias over a table on that server, or a table of this server';
        SELECT x FROM over_view;
        SELECT x FROM over_alias;
        EXPLAIN QUERY TREE SELECT x FROM over_view;
        EXPLAIN QUERY TREE SELECT x FROM over_alias;
        DESCRIBE TABLE over_view;
        DESCRIBE TABLE over_alias;
        SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name LIKE 'over_%' ORDER BY name;
        SELECT x FROM merge('default', '^(plain|over_view)\$');
        SELECT 'plain', x FROM merge('default', '^(plain|over_view|over_alias)\$') PREWHERE x WHERE _table = 'plain';
        INSERT INTO over_view VALUES (1);
        INSERT INTO source_of_nested SELECT 1;
        INSERT INTO source_of_nested SELECT 1 SETTINGS ignore_materialized_views_with_dropped_target_table = 1;

        SELECT 'The view behind the outer view has other columns';
        $queries_with_other_columns
        SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name = 'over_other';

        SELECT 'The definer has the right: only a read of the view needs the server';
        DESCRIBE TABLE a_view;
        SELECT 'column', name FROM system.columns WHERE database = 'default' AND table = 'a_view';
        SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name = 'a_view';
        SELECT x FROM a_view;
        SELECT 'The server refuses the user of the database';
        DESCRIBE TABLE a_refused_view;
        SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name = 'a_refused_view';
        SELECT x FROM a_refused_view;

        SELECT 'The default database of the definer does not exist';
        DESCRIBE TABLE stale;
        SELECT name, data_paths FROM system.tables WHERE database = 'default' AND name = 'stale';
        SELECT 'plain', x FROM merge('default', '^(plain|stale)\$') WHERE _table = 'plain';

        SELECT 'The definer has the right, but the user of a Merge does not see the view';
        SELECT 'column', name FROM as_reader_columns;
        SELECT 'plain', x FROM as_reader_select;
        SELECT 'plain', x FROM as_reader_prewhere;
        SELECT 'rows', c FROM as_reader_count;

        SELECT 'The same user can see the columns of the view, but cannot read it';
        GRANT SHOW COLUMNS ON default.a_view TO reader;
        SELECT x FROM as_reader_a_view;
        SELECT x FROM as_reader_merge_of_a_view;
        SELECT c FROM as_reader_count_of_a_view;

        SELECT 'The users can see the names, but no columns';
        GRANT SHOW TABLES ON hidden.*, SHOW TABLES ON between.* TO definer, reader;
        $queries_without_columns

        SELECT 'The users have rights only on columns that do not exist';
        GRANT $no_such_column ON hidden.t TO definer, reader;
        GRANT $no_such_column ON between.view TO definer, reader;
        GRANT $no_such_column ON between.alias TO definer, reader;
        $queries_without_columns
    " -- --remote_servers.this_server.shard.replica.host=127.0.0.1 --remote_servers.this_server.shard.replica.port=9000 2>&1 \
        | grep -v -E '^(Received exception|$|Code: [0-9]+\. DB::NetException|\. \(ALL_CONNECTION_TRIES_FAILED\))' | sed 's/^Code.*DB::Exception: //'
    rm -rf "$local_dir"
}

section "The target is in a database on a server that does not answer"
start server_that_does_not_answer
finish

drop_objects "
    DROP DATABASE $hidden;
    DROP DATABASE ${hidden}_files;
    DROP DATABASE ${hidden}_remote;
    DROP USER $definer, $reader;
"
