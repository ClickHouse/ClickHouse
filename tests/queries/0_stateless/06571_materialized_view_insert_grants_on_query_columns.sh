#!/usr/bin/env bash

# A materialized view can declare columns with other names than the columns that its query returns.
# An INSERT writes the columns of the query, so the definer needs the right on them, not on the declared ones.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

own="${CLICKHOUSE_DATABASE}"
hidden="${CLICKHOUSE_DATABASE}_hidden"
definer="definer_${CLICKHOUSE_TEST_UNIQUE_NAME}"

# The `Remote` database has only one table and a local shard. Otherwise a query of another test that lists the tables of all databases
# gets a warning in its logs when this test drops a table at that moment.
queries="
    CREATE DATABASE $hidden;
    CREATE USER $definer NOT IDENTIFIED;
    CREATE TABLE $hidden.table (y UInt8) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE $hidden.behind_alias (y UInt8) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE $hidden.alias ENGINE = Alias('$hidden', 'behind_alias');
    GRANT INSERT ON $hidden.behind_alias TO $definer;
    CREATE TABLE $hidden.two_columns (y UInt8, z UInt8) ENGINE = MergeTree ORDER BY y;
    CREATE TABLE $hidden.dropped (y UInt8) ENGINE = MergeTree ORDER BY y;
    CREATE DATABASE ${hidden}_behind_remote;
    CREATE TABLE ${hidden}_behind_remote.remote (y UInt8) ENGINE = MergeTree ORDER BY y;
    GRANT INSERT ON ${hidden}_behind_remote.remote TO $definer;
    CREATE DATABASE ${hidden}_remote ENGINE = Remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${hidden}_behind_remote', 'default', '');"

all_denied=""
grant_no_such_column=""
grant_column=""
for target in $hidden.table $hidden.alias ${hidden}_remote.remote $hidden.two_columns $hidden.dropped
do
    name=${target#*.}
    queries+="
        CREATE TABLE to_$name (x UInt8) ENGINE = Memory;
        CREATE MATERIALIZED VIEW view_$name TO $target (x UInt8) DEFINER = $definer SQL SECURITY DEFINER AS SELECT x AS y FROM to_$name;
        GRANT SELECT ON $own.to_$name TO $definer;"
    all_denied+="
        INSERT INTO to_$name SELECT 1; -- { serverError ACCESS_DENIED }"
    grant_no_such_column+="
        GRANT INSERT(no_such_column) ON $target TO $definer;"
    grant_column+="
        GRANT INSERT(y) ON $target TO $definer;"
done

${CLICKHOUSE_CLIENT} -m --async_insert_busy_timeout_max_ms 50 -q "
    $queries
    DROP TABLE $hidden.dropped SYNC;

    SELECT 'No right';
    $all_denied

    SELECT 'A right on a column that no target has';
    $grant_no_such_column
    $all_denied

    SELECT 'The right on the column that the query of the view returns';
    $grant_column
    INSERT INTO to_table SELECT 1;
    INSERT INTO to_table SETTINGS async_insert = 1, wait_for_async_insert = 1 VALUES (2);
    INSERT INTO to_alias SELECT 3;
    INSERT INTO to_remote SELECT 4;
    INSERT INTO to_two_columns SELECT 5; -- { serverError ACCESS_DENIED }
    SELECT 'table', y FROM $hidden.table ORDER BY y;
    SELECT 'behind_alias', y FROM $hidden.behind_alias ORDER BY y;
    SELECT 'behind_remote', y FROM ${hidden}_behind_remote.remote ORDER BY y;
    SELECT 'two_columns', count() FROM $hidden.two_columns;

    SELECT 'A read uses the declared columns';
    SELECT x FROM view_table; -- { serverError ACCESS_DENIED }

    DROP TABLE view_table, view_alias, view_remote, view_two_columns, view_dropped;
    DROP TABLE to_table, to_alias, to_remote, to_two_columns, to_dropped;
    DROP DATABASE ${hidden}_remote;
    DROP DATABASE ${hidden}_behind_remote;
    DROP DATABASE $hidden;
    DROP USER $definer;
"
