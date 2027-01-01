#!/usr/bin/env bash
# A `Buffer` table and a view read the stored subcolumn `tup.f` of their table, not its ALIAS column of the same name,
# so they need `SELECT` on both `tup` and `tup.f`, also when an `Alias` table is between them and the table.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

USER_ALIAS="user_alias_$CLICKHOUSE_DATABASE"
USER_STORED="user_stored_$CLICKHOUSE_DATABASE"
USER_BOTH="user_both_$CLICKHOUSE_DATABASE"

$CLICKHOUSE_CLIENT -nm -q "
DROP USER IF EXISTS $USER_ALIAS, $USER_STORED, $USER_BOTH;
CREATE USER $USER_ALIAS IDENTIFIED WITH plaintext_password BY 'hello';
CREATE USER $USER_STORED IDENTIFIED WITH plaintext_password BY 'hello';
CREATE USER $USER_BOTH IDENTIFIED WITH plaintext_password BY 'hello';
CREATE TABLE source (public UInt64, tup Tuple(f UInt64)) ENGINE = Null;
GRANT SELECT ON source TO $USER_ALIAS, $USER_STORED, $USER_BOTH;
"

for engine in 'MergeTree ORDER BY public' 'Memory'
do
    name=${engine%% *}
    $CLICKHOUSE_CLIENT -nm -q "
    CREATE TABLE $name (public UInt64, tup Tuple(f UInt64), \`tup.f\` UInt64 ALIAS public) ENGINE = $engine;
    INSERT INTO $name VALUES (5, tuple(1000));
    GRANT SELECT(public, \`tup.f\`) ON $name TO $USER_ALIAS;
    GRANT SELECT(public, tup) ON $name TO $USER_STORED;
    GRANT SELECT(public, tup, \`tup.f\`) ON $name TO $USER_BOTH;
    CREATE TABLE alias_$name ENGINE = Alias($CLICKHOUSE_DATABASE, $name);
    GRANT SELECT ON alias_$name TO $USER_ALIAS, $USER_STORED, $USER_BOTH;
    "

    for table in "$name" "alias_$name"
    do
        $CLICKHOUSE_CLIENT -nm -q "
        CREATE TABLE buffer_$table (public UInt64, tup Tuple(f UInt64))
        ENGINE = Buffer($CLICKHOUSE_DATABASE, $table, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
        GRANT SELECT ON buffer_$table TO $USER_ALIAS, $USER_STORED, $USER_BOTH;
        CREATE MATERIALIZED VIEW view_alias_$table TO $table (public UInt64, tup Tuple(f UInt64))
        DEFINER = $USER_ALIAS SQL SECURITY DEFINER AS SELECT public, tup FROM source;
        CREATE MATERIALIZED VIEW view_stored_$table TO $table (public UInt64, tup Tuple(f UInt64))
        DEFINER = $USER_STORED SQL SECURITY DEFINER AS SELECT public, tup FROM source;
        CREATE MATERIALIZED VIEW view_both_$table TO $table (public UInt64, tup Tuple(f UInt64))
        DEFINER = $USER_BOTH SQL SECURITY DEFINER AS SELECT public, tup FROM source;
        "

        echo "$table: the ALIAS column"
        $CLICKHOUSE_CLIENT --user "$USER_ALIAS" --password hello -nm -q "
        SELECT tup.f FROM $table;
        SELECT tup.f FROM buffer_$table; -- { serverError ACCESS_DENIED }
        SELECT public FROM buffer_$table WHERE tup.f = 1000; -- { serverError ACCESS_DENIED }
        "
        $CLICKHOUSE_CLIENT -q "SELECT tup.f FROM view_alias_$table -- { serverError ACCESS_DENIED }"

        echo "$table: the stored column"
        $CLICKHOUSE_CLIENT --user "$USER_STORED" --password hello -q "SELECT tup.f FROM buffer_$table -- { serverError ACCESS_DENIED }"
        $CLICKHOUSE_CLIENT -q "SELECT tup.f FROM view_stored_$table -- { serverError ACCESS_DENIED }"

        echo "$table: both columns"
        $CLICKHOUSE_CLIENT --user "$USER_BOTH" --password hello -q "SELECT tup.f FROM buffer_$table"
        $CLICKHOUSE_CLIENT -nm -q "
        SELECT tup.f FROM view_both_$table;
        DROP TABLE view_alias_$table, view_stored_$table, view_both_$table;
        DROP TABLE buffer_$table;
        "
    done

    $CLICKHOUSE_CLIENT --user "$USER_STORED" --password hello -q "SELECT tup.f FROM $name -- { serverError ACCESS_DENIED }"
    $CLICKHOUSE_CLIENT -nm -q "DROP TABLE alias_$name; DROP TABLE $name;"
done

# The same for a name below an ALIAS column: `j.a.b` is a path of the ALIAS column `j` and of the stored column `j.a`.
# A `Merge` table computes the ALIAS column, so it does not need `j.a`.
for engine in 'MergeTree ORDER BY public' 'Memory'
do
    table=json_${engine%% *}
    $CLICKHOUSE_CLIENT -nm -q "
    CREATE TABLE $table (public UInt64, j JSON ALIAS concat('{\"a\": {\"b\": ', toString(public), '}}')::JSON, \`j.a\` JSON) ENGINE = $engine;
    INSERT INTO $table (public, \`j.a\`) VALUES (5, '{\"b\": 1000}');
    GRANT SELECT(public, j) ON $table TO $USER_ALIAS;
    GRANT SELECT(public, j, \`j.a\`) ON $table TO $USER_BOTH;
    CREATE TABLE alias_$table ENGINE = Alias($CLICKHOUSE_DATABASE, $table);
    CREATE TABLE merge_$table (public UInt64, j JSON) ENGINE = Merge($CLICKHOUSE_DATABASE, '^$table\$');
    CREATE TABLE buffer_$table (public UInt64, j JSON)
    ENGINE = Buffer($CLICKHOUSE_DATABASE, $table, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
    CREATE TABLE buffer_alias_$table (public UInt64, j JSON)
    ENGINE = Buffer($CLICKHOUSE_DATABASE, alias_$table, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
    GRANT SELECT ON alias_$table TO $USER_ALIAS, $USER_BOTH;
    GRANT SELECT ON merge_$table TO $USER_ALIAS, $USER_BOTH;
    GRANT SELECT ON buffer_$table TO $USER_ALIAS, $USER_BOTH;
    GRANT SELECT ON buffer_alias_$table TO $USER_ALIAS, $USER_BOTH;
    CREATE MATERIALIZED VIEW view_alias_$table TO $table (public UInt64, j JSON)
    DEFINER = $USER_ALIAS SQL SECURITY DEFINER AS SELECT public FROM source;
    CREATE MATERIALIZED VIEW view_both_$table TO $table (public UInt64, j JSON)
    DEFINER = $USER_BOTH SQL SECURITY DEFINER AS SELECT public FROM source;
    "

    echo "$table: the ALIAS column"
    $CLICKHOUSE_CLIENT --user "$USER_ALIAS" --password hello -nm -q "
    SELECT j.a.b FROM $table;
    SELECT j.a.b FROM alias_$table;
    SELECT j.a.b FROM merge_$table WHERE j.a.b = 5;
    SELECT j.a.b FROM buffer_$table; -- { serverError ACCESS_DENIED }
    SELECT j.a.b.:Int64 FROM buffer_$table; -- { serverError ACCESS_DENIED }
    SELECT public FROM buffer_$table WHERE j.a.b = 1000; -- { serverError ACCESS_DENIED }
    SELECT j.a.b FROM buffer_alias_$table; -- { serverError ACCESS_DENIED }
    SELECT getSubcolumn(j, 'a.b') FROM buffer_$table; -- { serverError NO_SUCH_COLUMN_IN_TABLE }
    "
    $CLICKHOUSE_CLIENT -q "SELECT j.a.b FROM view_alias_$table -- { serverError ACCESS_DENIED }"

    echo "$table: both columns"
    $CLICKHOUSE_CLIENT --user "$USER_BOTH" --password hello -nm -q "
    SELECT j.a.b FROM merge_$table;
    SELECT j.a.b FROM buffer_$table;
    SELECT j.a.b FROM buffer_alias_$table;
    "
    $CLICKHOUSE_CLIENT -nm -q "
    SELECT j.a.b FROM view_both_$table;
    DROP TABLE view_alias_$table, view_both_$table;
    DROP TABLE buffer_$table, buffer_alias_$table, merge_$table;
    DROP TABLE alias_$table;
    DROP TABLE $table;
    "
done

# A part can still store a column of the name of the ALIAS column, and that column is read then.
$CLICKHOUSE_CLIENT -nm -q "
CREATE TABLE old_part (id UInt64, a Array(UInt64), \`a.size0\` UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO old_part VALUES (1, [4], 7);
ALTER TABLE old_part MODIFY COLUMN \`a.size0\` UInt64 ALIAS 100;
CREATE TABLE buffer_old_part (id UInt64, a Array(UInt64))
ENGINE = Buffer($CLICKHOUSE_DATABASE, old_part, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
GRANT SELECT(id, a) ON old_part TO $USER_STORED;
GRANT SELECT ON buffer_old_part TO $USER_STORED;
"
echo 'A column of an old part'
$CLICKHOUSE_CLIENT --user "$USER_STORED" --password hello -q "SELECT a.size0 FROM buffer_old_part -- { serverError ACCESS_DENIED }"
$CLICKHOUSE_CLIENT -nm -q "
DROP TABLE buffer_old_part, old_part;
DROP TABLE source;
DROP USER $USER_ALIAS, $USER_STORED, $USER_BOTH;
"
