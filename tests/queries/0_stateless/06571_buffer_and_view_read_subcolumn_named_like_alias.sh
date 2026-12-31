#!/usr/bin/env bash
# A `Buffer` table and a view read the stored subcolumn `tup.f` of their table, not its ALIAS column of the same name,
# so they need `SELECT` on `tup`.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

USER_ALIAS="user_alias_$CLICKHOUSE_DATABASE"
USER_STORED="user_stored_$CLICKHOUSE_DATABASE"

$CLICKHOUSE_CLIENT -nm -q "
DROP USER IF EXISTS $USER_ALIAS, $USER_STORED;
CREATE USER $USER_ALIAS IDENTIFIED WITH plaintext_password BY 'hello';
CREATE USER $USER_STORED IDENTIFIED WITH plaintext_password BY 'hello';
CREATE TABLE source (public UInt64, tup Tuple(f UInt64)) ENGINE = Null;
"

for engine in 'MergeTree ORDER BY public' 'Memory'
do
    name=${engine%% *}
    $CLICKHOUSE_CLIENT -nm -q "
    CREATE TABLE $name (public UInt64, tup Tuple(f UInt64), \`tup.f\` UInt64 ALIAS public) ENGINE = $engine;
    INSERT INTO $name VALUES (5, tuple(1000));
    CREATE TABLE buffer_$name (public UInt64, tup Tuple(f UInt64))
    ENGINE = Buffer($CLICKHOUSE_DATABASE, $name, 1, 1000, 1000, 1000000, 1000000, 1000000000, 1000000000);
    GRANT SELECT(public, \`tup.f\`) ON $name TO $USER_ALIAS;
    GRANT SELECT(public, tup) ON $name TO $USER_STORED;
    GRANT SELECT ON buffer_$name TO $USER_ALIAS, $USER_STORED;
    CREATE MATERIALIZED VIEW view_alias_$name TO $name (public UInt64, tup Tuple(f UInt64))
    DEFINER = $USER_ALIAS SQL SECURITY DEFINER AS SELECT public, tup FROM source;
    CREATE MATERIALIZED VIEW view_stored_$name TO $name (public UInt64, tup Tuple(f UInt64))
    DEFINER = $USER_STORED SQL SECURITY DEFINER AS SELECT public, tup FROM source;
    GRANT SELECT ON source TO $USER_ALIAS, $USER_STORED;
    "

    echo "$name: the ALIAS column"
    $CLICKHOUSE_CLIENT --user "$USER_ALIAS" --password hello -q "SELECT tup.f FROM $name"
    $CLICKHOUSE_CLIENT --user "$USER_ALIAS" --password hello -q "SELECT tup.f FROM buffer_$name -- { serverError ACCESS_DENIED }"
    $CLICKHOUSE_CLIENT --user "$USER_ALIAS" --password hello -q "SELECT public FROM buffer_$name WHERE tup.f = 1000 -- { serverError ACCESS_DENIED }"
    $CLICKHOUSE_CLIENT -q "SELECT tup.f FROM view_alias_$name -- { serverError ACCESS_DENIED }"

    echo "$name: the stored column"
    $CLICKHOUSE_CLIENT --user "$USER_STORED" --password hello -q "SELECT tup.f FROM $name -- { serverError ACCESS_DENIED }"
    $CLICKHOUSE_CLIENT --user "$USER_STORED" --password hello -q "SELECT tup.f FROM buffer_$name"
    $CLICKHOUSE_CLIENT -q "SELECT tup.f FROM view_stored_$name"

    $CLICKHOUSE_CLIENT -nm -q "DROP TABLE view_alias_$name, view_stored_$name; DROP TABLE buffer_$name; DROP TABLE $name;"
done

$CLICKHOUSE_CLIENT -nm -q "DROP TABLE source; DROP USER $USER_ALIAS, $USER_STORED;"
