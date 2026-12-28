#!/usr/bin/env bash

# A database that creates its tables on demand (`URL`, `Filesystem`, `S3`, ...) checks the grant on the
# data source when a table is resolved, against the user of the query. An `Alias` table looks up its
# target by name, and a table of an `Overlay` database is an `Alias` to the table of a source database.
# Both have to resolve the target on behalf of the user of the query, so that reading through them
# requires the same grant on the data source as reading the target directly.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
data_file="${CLICKHOUSE_USER_FILES_UNIQUE}/data.csv"
printf '42,"canary"\n' > "${data_file}"

src="${CLICKHOUSE_DATABASE}_src"
ov="${CLICKHOUSE_DATABASE}_ov"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP VIEW IF EXISTS view_definer;
        DROP VIEW IF EXISTS view_none;
        DROP VIEW IF EXISTS view_invoker;
        DROP VIEW IF EXISTS view_definer_of_two;
        DROP VIEW IF EXISTS view_none_of_two;
        DROP VIEW IF EXISTS view_overlay_definer;
        DROP VIEW IF EXISTS view_overlay_none;
        DROP TABLE IF EXISTS alias;
        DROP TABLE IF EXISTS alias_2;
        DROP DATABASE IF EXISTS ${ov};
        DROP DATABASE IF EXISTS ${src};
        DROP USER IF EXISTS ${user};
    "
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

# Prints what the query disclosed (the data or the type of a column), or that it was refused.
function run()
{
    local result
    result=$($CLICKHOUSE_CLIENT --user "${user}" -q "$1" 2>&1 | grep -o -m1 -E "ACCESS_DENIED|canary|Nullable\(String\)" | head -n1)
    echo "${result:-neither}"
}

# The table grants are deliberately broad, so the grant on the data source is the only variable.
$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${src} ENGINE = URL('file://');
    CREATE DATABASE ${ov} ENGINE = Overlay(${src});
    CREATE TABLE alias ENGINE = Alias('${src}', '${data_file}');
    CREATE VIEW view_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM alias;
    CREATE VIEW view_none SQL SECURITY NONE AS SELECT * FROM alias;
    CREATE VIEW view_invoker SQL SECURITY INVOKER AS SELECT * FROM alias;
    CREATE TABLE alias_2 ENGINE = Alias('${src}', '${data_file}');
    CREATE VIEW view_definer_of_two DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT a.c1, b.c2 FROM alias AS a, alias_2 AS b;
    CREATE VIEW view_none_of_two SQL SECURITY NONE AS SELECT a.c1, b.c2 FROM alias AS a, alias_2 AS b;
    CREATE VIEW view_overlay_definer DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT * FROM ${ov}.\`${data_file}\`;
    CREATE VIEW view_overlay_none SQL SECURITY NONE AS SELECT * FROM ${ov}.\`${data_file}\`;
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT SELECT ON *.* TO ${user};
"

function check()
{
    echo "direct"
    run "SELECT * FROM ${src}.\`${data_file}\`"
    run "DESCRIBE TABLE ${src}.\`${data_file}\`"
    echo "Overlay"
    run "SELECT * FROM ${ov}.\`${data_file}\`"
    run "SELECT c2 FROM ${ov}.\`${data_file}\` WHERE c1 = 42"
    run "SELECT count() > 0 ? 'canary' : '' FROM ${ov}.\`${data_file}\`"
    run "DESCRIBE TABLE ${ov}.\`${data_file}\`"
    run "EXPLAIN QUERY TREE SELECT * FROM ${ov}.\`${data_file}\`"
    echo "Alias"
    run "SELECT * FROM alias"
    run "SELECT c2 FROM alias WHERE c1 = 42"
    run "SELECT count() > 0 ? 'canary' : '' FROM alias"
    run "DESCRIBE TABLE alias"
    run "EXPLAIN QUERY TREE SELECT * FROM alias"
    run "SELECT type FROM system.columns WHERE database = currentDatabase() AND table = 'alias' AND name = 'c2'"
    # The body of a view is read for its definer, or with full access, unless the view is `SQL SECURITY INVOKER`.
    echo "views"
    run "SELECT * FROM view_definer"
    run "SELECT c2 FROM view_definer WHERE c1 = 42"
    run "SELECT * FROM view_none"
    run "SELECT * FROM view_invoker"
    # Each alias of the body is resolved for the view.
    run "SELECT * FROM view_definer_of_two"
    run "SELECT * FROM view_none_of_two"
    # The table of an `Overlay` in the body is resolved for the view, also when the view is classified before it is read.
    run "SELECT * FROM view_overlay_definer"
    run "SELECT * FROM view_overlay_none"
    run "EXPLAIN SELECT * FROM view_overlay_definer" | sed 's/neither/explained/'
    # What a view may read does not extend to the rest of the query.
    run "SELECT * FROM view_definer AS v, alias AS a"
    run "SELECT * FROM alias AS a, view_definer AS v"
    run "SELECT * FROM view_definer UNION ALL SELECT * FROM alias"
    run "SELECT * FROM view_definer_of_two AS v, alias_2 AS a"
    run "SELECT * FROM view_definer_of_two WHERE c1 IN (SELECT c1 FROM alias)"
}

echo "--- without the grant on the data source"
check
# The alias itself stays visible, and the listing does not fail because of it.
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT name, engine FROM system.tables WHERE database = currentDatabase() ORDER BY name"

echo "--- with the grant on the data source"
$CLICKHOUSE_CLIENT -q "GRANT READ ON FILE TO ${user}"
check
