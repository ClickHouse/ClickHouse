#!/usr/bin/env bash

# A materialized view with `SQL SECURITY DEFINER` or `NONE` reads from its target, an `Alias` over a database that
# creates its tables on demand (`URL`) and checks the grant on the data source when the table is resolved. The reader
# has no such grant, the view does: the target, its structure and its capabilities must be resolved with the context
# of the view, not with the context of the reader.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mkdir -p "${CLICKHOUSE_USER_FILES_UNIQUE}"
data_file="${CLICKHOUSE_USER_FILES_UNIQUE}/data.csv"
printf '42\n' > "${data_file}"

src="${CLICKHOUSE_DATABASE}_src"
user="u_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP VIEW IF EXISTS mv_definer;
        DROP VIEW IF EXISTS mv_none;
        DROP TABLE IF EXISTS input;
        DROP TABLE IF EXISTS alias;
        DROP DATABASE IF EXISTS ${src};
        DROP USER IF EXISTS ${user};
    "
    rm -rf "${CLICKHOUSE_USER_FILES_UNIQUE}"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    CREATE DATABASE ${src} ENGINE = URL('file://');
    CREATE TABLE alias ENGINE = Alias('${src}', '${data_file}');
    CREATE TABLE input (c1 UInt8) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_definer TO alias DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT c1 FROM input;
    CREATE MATERIALIZED VIEW mv_none TO alias SQL SECURITY NONE AS SELECT c1 FROM input;
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${user};
"

for mv in mv_definer mv_none
do
    echo "${mv}"
    $CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM ${mv}"
    $CLICKHOUSE_CLIENT --user "${user}" -q "SELECT count() FROM ${mv}"
    $CLICKHOUSE_CLIENT --user "${user}" -q "SELECT c1 + 1 FROM ${mv} WHERE c1 > 0"
    $CLICKHOUSE_CLIENT --user "${user}" -q "EXPLAIN SELECT * FROM ${mv}" > /dev/null && echo "explain ok"
done

# The reader still cannot read the data source through the alias directly.
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM alias" 2>&1 | grep -o -m1 "ACCESS_DENIED"
# Nor in the same query as a read through the view.
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM mv_definer UNION ALL SELECT * FROM alias" 2>&1 | grep -o -m1 "ACCESS_DENIED"
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM alias UNION ALL SELECT * FROM mv_definer" 2>&1 | grep -o -m1 "ACCESS_DENIED"
