#!/usr/bin/env bash

# A materialized view with `SQL SECURITY DEFINER` or `NONE` writes into an `Alias` over a database that creates its
# tables on demand (`URL`) and checks the grant on the data source when the table is resolved. The user of the
# insert into the source of the view has no such grant: the target, and its structure, must be resolved with the
# context the view writes with, not with the context of the user.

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
        DROP TABLE IF EXISTS input_definer;
        DROP TABLE IF EXISTS input_none;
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
    CREATE TABLE input_definer (c1 UInt8) ENGINE = Memory;
    CREATE TABLE input_none (c1 UInt8) ENGINE = Memory;
    CREATE MATERIALIZED VIEW mv_definer TO alias DEFINER = CURRENT_USER SQL SECURITY DEFINER AS SELECT c1 FROM input_definer;
    CREATE MATERIALIZED VIEW mv_none TO alias SQL SECURITY NONE AS SELECT c1 FROM input_none;
    CREATE USER ${user} IDENTIFIED WITH no_password;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.input_definer TO ${user};
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.input_none TO ${user};
"

$CLICKHOUSE_CLIENT --user "${user}" -q "INSERT INTO input_definer VALUES (9)"
$CLICKHOUSE_CLIENT --user "${user}" -q "INSERT INTO input_none VALUES (10)"

# The user still cannot read the data source through the alias.
$CLICKHOUSE_CLIENT --user "${user}" -q "SELECT * FROM alias" 2>&1 | grep -o -m1 "ACCESS_DENIED"

cat "${data_file}"
