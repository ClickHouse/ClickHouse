#!/usr/bin/env bash

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In an `Ordinary` database a dictionary is registered in the loader by its full name, so a dictionary `c` in
# the database `r.b` and a dictionary `b.c` in the database `r` have the same name there. `RENAME DICTIONARY`
# to such a name fails, like `CREATE DICTIONARY` does.

ordinary="${CLICKHOUSE_DATABASE}_r"
ordinary_dot="${CLICKHOUSE_DATABASE}_r.b"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DATABASE IF EXISTS \`${ordinary}\` SYNC;
        DROP DATABASE IF EXISTS \`${ordinary_dot}\` SYNC;
        DROP TABLE IF EXISTS t1;
        DROP TABLE IF EXISTS t2;
    "
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --allow_deprecated_database_ordinary 1 --query "
    CREATE DATABASE \`${ordinary}\` ENGINE = Ordinary;
    CREATE DATABASE \`${ordinary_dot}\` ENGINE = Ordinary;
"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t1 (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE t2 (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t1 VALUES (1, 'first dictionary');
    INSERT INTO t2 VALUES (1, 'second dictionary');
    CREATE DICTIONARY \`${ordinary_dot}\`.c (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't1')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY \`${ordinary}\`.x (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't2')) LAYOUT(FLAT()) LIFETIME(0);
"

${CLICKHOUSE_CLIENT} --query "RENAME DICTIONARY \`${ordinary}\`.x TO \`${ordinary}\`.\`b.c\`" 2>&1 | grep -o -m1 "DICTIONARY_ALREADY_EXISTS"

${CLICKHOUSE_CLIENT} --query "
    SELECT * FROM \`${ordinary_dot}\`.c;
    SELECT * FROM \`${ordinary}\`.x;
    SELECT name FROM system.tables WHERE database = '${ordinary}' OR database = '${ordinary_dot}' ORDER BY name;
"
