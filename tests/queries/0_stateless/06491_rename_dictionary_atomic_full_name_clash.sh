#!/usr/bin/env bash

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A dictionary of an `Atomic` database is registered in the loader by its UUID, but `CREATE DICTIONARY` and
# `ATTACH DICTIONARY` still check that its full name is not taken by a dictionary of an `Ordinary` database
# (or from *.xml config files). A rename to such a name fails too, otherwise the dictionary fails to be
# attached at the next start.

ordinary="${CLICKHOUSE_DATABASE}_r"
ordinary_src="${CLICKHOUSE_DATABASE}_o"
atomic_dot="${CLICKHOUSE_DATABASE}_r.b"
atomic="${CLICKHOUSE_DATABASE}_q"
atomic_new="${CLICKHOUSE_DATABASE}_r.s"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "
        DROP DATABASE IF EXISTS \`${ordinary}\` SYNC;
        DROP DATABASE IF EXISTS \`${ordinary_src}\` SYNC;
        DROP DATABASE IF EXISTS \`${atomic_dot}\` SYNC;
        DROP DATABASE IF EXISTS \`${atomic}\` SYNC;
        DROP DATABASE IF EXISTS \`${atomic_new}\` SYNC;
        DROP TABLE IF EXISTS t1;
        DROP TABLE IF EXISTS t2;
    "
}

trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --allow_deprecated_database_ordinary 1 --query "
    CREATE DATABASE \`${ordinary}\` ENGINE = Ordinary;
    CREATE DATABASE \`${ordinary_src}\` ENGINE = Ordinary;
    CREATE DATABASE \`${atomic_dot}\` ENGINE = Atomic;
    CREATE DATABASE \`${atomic}\` ENGINE = Atomic;
"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t1 (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE t2 (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t1 VALUES (1, 'first dictionary');
    INSERT INTO t2 VALUES (1, 'second dictionary');
    CREATE DICTIONARY \`${ordinary}\`.\`b.c\` (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't1')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY \`${ordinary}\`.\`s.c\` (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't1')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY \`${atomic_dot}\`.x (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't2')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY \`${ordinary_src}\`.y (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't2')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY \`${atomic}\`.c (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '${CLICKHOUSE_DATABASE}' TABLE 't2')) LAYOUT(FLAT()) LIFETIME(0);
"

# Inside an `Atomic` database: `r.b`.`c` has the full name of `r`.`b.c`.
${CLICKHOUSE_CLIENT} --query "RENAME DICTIONARY \`${atomic_dot}\`.x TO \`${atomic_dot}\`.c" 2>&1 | grep -o -m1 "DICTIONARY_ALREADY_EXISTS"
# From an `Ordinary` database to an `Atomic` one.
${CLICKHOUSE_CLIENT} --query "RENAME DICTIONARY \`${ordinary_src}\`.y TO \`${atomic_dot}\`.c" 2>&1 | grep -o -m1 "DICTIONARY_ALREADY_EXISTS"
# The whole `Atomic` database: `r.s`.`c` has the full name of `r`.`s.c`.
${CLICKHOUSE_CLIENT} --query "RENAME DATABASE \`${atomic}\` TO \`${atomic_new}\`" 2>&1 | grep -o -m1 "DICTIONARY_ALREADY_EXISTS"

${CLICKHOUSE_CLIENT} --query "
    SELECT * FROM \`${ordinary}\`.\`b.c\`;
    SELECT * FROM \`${atomic_dot}\`.x;
    SELECT * FROM \`${ordinary_src}\`.y;
    SELECT * FROM \`${atomic}\`.c;
    SELECT substring(database, length('${CLICKHOUSE_DATABASE}') + 1) AS db, name FROM system.tables WHERE startsWith(database, '${CLICKHOUSE_DATABASE}_') ORDER BY db, name;
"
