#!/usr/bin/env bash

# Creation of a database with the Ordinary engine emits a warning.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# In an `Ordinary` database a dictionary is registered in the loader by its full name, so `r.b`.c and r.`b.c`
# are the same dictionary there. `RENAME DICTIONARY` fails for such a name, like `CREATE DICTIONARY` does.

DB="${CLICKHOUSE_DATABASE}_r"
DB_DOT="${CLICKHOUSE_DATABASE}_r.b"

$CLICKHOUSE_CLIENT -n --allow_deprecated_database_ordinary=1 -q "
    CREATE TABLE t1 (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    CREATE TABLE t2 (id UInt64, v String) ENGINE = MergeTree ORDER BY id;
    INSERT INTO t1 VALUES (1, 'first dictionary');
    INSERT INTO t2 VALUES (1, 'second dictionary');
    CREATE DATABASE \`$DB\` ENGINE = Ordinary;
    CREATE DATABASE \`$DB_DOT\` ENGINE = Ordinary;
    CREATE DICTIONARY \`$DB_DOT\`.c (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '$CLICKHOUSE_DATABASE' TABLE 't1')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY \`$DB\`.x (id UInt64, v String) PRIMARY KEY id SOURCE(CLICKHOUSE(DB '$CLICKHOUSE_DATABASE' TABLE 't2')) LAYOUT(FLAT()) LIFETIME(0);
"

$CLICKHOUSE_CLIENT -q "RENAME DICTIONARY \`$DB\`.x TO \`$DB\`.\`b.c\`" 2>&1 | grep -o -m1 "DICTIONARY_ALREADY_EXISTS"

$CLICKHOUSE_CLIENT -n -q "
    SELECT * FROM \`$DB_DOT\`.c;
    SELECT * FROM \`$DB\`.x;
    SELECT name FROM system.tables WHERE database IN ('$DB', '$DB_DOT') ORDER BY name;
"

$CLICKHOUSE_CLIENT -n -q "
    DROP DATABASE \`$DB\`;
    DROP DATABASE \`$DB_DOT\`;
"
