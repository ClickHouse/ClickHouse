#!/usr/bin/env bash
# `clickhouse-client --dump-schema` creates a source before an object that reads it through `loop` over a table function
# or over computed names, or through a named collection, whose table the client cannot see.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# The object `aaa` of database ${D}_$1, created by $2, reads `zzz_src` when it is created, so the dump must create
# `zzz_src` before it although `aaa` is before `zzz_src` by name.
check() {
    local db="${D}_$1"
    run "
CREATE DATABASE $db;
CREATE TABLE $db.base (id UInt64, v UInt64) ENGINE = Memory;
CREATE VIEW $db.zzz_src AS SELECT id, v FROM $db.base;
$2"
    $CLICKHOUSE_CLIENT --dump-schema="$db" > "$WORK/$1.sql"
    heads "$WORK/$1.sql"
    round_trip "$db"
    drop "$db"
}

run "
CREATE NAMED COLLECTION ${D}_rnc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_r', table = 'zzz_src';
CREATE NAMED COLLECTION ${D}_dnc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, db = '${D}_n', table = 'zzz_src';
"

check m "CREATE MATERIALIZED VIEW ${D}_m.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_m.base AS b INNER JOIN loop(merge('${D}_m', '^zzz_src\$')) AS l ON b.id = l.id"
check c "CREATE MATERIALIZED VIEW ${D}_c.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_c.base AS b INNER JOIN loop(concat('${D}_c', ''), concat('zzz_src', '')) AS l ON b.id = l.id"
check r "CREATE MATERIALIZED VIEW ${D}_r.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_r.base AS b INNER JOIN remote(${D}_rnc) AS l ON b.id = l.id"
check n "CREATE DICTIONARY ${D}_n.aaa (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_dnc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0)"

run "DROP NAMED COLLECTION ${D}_rnc; DROP NAMED COLLECTION ${D}_dnc"
rm -rf "$WORK"
