#!/usr/bin/env bash
# `clickhouse-client --dump-schema` creates a source before an object that reads it through `loop` over a table function
# or over computed names, or through a named collection, whose table the client cannot see.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./04836_client_dump_schema.lib
. "$CUR_DIR"/04836_client_dump_schema.lib
exec < /dev/null

# The objects `aa*` of database ${D}_$1, created by $2, read `zzz_src` when they are created, so the dump must create
# `zzz_src` before them although they are before `zzz_src` by name.
check() {
    local db="${D}_$1"
    run "
CREATE NAMED COLLECTION ${db}_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '$db', table = 'zzz_src';
CREATE DATABASE $db;
CREATE TABLE $db.base (id UInt64, v UInt64) ENGINE = Memory;
CREATE VIEW $db.zzz_src AS SELECT id, v FROM $db.base;
$2"
    $CLICKHOUSE_CLIENT --dump-schema="$db" > "$WORK/$1.sql" 2>/dev/null
    heads "$WORK/$1.sql"
    round_trip "$db"
    echo "cyclic dependencies: $(grep -c 'cyclic dependencies' "$WORK/dump.err")"
    drop "$db"
    run "DROP NAMED COLLECTION ${db}_nc"
}

check m "CREATE MATERIALIZED VIEW ${D}_m.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_m.base AS b INNER JOIN loop(merge('${D}_m', '^zzz_src\$')) AS l ON b.id = l.id"
check c "CREATE MATERIALIZED VIEW ${D}_c.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_c.base AS b INNER JOIN loop(concat('${D}_c', ''), concat('zzz_src', '')) AS l ON b.id = l.id"
check r "CREATE MATERIALIZED VIEW ${D}_r.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_r.base AS b INNER JOIN remote(${D}_r_nc) AS l ON b.id = l.id"
check n "CREATE DICTIONARY ${D}_n.aaa (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_n_nc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0)"
# `remote` folds a computed database or table name, which can then be any, also in a dictionary's query.
check d "CREATE MATERIALIZED VIEW ${D}_d.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_d.base AS b INNER JOIN remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', concat('${D}_d', ''), 'zzz_src') AS l ON b.id = l.id"
# An empty database of `remote` is the current one.
check e "USE ${D}_e;
CREATE MATERIALIZED VIEW ${D}_e.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_e.base AS b INNER JOIN remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '', 'zzz_src') AS l ON b.id = l.id"
check t "CREATE MATERIALIZED VIEW ${D}_t.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_t.base AS b INNER JOIN remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', '${D}_t', concat('zzz', '_src')) AS l ON b.id = l.id"
check q "CREATE DICTIONARY ${D}_q.aaa (id UInt64, v UInt64) PRIMARY KEY id
SOURCE(CLICKHOUSE(QUERY 'SELECT id, v FROM remote(''127.0.0.1:${CLICKHOUSE_PORT_TCP}'', concat(''${D}_q'', ''''), ''zzz_src'')'))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0)"
# Two readers of a named collection and a view of one of them are ordered without a cycle.
check w "CREATE MATERIALIZED VIEW ${D}_w.aaa ENGINE = Memory AS
SELECT b.id AS id FROM ${D}_w.base AS b INNER JOIN remote(${D}_w_nc) AS l ON b.id = l.id;
CREATE DICTIONARY ${D}_w.aab (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_w_nc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE VIEW ${D}_w.aac AS SELECT id FROM ${D}_w.aaa"

# `--dump-schema-dir` replays the file of a reader of a named collection after the files it may read, but a file that
# needs the reader's database first stays after it, with a warning instead of a refusal.
dir_round_trip() {
    $CLICKHOUSE_CLIENT --dump-schema="$1" --dump-schema-dir="$WORK/$2" > "$WORK/$2.txt" 2> "$WORK/$2.err"
    echo "dump rc=$?"
    normalize < "$WORK/$2.txt"
    normalize < "$WORK/$2.err"
    local names
    IFS=, read -ra names <<< "$1"
    drop "${names[@]}"
    for file in $(grep -oE '[^ ]+\.sql$' "$WORK/$2.txt"); do
        $CLICKHOUSE_CLIENT --multiquery --queries-file "$file" || echo "replay of $(basename "$file" | normalize) failed"
    done
    $CLICKHOUSE_CLIENT --dump-schema="$1" --dump-schema-dir="$WORK/$2_again" > /dev/null 2>&1
    diff -r "$WORK/$2" "$WORK/$2_again" && echo 'equal'
    drop "${names[@]}"
}
run "
CREATE NAMED COLLECTION ${D}_dir_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_dz', table = 'src';
CREATE DATABASE ${D}_da;
CREATE DATABASE ${D}_dz;
CREATE TABLE ${D}_dz.src (id UInt64, v UInt64) ENGINE = Memory;
CREATE DICTIONARY ${D}_da.d (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_dir_nc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE NAMED COLLECTION ${D}_own_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_dx', table = 'base';
CREATE DATABASE ${D}_dx;
CREATE DATABASE ${D}_dy;
CREATE TABLE ${D}_dx.base (id UInt64, v UInt64) ENGINE = Memory;
CREATE DICTIONARY ${D}_dx.d (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_own_nc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE VIEW ${D}_dy.v AS SELECT id FROM ${D}_dx.base"
dir_round_trip "${D}_da,${D}_dz" dir_read
dir_round_trip "${D}_dx,${D}_dy" dir_own
run "DROP NAMED COLLECTION ${D}_dir_nc; DROP NAMED COLLECTION ${D}_own_nc"

# `zzz` reads `aaa` through a named collection, and this session cannot see the collections' values, so the dump
# cannot order the two eager dictionaries and says so.
run "
CREATE NAMED COLLECTION ${D}_base_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_cc', table = 'base';
CREATE NAMED COLLECTION ${D}_aaa_nc AS host = '127.0.0.1', port = ${CLICKHOUSE_PORT_TCP}, database = '${D}_cc', table = 'aaa';
CREATE DATABASE ${D}_cc;
CREATE TABLE ${D}_cc.base (id UInt64, v UInt64) ENGINE = Memory;
CREATE DICTIONARY ${D}_cc.aaa (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_base_nc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0);
CREATE DICTIONARY ${D}_cc.zzz (id UInt64, v UInt64) PRIMARY KEY id SOURCE(CLICKHOUSE(NAME ${D}_aaa_nc))
LAYOUT(FLAT()) LIFETIME(0) SETTINGS(dictionary_lazy_load = 0)"
$CLICKHOUSE_CLIENT --dump-schema="${D}_cc" 2>&1 > /dev/null | normalize
drop "${D}_cc"
run "DROP NAMED COLLECTION ${D}_base_nc; DROP NAMED COLLECTION ${D}_aaa_nc"

# `url` reads the structure of its named collection, whose `DEFAULT` reads `zzz_src`, although this session cannot see it.
run "
CREATE NAMED COLLECTION ${D}_url_nc AS url = 'http://127.0.0.1:1/unused', format = 'TSV',
    structure = 'k UInt64, b UInt8 DEFAULT k IN ${D}_u.zzz_src';
CREATE DATABASE ${D}_u;
CREATE TABLE ${D}_u.zzz_src (k UInt64) ENGINE = Memory;
CREATE TABLE ${D}_u.aaa_proxy (k UInt64) AS url(${D}_url_nc)"
$CLICKHOUSE_CLIENT --dump-schema="${D}_u" > "$WORK/u.sql" 2>/dev/null
heads "$WORK/u.sql"
round_trip "${D}_u"
drop "${D}_u"
run "DROP NAMED COLLECTION ${D}_url_nc"

rm -rf "$WORK"
