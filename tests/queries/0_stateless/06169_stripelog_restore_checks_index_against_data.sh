#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires S3

# A backup is user input: RESTORE into a StripeLog table must not keep an index that does not describe the restored data.

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function url() { echo "http://localhost:11111/test/backups/$CLICKHOUSE_DATABASE/stripelog_index_$1"; }
function location() { echo "S3('$(url "$1")', 'test', 'testtest')"; }
# `_path` starts with the bucket name, the URL of the file does not.
function file_url() {
    echo "http://localhost:11111/$($CLICKHOUSE_CLIENT -q "SELECT _path FROM s3('$(url "$1")/**', 'test', 'testtest', 'One') WHERE _path LIKE '%$2'")"
}
function fetch() { $CLICKHOUSE_CLIENT -q "SELECT * FROM s3('$(file_url "$1" "$2")', 'test', 'testtest', 'RawBLOB') FORMAT RawBLOB"; }
function upload() { $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('$1', 'test', 'testtest', 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 FORMAT RawBLOB"; }
function backup() { $CLICKHOUSE_CLIENT -q "BACKUP TABLE $1 TO $(location "$2") FORMAT Null"; }
# The index of a block with two columns, uncompressed, is one row of this structure.
index_row="nc UInt8, nr UInt8, n1 String, t1 String, o1 UInt64, d1 UInt64, n2 String, t2 String, o2 UInt64, d2 UInt64"
# Prints the first block of the index of backup $1 (uncompressed) as `index_row` columns, with the given expressions.
function rewrite_index() {
    fetch "$1" /index.mrk | $CLICKHOUSE_COMPRESSOR --decompress | upload "$(url "$1")_index_raw"
    $CLICKHOUSE_CLIENT -q "SELECT $2 FROM s3('$(url "$1")_index_raw', 'test', 'testtest', 'RowBinary', '$index_row') LIMIT 1 FORMAT RowBinary"
}
function refused() {
    $CLICKHOUSE_CLIENT -q "RESTORE TABLE ${3:-src} AS t FROM $(location "$1") SETTINGS allow_non_empty_tables = 1$4 FORMAT Null" 2>&1 \
        | grep -q -F "$2" && echo "$1 refused: 1" || echo "$1 refused: 0"
}

$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE t (id UInt64, secret String) ENGINE = StripeLog;
    INSERT INTO t SETTINGS async_insert = 0 VALUES (1, 'a'), (2, 'b');
    CREATE TABLE src (id UInt64, secret String) ENGINE = StripeLog;
    INSERT INTO src SETTINGS async_insert = 0 VALUES (999, 'p');
    CREATE TABLE twice (id UInt64, secret String) ENGINE = StripeLog;
    INSERT INTO twice SETTINGS async_insert = 0 VALUES (999, 'p');
    INSERT INTO twice SETTINGS async_insert = 0 VALUES (999, 'p');
    CREATE TABLE reordered (secret String, id UInt64) ENGINE = StripeLog;
    INSERT INTO reordered SETTINGS async_insert = 0 VALUES ('p', 999);
    CREATE TABLE narrow (id UInt64) ENGINE = StripeLog;
    INSERT INTO narrow SETTINGS async_insert = 0 VALUES (999);
    CREATE TABLE typed (id String, secret String) ENGINE = StripeLog;
    INSERT INTO typed SETTINGS async_insert = 0 VALUES ('abc', 'p');
"

for name in honest c1 c2 c3 c4 c6 c7; do backup src $name; done
backup twice d1
backup reordered d2
backup narrow d3
backup typed c5

echo 'a backup with its own index'
$CLICKHOUSE_CLIENT -q "RESTORE TABLE src AS t FROM $(location honest) SETTINGS allow_non_empty_tables = 1 FORMAT Null"
$CLICKHOUSE_CLIENT -q "SELECT id, secret FROM t ORDER BY id"
$CLICKHOUSE_CLIENT -q "INSERT INTO t SETTINGS async_insert = 0 VALUES (3, 'c')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t"

echo 'the index of another backup'
for n in 1 2 3; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3('$(file_url c$n /index.mrk)', 'test', 'testtest', 'RawBLOB')
        SELECT * FROM s3('$(file_url d$n /index.mrk)', 'test', 'testtest', 'RawBLOB') SETTINGS s3_truncate_on_insert = 1"
done
# More blocks than the data, columns at the positions of other columns, a column of the table missing.
refused c1 INCORRECT_INDEX
refused c2 INCORRECT_INDEX
refused c3 INCORRECT_INDEX

echo 'an offset before the restored data'
# The offsets of the first block of `t`, minus the size of the data of `t`: shifted by that size, they point to the data of `t`.
backup t tb
old_size=$($CLICKHOUSE_CLIENT -q "SELECT _size FROM s3('$(file_url tb /data.bin)', 'test', 'testtest', 'One')")
rewrite_index tb "nc, nr, n1, t1, toUInt64(toInt64(o1) - $old_size), d1, n2, t2, toUInt64(toInt64(o2) - $old_size), d2" \
    | $CLICKHOUSE_COMPRESSOR | upload "$(file_url c4 /index.mrk)"
refused c4 INCORRECT_INDEX

echo 'data of another type than the definition'
definition=$(fetch c5 /typed.sql)
definition=${definition/\`id\` String/\`id\` UInt64}
[[ "$definition" == *'`id` UInt64'* ]] && echo 'definition rewritten'
echo -n "$definition" | upload "$(file_url c5 /typed.sql)"
refused c5 CANNOT_PARSE_TEXT typed

echo 'a block with a column twice'
# The structure of the index is checked with any settings.
rewrite_index c6 "3::UInt8, nr, n1, t1, o1, d1, n1, t1, o1, d1, n2, t2, o2, d2" | $CLICKHOUSE_COMPRESSOR | upload "$(file_url c6 /index.mrk)"
refused c6 INCORRECT_INDEX src ', allow_different_table_def = 1'

echo 'a block without columns'
{ printf '\x00\x00'; fetch c7 /index.mrk | $CLICKHOUSE_COMPRESSOR --decompress; } | $CLICKHOUSE_COMPRESSOR | upload "$(file_url c7 /index.mrk)"
refused c7 INCORRECT_INDEX src ', allow_different_table_def = 1'

echo 'the table after the refused restores'
$CLICKHOUSE_CLIENT -q "SELECT id, secret FROM t ORDER BY id"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM t"
$CLICKHOUSE_CLIENT -m -q "
    INSERT INTO t SETTINGS async_insert = 0 VALUES (4, 'd');
    DETACH TABLE t;
    ATTACH TABLE t;
    SELECT id, secret FROM t ORDER BY id;
"

$CLICKHOUSE_CLIENT -q "DROP TABLE t; DROP TABLE src; DROP TABLE twice; DROP TABLE reordered; DROP TABLE narrow; DROP TABLE typed"
