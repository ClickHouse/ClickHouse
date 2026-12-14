#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, log-engine
# no-fasttest: the backups are on S3, and the encrypted disks are built only with SSL.
# no-replicated-database: the test detaches and attaches tables.
# log-engine: the test is about restoring `Log` and `TinyLog` tables.

# RESTORE of a `Log` or `TinyLog` table into a non-empty table must produce a consistent table whatever the
# files of the backup hold: the rows of the backup, or a refused restore that leaves the table as it was.
# The crafted backups below replace objects of an S3 backup; the manifest is left as it is.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

S3_DIR="backups/${CLICKHOUSE_TEST_UNIQUE_NAME}"

# Prints RESTORED or the name of the error of the RESTORE.
function run_restore()
{
    local out
    out=$($CLICKHOUSE_CLIENT -q "$1" 2>&1)
    if [[ "$out" == *RESTORED* ]]; then
        echo "RESTORED"
    else
        echo "$out" | grep -m1 '^Code:' | grep -oE '\([A-Z_]+\)$' | tr -d '()'
    fi
}

# $1 = the object of the backup, relative to S3_DIR; $2 = an expression that gives its new bytes.
function put_object()
{
    $CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/$1', format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 SELECT $2"
}

# An expression that gives the size of an object of the backup.
function object_size()
{
    echo "assumeNotNull((SELECT _size FROM s3(s3_conn, filename = '${S3_DIR}/$1', format = 'RawBLOB')))"
}

# The rows of table $1, then whether a read by 16 threads and the recorded row count agree with them.
# $2 = statements after which the same is printed again; $3 = total_bytes of the table before a refused
# restore, which must be unchanged.
function show()
{
    local t=$1 snapshot out first=1 read_1 read_16 total_rows total_bytes line
    snapshot="
        SELECT count(), sum(cityHash64(*)) FROM $t SETTINGS max_threads = 1;
        SELECT count(), sum(cityHash64(*)) FROM $t SETTINGS max_threads = 16;
        SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '$t';
        SELECT '$t', * FROM $t ORDER BY ALL SETTINGS max_threads = 1;
        SELECT 'end of snapshot';"
    out=$($CLICKHOUSE_CLIENT -m -q "$snapshot ${2:+$2 $snapshot}") || return
    while IFS= read -r read_1; do
        IFS= read -r read_16
        IFS=$'\t' read -r total_rows total_bytes
        if [[ $first == 1 && $# -ge 3 ]]; then
            echo "$t total_bytes unchanged: $([[ "$total_bytes" == "$3" ]] && echo 1 || echo 0)"
        fi
        while IFS= read -r line && [[ "$line" != "end of snapshot" ]]; do
            echo "$line"
        done
        printf '%s\tthreads 1 = 16:\t%s\tcount = total_rows:\t%s\n' "$t" \
            "$([[ "$read_1" == "$read_16" ]] && echo 1 || echo 0)" \
            "$([[ "$total_rows" == '\N' || "$total_rows" == "${read_1%%$'\t'*}" ]] && echo 1 || echo 0)"
        first=0
    done <<< "$out"
}

function total_bytes()
{
    $CLICKHOUSE_CLIENT -q "SELECT total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '$1'"
}

# Restores a crafted backup into $1 holding (1, 'a'), (2, 'b'). $3 = rows: the restore must leave a
# consistent table that takes an INSERT; $3 = refused: the table must stay unchanged. The table is read
# only after the expected outcome, because a table damaged by a restore can fail every read.
function check_crafted()
{
    local t=$1 query=$2 expected=$3 bytes_before r
    [[ "$expected" == "refused" ]] && bytes_before=$(total_bytes "$t")
    r=$(run_restore "$query")
    echo "$t restore: $r"
    if [[ "$expected" == "rows" && "$r" == "RESTORED" ]]; then
        show "$t" "INSERT INTO $t VALUES (5, 'e');"
    elif [[ "$expected" == "refused" ]]; then
        if [[ "$r" == "RESTORED" ]]; then
            echo "$t total_bytes unchanged: $([[ "$(total_bytes "$t")" == "$bytes_before" ]] && echo 1 || echo 0)"
            return
        fi
        show "$t" "DETACH TABLE $t; ATTACH TABLE $t;" "$bytes_before"
    fi
}

# The statements that create the target $1 of engine $2.
function create_target()
{
    echo "CREATE TABLE $1 (id UInt64, secret String) ENGINE = $2; INSERT INTO $1 VALUES (1, 'a'), (2, 'b');"
}

echo "--- honest backups with many types into a non-empty table"
COLS="id UInt64, aa Array(Array(Int64)), n Nested(x UInt32, y String), lc LowCardinality(String),
      lcn LowCardinality(Nullable(String)), alc Array(LowCardinality(String)), m Map(String, UInt64),
      tup Tuple(UInt8, Nullable(String)), et Tuple(), ea Array(UInt64), agg AggregateFunction(uniq, UInt64)"
ROWS="SELECT number, [range(number % 3), [toInt64(-number)]], range(number % 4), arrayMap(x -> toString(x), range(number % 4)),
      toString(number % 7), if(number % 5 = 0, NULL, toString(number % 11)), arrayMap(x -> toString(x % 3), range(number % 3)),
      map(toString(number % 2), number), (toUInt8(number % 200), if(number % 2, NULL, toString(number))), (), [],
      arrayReduce('uniqState', [number, number + 1])"
# The number of rows of $1 that match $2 and the sum of the hashes of the rows; $3 = max_threads.
function digest()
{
    echo "SELECT count(), sum(cityHash64(formatRow('TSV', id, aa, n.x, n.y, lc, lcn, alc, m, tup, et, ea,
        finalizeAggregation(agg)))) FROM $1 WHERE $2 SETTINGS max_threads = $3;"
}
for engine in Log TinyLog; do
    src="h_src_${engine}"
    t="h_${engine}"
    before=$($CLICKHOUSE_CLIENT -m -q "
        CREATE TABLE $src ($COLS) ENGINE = $engine;
        INSERT INTO $src $ROWS FROM numbers(1000);
        INSERT INTO $src $ROWS FROM numbers(1000, 2000);
        CREATE TABLE $t ($COLS) ENGINE = $engine;
        INSERT INTO $t $ROWS FROM numbers(100000, 10);
        BACKUP TABLE $src TO S3(s3_conn, '${S3_DIR}/$src') FORMAT Null;
        $(digest "$src" 1 1)
        $(digest "$t" 1 1)")
    # A block of 1700 rows ends inside the rows of the second INSERT.
    echo "$t restore: $(run_restore "RESTORE TABLE $src AS $t FROM S3(s3_conn, '${S3_DIR}/$src') SETTINGS allow_non_empty_tables = 1, max_block_size = 1700")"
    after=$($CLICKHOUSE_CLIENT -m -q "$(digest "$t" 'id < 100000' 1) $(digest "$t" 'id >= 100000' 1)")
    echo "$t rows of the backup: $([[ "$(sed -n 1p <<< "$after")" == "$(sed -n 1p <<< "$before")" ]] && echo 1 || echo 0)"
    echo "$t old rows: $([[ "$(sed -n 2p <<< "$after")" == "$(sed -n 2p <<< "$before")" ]] && echo 1 || echo 0)"
    reads=$($CLICKHOUSE_CLIENT -m -q "
        INSERT INTO $t $ROWS FROM numbers(200000, 3);
        $(digest "$t" 1 1)
        $(digest "$t" 1 16)
        DETACH TABLE $t;
        ATTACH TABLE $t;
        $(digest "$t" 1 16)")
    { read -r read_1; read -r read_16; read -r read_attached; } <<< "$reads"
    echo "$t after an INSERT, threads 1 = 16: $([[ "$read_1" == "$read_16" ]] && echo 1 || echo 0), after ATTACH: $([[ "$read_1" == "$read_attached" ]] && echo 1 || echo 0)"
    printf '%s\t%s\n' "$t" "${read_attached%%$'\t'*}"
done

echo "--- allow_different_table_def = 1, Int64 data into a UInt64 column"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE h3_src (id Int64, secret String) ENGINE = Log;
    INSERT INTO h3_src VALUES (-1, 'z');
    BACKUP TABLE h3_src TO S3(s3_conn, '${S3_DIR}/h3') FORMAT Null;
    $(create_target h3 Log)"
check_crafted h3 "RESTORE TABLE h3_src AS h3 FROM S3(s3_conn, '${S3_DIR}/h3') SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1" rows

echo "--- Log, marks claim 2 rows over 1 row of data"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE l1_src (id UInt64, secret String) ENGINE = Log;
    INSERT INTO l1_src VALUES (999, 'p');
    BACKUP TABLE l1_src TO S3(s3_conn, '${S3_DIR}/l1') FORMAT Null;
    $(create_target l1 Log)"
# One mark per file, 16 bytes each: the number of rows up to the end of the mark, then the offset of its block.
put_object "l1/data/${CLICKHOUSE_DATABASE}/l1_src/__marks.mrk" "unhex(repeat('0200000000000000' || '0000000000000000', 2))"
check_crafted l1 "RESTORE TABLE l1_src AS l1 FROM S3(s3_conn, '${S3_DIR}/l1') SETTINGS allow_non_empty_tables = 1" rows

echo "--- Log, the second mark is at the end of the data and claims a row"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE l2_src (id UInt64, secret String) ENGINE = Log;
    INSERT INTO l2_src VALUES (999, 'p');
    INSERT INTO l2_src VALUES (998, 'q');
    BACKUP TABLE l2_src TO S3(s3_conn, '${S3_DIR}/l2') FORMAT Null;
    $(create_target l2 Log)"
l2_dir="l2/data/${CLICKHOUSE_DATABASE}/l2_src"
# The files of the marks are in the order of the columns.
put_object "$l2_dir/__marks.mrk" "concat(
    unhex(repeat('0100000000000000' || '0000000000000000', 2)),
    reinterpretAsFixedString(toUInt64(2)), reinterpretAsFixedString(toUInt64($(object_size "$l2_dir/id.bin"))),
    reinterpretAsFixedString(toUInt64(2)), reinterpretAsFixedString(toUInt64($(object_size "$l2_dir/secret.bin"))))"
check_crafted l2 "RESTORE TABLE l2_src AS l2 FROM S3(s3_conn, '${S3_DIR}/l2') SETTINGS allow_non_empty_tables = 1" rows

for engine in Log TinyLog; do
    echo "--- $engine, columns of different lengths"
    src="d_src_${engine}"
    t="d_${engine}"
    target_file="$src/data/${CLICKHOUSE_DATABASE}/$src/secret.bin"
    donor_file="d_donor_${engine}/data/${CLICKHOUSE_DATABASE}/d_donor_${engine}/secret.bin"
    $CLICKHOUSE_CLIENT -m -q "
        CREATE TABLE $src (id UInt64, secret String) ENGINE = $engine;
        INSERT INTO $src VALUES (999, 'p'), (998, 'q');
        CREATE TABLE d_donor_${engine} (id UInt64, secret String) ENGINE = $engine;
        INSERT INTO d_donor_${engine} VALUES (997, 'pqr');
        BACKUP TABLE $src TO S3(s3_conn, '${S3_DIR}/$src') FORMAT Null;
        BACKUP TABLE d_donor_${engine} TO S3(s3_conn, '${S3_DIR}/d_donor_${engine}') FORMAT Null;
        $(create_target "$t" "$engine")
        SELECT 'same size: ' || toString($(object_size "$target_file") = $(object_size "$donor_file"));"
    put_object "$target_file" "raw_blob FROM s3(s3_conn, filename = '${S3_DIR}/$donor_file', format = 'RawBLOB')"
    check_crafted "$t" "RESTORE TABLE $src AS $t FROM S3(s3_conn, '${S3_DIR}/$src') SETTINGS allow_non_empty_tables = 1" refused
done

echo "--- Log, bytes that do not decode"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE l5_src (id UInt64, secret String) ENGINE = Log;
    INSERT INTO l5_src VALUES (999, 'p');
    BACKUP TABLE l5_src TO S3(s3_conn, '${S3_DIR}/l5') FORMAT Null;
    $(create_target l5 Log)"
l5_file="l5/data/${CLICKHOUSE_DATABASE}/l5_src/id.bin"
put_object "$l5_file" "repeat(char(0), $(object_size "$l5_file"))"
check_crafted l5 "RESTORE TABLE l5_src AS l5 FROM S3(s3_conn, '${S3_DIR}/l5') SETTINGS allow_non_empty_tables = 1" refused

echo "--- allow_different_table_def = 1, String data into a UInt64 column"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE l6_src (id String, secret String) ENGINE = Log;
    INSERT INTO l6_src VALUES ('x', 'y');
    BACKUP TABLE l6_src TO S3(s3_conn, '${S3_DIR}/l6') FORMAT Null;
    $(create_target l6 Log)"
check_crafted l6 "RESTORE TABLE l6_src AS l6 FROM S3(s3_conn, '${S3_DIR}/l6') SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1" refused

# A default backup of a table on an encrypted disk keeps the disk's ciphertext.
for engine in Log TinyLog; do
    echo "--- $engine, encrypted disks"
    src="e_src_${engine}"
    def="(id UInt64, s String, lc LowCardinality(String)) ENGINE = $engine SETTINGS disk"
    bk_enc="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${engine}_enc')"
    bk_dec="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${engine}_dec')"
    $CLICKHOUSE_CLIENT -m -q "
        CREATE TABLE $src $def = 's3_no_cache_encrypted';
        INSERT INTO $src VALUES (1, 'a', 'a');
        INSERT INTO $src VALUES (2, 'b', 'b');
        BACKUP TABLE $src TO $bk_enc FORMAT Null;
        BACKUP TABLE $src TO $bk_dec SETTINGS decrypt_files_from_encrypted_disks = 1 FORMAT Null;
        CREATE TABLE e1_${engine} $def = 's3_no_cache_encrypted';
        CREATE TABLE e2_${engine} $def = 's3_no_cache_encrypted';
        CREATE TABLE e3_${engine} $def = 's3_no_cache_encrypted';
        CREATE TABLE e4_${engine} $def = 's3_no_cache';
        CREATE TABLE e5_${engine} $def = 's3_no_cache_encrypted_double';
        INSERT INTO e2_${engine} VALUES (7, 'x', 'x');
        INSERT INTO e3_${engine} VALUES (7, 'x', 'x');
        INSERT INTO e4_${engine} VALUES (7, 'x', 'x');
        INSERT INTO e5_${engine} VALUES (7, 'x', 'x');"

    t="e1_${engine}"
    r=$(run_restore "RESTORE TABLE $src AS $t FROM $bk_enc")
    echo "$t restore: $r"
    [[ "$r" == "RESTORED" ]] && show "$t"

    for t in "e2_${engine}" "e3_${engine}"; do
        bk=$bk_enc
        [[ "$t" == e3_* ]] && bk=$bk_dec
        r=$(run_restore "RESTORE TABLE $src AS $t FROM $bk SETTINGS allow_non_empty_tables = 1")
        echo "$t restore: $r"
        [[ "$r" == "RESTORED" ]] && show "$t" "INSERT INTO $t VALUES (8, 'y', 'y'); DETACH TABLE $t; ATTACH TABLE $t;"
    done

    # On a disk without the key of the backup.
    for t in "e4_${engine}" "e5_${engine}"; do
        bytes_before=$(total_bytes "$t")
        r=$(run_restore "RESTORE TABLE $src AS $t FROM $bk_enc SETTINGS allow_non_empty_tables = 1, allow_different_table_def = 1")
        echo "$t restore: $r"
        [[ "$r" != "RESTORED" ]] && show "$t" "" "$bytes_before"
    done
done

echo "--- Log, the restore reads blocks of the query's max_block_size"
$CLICKHOUSE_CLIENT -m -q "
    CREATE TABLE b_src (s String) ENGINE = Log;
    INSERT INTO b_src SELECT repeat('xx', 524288) FROM numbers(24);
    BACKUP TABLE b_src TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_b') FORMAT Null;"
# 24 rows of 1 MiB do not fit the memory limit in one block.
echo "b restore: $(run_restore "RESTORE TABLE b_src AS b FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_b') SETTINGS max_block_size = 1, max_memory_usage = 25165824")"
$CLICKHOUSE_CLIENT -q "SELECT 'b', count(), sum(length(s)) FROM b"
