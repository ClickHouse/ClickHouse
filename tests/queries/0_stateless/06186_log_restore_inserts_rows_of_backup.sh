#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, log-engine
# no-fasttest: the backups are on S3, and the encrypted disks are built only with SSL.
# no-replicated-database: the test detaches and attaches tables.
# log-engine: the test is about restoring `Log` and `TinyLog` tables.

# RESTORE of a `Log` or `TinyLog` table into a non-empty table must produce a consistent table whatever the
# files of the backup hold: the rows of the backup, or a refused restore that leaves the table as it was.
# The crafted backups below replace objects of an S3 backup; the manifest is left as it is.
# Each case adds its statements to three client calls that run at the end: SETUP creates the tables and the
# backups, RESTORES runs every RESTORE, and the third call reads the tables and drops them. A table is read only
# after the expected outcome of its restore, because a table damaged by a restore can fail every read.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

S3_DIR="backups/${CLICKHOUSE_TEST_UNIQUE_NAME}"

SETUP=""
RESTORES=""
RESTORE_IDS=""
CASES=()
# What to print, in order: "text <line>", "value <key of a line of the output of SETUP>" or "case <target table>".
OUTPUT=()
declare -A VALUE EXPECTED STATEMENTS OUTCOME

# A statement that replaces an object of the backup: $1 = the object, relative to S3_DIR; $2 = an expression
# that gives its new bytes.
function put_object()
{
    echo "INSERT INTO FUNCTION s3(s3_conn, filename = '${S3_DIR}/$1', format = 'RawBLOB') SETTINGS s3_truncate_on_insert = 1 SELECT $2;"
}

# An expression that gives the size of an object of the backup.
function object_size()
{
    echo "assumeNotNull((SELECT _size FROM s3(s3_conn, filename = '${S3_DIR}/$1', format = 'RawBLOB')))"
}

# $1 = the target table; $2 = the RESTORE query without SETTINGS; $3 = its settings. $4 = rows: the restore must
# leave a consistent table that takes the statements $5; refused: the table must stay unchanged, also after the
# statements $5; otherwise $5 reads the table whatever the outcome, and the function $4 prints what it read.
function add_case()
{
    local t=$1
    RESTORES+="$2 SETTINGS ${3:+$3, }id = '${CLICKHOUSE_DATABASE}_$t' FORMAT Null;"
    RESTORE_IDS+="${RESTORE_IDS:+, }'${CLICKHOUSE_DATABASE}_$t'"
    EXPECTED[$t]=$4
    STATEMENTS[$t]=$5
    [[ "$4" == "refused" ]] && SETUP+="SELECT '${t}_bytes', total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '$t';"
    CASES+=("$t")
    OUTPUT+=("case $t")
}

# A crafted backup restored into $1, which holds (1, 'a'), (2, 'b'): rows takes an INSERT, refused is reloaded.
function add_crafted_case()
{
    if [[ "$4" == "rows" ]]; then
        add_case "$1" "$2" "$3" rows "INSERT INTO $1 VALUES (5, 'e');"
    else
        add_case "$1" "$2" "$3" refused "DETACH TABLE $1; ATTACH TABLE $1;"
    fi
}

# The statements that create the target $1 of engine $2.
function create_target()
{
    echo "CREATE TABLE $1 (id UInt64, secret String) ENGINE = $2; INSERT INTO $1 VALUES (1, 'a'), (2, 'b');"
}

# Reads table $1: whether a read by 16 threads and the recorded row count agree with a read by 1 thread, then its rows.
function snapshot()
{
    echo "SELECT count(), sum(cityHash64(*)) FROM $1 SETTINGS max_threads = 1;
        SELECT count(), sum(cityHash64(*)) FROM $1 SETTINGS max_threads = 16;
        SELECT total_rows, total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '$1';
        SELECT '$1', * FROM $1 ORDER BY ALL SETTINGS max_threads = 1;
        SELECT 'end of snapshot';"
}

# Prints the snapshots $2 of table $1. $3 = total_bytes of the table before a refused restore, which must be unchanged.
function print_snapshots()
{
    local t=$1 first=1 read_1 read_16 total_rows total_bytes line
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
    done <<< "$2"
}

function print_reads()
{
    echo "$2"
}

OUTPUT+=("text --- honest backups with many types into a non-empty table")
COLS="id UInt64, aa Array(Array(Int64)), n Nested(x UInt32, y String), lc LowCardinality(String),
      lcn LowCardinality(Nullable(String)), alc Array(LowCardinality(String)), m Map(String, UInt64),
      tup Tuple(UInt8, Nullable(String)), et Tuple(), ea Array(UInt64), agg AggregateFunction(uniq, UInt64)"
ROWS="SELECT number, [range(number % 3), [toInt64(-number)]], range(number % 4), arrayMap(x -> toString(x), range(number % 4)),
      toString(number % 7), if(number % 5 = 0, NULL, toString(number % 11)), arrayMap(x -> toString(x % 3), range(number % 3)),
      map(toString(number % 2), number), (toUInt8(number % 200), if(number % 2, NULL, toString(number))), (), [],
      arrayReduce('uniqState', [number, number + 1])"
# The number of rows of $1 that match $2 and the sum of the hashes of the rows; $3 = max_threads; $4 = a key for
# the line in the output of SETUP.
function digest()
{
    echo "SELECT ${4:+'$4', }count(), sum(cityHash64(formatRow('TSV', id, aa, n.x, n.y, lc, lcn, alc, m, tup, et, ea,
        finalizeAggregation(agg)))) FROM $1 WHERE $2 SETTINGS max_threads = $3;"
}
function print_honest()
{
    local t=$1 after_src after_old read_1 read_16 read_attached
    { read -r after_src; read -r after_old; read -r read_1; read -r read_16; read -r read_attached; } <<< "$2"
    echo "$t rows of the backup: $([[ "$after_src" == "${VALUE[${t}_src]}" ]] && echo 1 || echo 0)"
    echo "$t old rows: $([[ "$after_old" == "${VALUE[$t]}" ]] && echo 1 || echo 0)"
    echo "$t after an INSERT, threads 1 = 16: $([[ "$read_1" == "$read_16" ]] && echo 1 || echo 0), after ATTACH: $([[ "$read_1" == "$read_attached" ]] && echo 1 || echo 0)"
    printf '%s\t%s\n' "$t" "${read_attached%%$'\t'*}"
}
for engine in Log TinyLog; do
    src="h_src_${engine}"
    t="h_${engine}"
    SETUP+="
        CREATE TABLE $src ($COLS) ENGINE = $engine;
        INSERT INTO $src $ROWS FROM numbers(1000);
        INSERT INTO $src $ROWS FROM numbers(1000, 2000);
        CREATE TABLE $t ($COLS) ENGINE = $engine;
        INSERT INTO $t $ROWS FROM numbers(100000, 10);
        BACKUP TABLE $src TO S3(s3_conn, '${S3_DIR}/$src') FORMAT Null;
        $(digest "$src" 1 1 "${t}_src")
        $(digest "$t" 1 1 "$t")"
    # A block of 1700 rows ends inside the rows of the second INSERT.
    add_case "$t" "RESTORE TABLE $src AS $t FROM S3(s3_conn, '${S3_DIR}/$src')" \
        "allow_non_empty_tables = 1, max_block_size = 1700" print_honest "
        $(digest "$t" 'id < 100000' 1)
        $(digest "$t" 'id >= 100000' 1)
        INSERT INTO $t $ROWS FROM numbers(200000, 3);
        $(digest "$t" 1 1)
        $(digest "$t" 1 16)
        DETACH TABLE $t;
        ATTACH TABLE $t;
        $(digest "$t" 1 16)"
done

OUTPUT+=("text --- allow_different_table_def = 1, Int64 data into a UInt64 column")
SETUP+="
    CREATE TABLE h3_src (id Int64, secret String) ENGINE = Log;
    INSERT INTO h3_src VALUES (-1, 'z');
    BACKUP TABLE h3_src TO S3(s3_conn, '${S3_DIR}/h3') FORMAT Null;
    $(create_target h3 Log)"
add_crafted_case h3 "RESTORE TABLE h3_src AS h3 FROM S3(s3_conn, '${S3_DIR}/h3')" "allow_non_empty_tables = 1, allow_different_table_def = 1" rows

OUTPUT+=("text --- Log, marks claim 2 rows over 1 row of data")
# One mark per file, 16 bytes each: the number of rows up to the end of the mark, then the offset of its block.
SETUP+="
    CREATE TABLE l1_src (id UInt64, secret String) ENGINE = Log;
    INSERT INTO l1_src VALUES (999, 'p');
    BACKUP TABLE l1_src TO S3(s3_conn, '${S3_DIR}/l1') FORMAT Null;
    $(create_target l1 Log)
    $(put_object "l1/data/${CLICKHOUSE_DATABASE}/l1_src/__marks.mrk" "unhex(repeat('0200000000000000' || '0000000000000000', 2))")"
add_crafted_case l1 "RESTORE TABLE l1_src AS l1 FROM S3(s3_conn, '${S3_DIR}/l1')" "allow_non_empty_tables = 1" rows

OUTPUT+=("text --- Log, the second mark is at the end of the data and claims a row")
l2_dir="l2/data/${CLICKHOUSE_DATABASE}/l2_src"
# The files of the marks are in the order of the columns.
SETUP+="
    CREATE TABLE l2_src (id UInt64, secret String) ENGINE = Log;
    INSERT INTO l2_src VALUES (999, 'p');
    INSERT INTO l2_src VALUES (998, 'q');
    BACKUP TABLE l2_src TO S3(s3_conn, '${S3_DIR}/l2') FORMAT Null;
    $(create_target l2 Log)
    $(put_object "$l2_dir/__marks.mrk" "concat(
        unhex(repeat('0100000000000000' || '0000000000000000', 2)),
        reinterpretAsFixedString(toUInt64(2)), reinterpretAsFixedString(toUInt64($(object_size "$l2_dir/id.bin"))),
        reinterpretAsFixedString(toUInt64(2)), reinterpretAsFixedString(toUInt64($(object_size "$l2_dir/secret.bin"))))")"
add_crafted_case l2 "RESTORE TABLE l2_src AS l2 FROM S3(s3_conn, '${S3_DIR}/l2')" "allow_non_empty_tables = 1" rows

for engine in Log TinyLog; do
    OUTPUT+=("text --- $engine, columns of different lengths")
    src="d_src_${engine}"
    t="d_${engine}"
    target_file="$src/data/${CLICKHOUSE_DATABASE}/$src/secret.bin"
    donor_file="d_donor_${engine}/data/${CLICKHOUSE_DATABASE}/d_donor_${engine}/secret.bin"
    SETUP+="
        CREATE TABLE $src (id UInt64, secret String) ENGINE = $engine;
        INSERT INTO $src VALUES (999, 'p'), (998, 'q');
        CREATE TABLE d_donor_${engine} (id UInt64, secret String) ENGINE = $engine;
        INSERT INTO d_donor_${engine} VALUES (997, 'pqr');
        BACKUP TABLE $src TO S3(s3_conn, '${S3_DIR}/$src') FORMAT Null;
        BACKUP TABLE d_donor_${engine} TO S3(s3_conn, '${S3_DIR}/d_donor_${engine}') FORMAT Null;
        $(create_target "$t" "$engine")
        SELECT '${t}_same_size', 'same size: ' || toString($(object_size "$target_file") = $(object_size "$donor_file"));
        $(put_object "$target_file" "raw_blob FROM s3(s3_conn, filename = '${S3_DIR}/$donor_file', format = 'RawBLOB')")"
    OUTPUT+=("value ${t}_same_size")
    add_crafted_case "$t" "RESTORE TABLE $src AS $t FROM S3(s3_conn, '${S3_DIR}/$src')" "allow_non_empty_tables = 1" refused
done

OUTPUT+=("text --- Log, bytes that do not decode")
l5_file="l5/data/${CLICKHOUSE_DATABASE}/l5_src/id.bin"
SETUP+="
    CREATE TABLE l5_src (id UInt64, secret String) ENGINE = Log;
    INSERT INTO l5_src VALUES (999, 'p');
    BACKUP TABLE l5_src TO S3(s3_conn, '${S3_DIR}/l5') FORMAT Null;
    $(create_target l5 Log)
    $(put_object "$l5_file" "repeat(char(0), $(object_size "$l5_file"))")"
add_crafted_case l5 "RESTORE TABLE l5_src AS l5 FROM S3(s3_conn, '${S3_DIR}/l5')" "allow_non_empty_tables = 1" refused

OUTPUT+=("text --- allow_different_table_def = 1, String data into a UInt64 column")
SETUP+="
    CREATE TABLE l6_src (id String, secret String) ENGINE = Log;
    INSERT INTO l6_src VALUES ('x', 'y');
    BACKUP TABLE l6_src TO S3(s3_conn, '${S3_DIR}/l6') FORMAT Null;
    $(create_target l6 Log)"
add_crafted_case l6 "RESTORE TABLE l6_src AS l6 FROM S3(s3_conn, '${S3_DIR}/l6')" "allow_non_empty_tables = 1, allow_different_table_def = 1" refused

# A default backup of a table on an encrypted disk keeps the disk's ciphertext.
for engine in Log TinyLog; do
    OUTPUT+=("text --- $engine, encrypted disks")
    src="e_src_${engine}"
    def="(id UInt64, s String, lc LowCardinality(String)) ENGINE = $engine SETTINGS disk"
    bk_enc="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${engine}_enc')"
    bk_dec="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_${engine}_dec')"
    SETUP+="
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

    add_case "e1_${engine}" "RESTORE TABLE $src AS e1_${engine} FROM $bk_enc" "" rows ""
    for t in "e2_${engine}" "e3_${engine}"; do
        bk=$bk_enc
        [[ "$t" == e3_* ]] && bk=$bk_dec
        add_case "$t" "RESTORE TABLE $src AS $t FROM $bk" "allow_non_empty_tables = 1" rows \
            "INSERT INTO $t VALUES (8, 'y', 'y'); DETACH TABLE $t; ATTACH TABLE $t;"
    done

    # On a disk without the key of the backup.
    for t in "e4_${engine}" "e5_${engine}"; do
        add_case "$t" "RESTORE TABLE $src AS $t FROM $bk_enc" "allow_non_empty_tables = 1, allow_different_table_def = 1" refused ""
    done
done

OUTPUT+=("text --- Log, the restore reads blocks of the query's max_block_size")
SETUP+="
    CREATE TABLE b_src (s String) ENGINE = Log;
    INSERT INTO b_src SELECT repeat('xx', 524288) FROM numbers(24);
    BACKUP TABLE b_src TO Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_b') FORMAT Null;"
# 24 rows of 1 MiB do not fit the memory limit in one block.
add_case b "RESTORE TABLE b_src AS b FROM Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_b')" \
    "max_block_size = 1, max_memory_usage = 25165824" print_reads "SELECT 'b', count(), sum(length(s)) FROM b;"

setup_out=$($CLICKHOUSE_CLIENT -m -q "$SETUP") || exit 1
while IFS=$'\t' read -r key value; do
    [[ -n "$key" ]] && VALUE[$key]=$value
done <<< "$setup_out"

# A RESTORE that fails does not stop the others; system.backups gives the outcome of each.
outcomes=$($CLICKHOUSE_CLIENT -m --ignore-error -q "$RESTORES
    SELECT replaceOne(id, '${CLICKHOUSE_DATABASE}_', ''),
        if(status = 'RESTORED', 'RESTORED', errorCodeToName(toInt32OrZero(extract(error, '^Code: ([0-9]+)'))))
    FROM system.backups WHERE id IN ($RESTORE_IDS)" 2>/dev/null)
while IFS=$'\t' read -r t r; do
    [[ -n "$t" ]] && OUTCOME[$t]=$r
done <<< "$outcomes"

reads=""
for t in "${CASES[@]}"; do
    expected=${EXPECTED[$t]}
    r=${OUTCOME[$t]}
    if [[ "$expected" == "rows" && "$r" != "RESTORED" ]]; then
        continue
    elif [[ "$expected" == "refused" && "$r" == "RESTORED" ]]; then
        sql="SELECT total_bytes FROM system.tables WHERE database = currentDatabase() AND name = '$t';"
    elif [[ "$expected" == "rows" || "$expected" == "refused" ]]; then
        sql="$(snapshot "$t") ${STATEMENTS[$t]:+${STATEMENTS[$t]} $(snapshot "$t")}"
    else
        sql=${STATEMENTS[$t]}
    fi
    reads+="SELECT 'begin $t'; $sql SELECT 'end $t';"
done
# The table `b` is created by its RESTORE.
tables=$(grep -oE 'CREATE TABLE [a-zA-Z0-9_]+' <<< "$SETUP" | cut -d ' ' -f 3; echo b)
reads+="DROP TABLE IF EXISTS ${tables//$'\n'/, };"
reads_out=$($CLICKHOUSE_CLIENT -m --ignore-error -q "$reads")

for action in "${OUTPUT[@]}"; do
    arg=${action#* }
    case ${action%% *} in
        text) echo "$arg" ;;
        value) echo "${VALUE[$arg]}" ;;
        case)
            t=$arg
            r=${OUTCOME[$t]}
            echo "$t restore: $r"
            chunk=$(awk -v t="$t" '$0 == "end " t { f = 0 } f; $0 == "begin " t { f = 1 }' <<< "$reads_out")
            case ${EXPECTED[$t]} in
                rows) [[ "$r" == "RESTORED" ]] && print_snapshots "$t" "$chunk" ;;
                refused)
                    if [[ "$r" == "RESTORED" ]]; then
                        echo "$t total_bytes unchanged: $([[ "$chunk" == "${VALUE[${t}_bytes]}" ]] && echo 1 || echo 0)"
                    else
                        print_snapshots "$t" "$chunk" "${VALUE[${t}_bytes]}"
                    fi ;;
                *) "${EXPECTED[$t]}" "$t" "$chunk" ;;
            esac ;;
    esac
done
