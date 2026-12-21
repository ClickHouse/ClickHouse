#!/usr/bin/env bash
# Tags: no-random-merge-tree-settings, no-shared-merge-tree, no-object-storage, no-replicated-database, no-parallel-replicas

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A column stream of a Wide part that ends before the rows its marks cover - a data file that is
# empty, or cut at a compressed-block boundary - used to end the deserialization quietly.
# `fillMissingColumns` then filled the rest of the column with defaults, so a SELECT returned
# defaults and a merge wrote them into the new part, which passed CHECK TABLE. The Wide reader now
# fails the read with CANNOT_READ_ALL_DATA, as the compact reader does, so both the SELECT and the
# merge fail instead of writing defaults.
#
# The files are damaged while the server is running: the part is already loaded, so the read path
# is what sees the truncation. A fresh load would instead detach the part as broken-on-start,
# because the load-time consistency check compares the file sizes against checksums.txt.

WORKING_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORKING_DIR}"
mkdir -p "${WORKING_DIR}"

TABLES="t_06317_a t_06317_b t_06317_c t_06317_healthy t_06317_nested t_06317_variant"

function cleanup()
{
    for table in ${TABLES}
    do
        $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${table} SYNC" 2>/dev/null || true
    done
    rm -rf "${WORKING_DIR}"
}
trap cleanup EXIT

function query()
{
    $CLICKHOUSE_CLIENT --multiquery -q "$1" </dev/null \
        || { echo "query failed: $1" >&2; exit 1; }
}

# One line of the result, or `error <NAME>` for a failed query, or `ok` when the query returns
# nothing. stdout and stderr are read separately: the exception line is
# `Code: NNN. DB::Exception: ... (NAME) (version ...)`, either printed by the client or in the
# `message` column of CHECK TABLE.
function show()
{
    local out
    out=$($CLICKHOUSE_CLIENT --multiquery -q "$1" 2>"${WORKING_DIR}/stderr.txt" || true)
    if [ -z "${out}" ]
    then
        out=$(grep -m1 -E '^Code: [0-9]+\. DB::Exception' "${WORKING_DIR}/stderr.txt" || true)
        if [ -z "${out}" ]
        then
            out=$(grep -m1 -E 'Code: [0-9]+\. DB::Exception' "${WORKING_DIR}/stderr.txt" || true)
        fi
        if [ -z "${out}" ]
        then
            echo ok
            return
        fi
    fi
    echo "${out}" | tr '\t' ' ' | sed -E 's/ +$//; s/Code: [0-9]+\. DB::Exception.*\(([A-Z][A-Z0-9_]+)\)( \(version.*)?$/error \1/'
}

# One part, Wide and Full: the manipulation below truncates a column's .bin file by its absolute
# path, which a Packed part would keep inside data.packed, and a second part would make the path
# ambiguous. The insert settings keep the single insert from splitting into several parts.
function create_table()
{
    local table=$1
    query "CREATE TABLE ${table} (k LowCardinality(String), s Int64) ENGINE = MergeTree ORDER BY (k, s)
               SETTINGS min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0,
                        min_bytes_for_full_part_storage = 0, min_rows_for_full_part_storage = 0,
                        min_level_for_full_part_storage = 0,
                        index_granularity = 8192, index_granularity_bytes = 0,
                        min_compress_block_size = 65536, max_compress_block_size = 1048576;
           SYSTEM STOP MERGES ${table};"
    $CLICKHOUSE_CLIENT --max_insert_threads 1 --min_insert_block_size_rows 100000 --min_insert_block_size_bytes 0 --max_block_size 100000 \
        -q "INSERT INTO ${table} SELECT toString(number % 10), number + 1 FROM numbers(100000)" \
        || { echo "insert failed for ${table}" >&2; exit 1; }
    query "SELECT throwIf(count() != 1, 'expected one active part'),
                  throwIf(any(name) != 'all_1_1_0', 'expected part all_1_1_0'),
                  throwIf(any(part_type) != 'Wide', 'expected a Wide part'),
                  throwIf(any(part_storage_type) != 'Full', 'expected Full part storage')
           FROM system.parts WHERE database = currentDatabase() AND table = '${table}' AND active" > /dev/null
}

# Truncate the data file of column $2 of table $1 after its first $3 compressed blocks, plus $4
# bytes. With the pinned block sizes each compressed block of column s holds one granule of 8192
# rows, so cutting after 6 blocks leaves 49152 readable rows out of 100000.
function damage()
{
    local table=$1 column=$2 blocks=$3 extra=$4 file offset
    file=$(query "SELECT path || filenames[indexOf(substreams, '${column}')] || '.bin'
                  FROM system.parts_columns
                  WHERE database = currentDatabase() AND table = '${table}' AND column = '${column}' AND active")
    if [ -z "${file}" ] || [ ! -f "${file}" ]
    then
        echo "cannot find the data file of column ${column} of table ${table}: '${file}'" >&2
        exit 1
    fi
    offset=$($CLICKHOUSE_COMPRESSOR --stat < "${file}" | awk -v b="${blocks}" 'NR <= b { n += 16 + $NF } END { if (NR <= b) exit 1; print n + 0 }') \
        || { echo "cannot compute the offset after ${blocks} compressed blocks of ${file}" >&2; exit 1; }
    truncate -s $((offset + extra)) "${file}"
}

function report()
{
    local table=$1
    echo "  CHECK TABLE:                $(show "CHECK TABLE ${table} SETTINGS check_query_single_value_result = 0")"
    echo "  SELECT:                     $(show "SELECT count(), countIf(k = ''), countIf(s = 0) FROM ${table}")"
    echo "  SELECT max_threads=1:       $(show "SELECT count(), countIf(k = ''), countIf(s = 0) FROM ${table} SETTINGS max_threads = 1")"
    echo "  SELECT max_block_size=8192: $(show "SELECT count(), countIf(k = ''), countIf(s = 0) FROM ${table} SETTINGS max_block_size = 8192")"
    query "SYSTEM START MERGES ${table}"
    echo "  OPTIMIZE FINAL:             $(show "OPTIMIZE TABLE ${table} FINAL SETTINGS optimize_skip_merged_partitions = 0, optimize_throw_if_noop = 0")"
    echo "  after merge:                $(show "SELECT count(), countIf(k = ''), countIf(s = 0) FROM ${table}")"
    echo "  part after merge:           $(show "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = '${table}' AND active")"
    echo "  CHECK after merge:          $(show "CHECK TABLE ${table}")"
}

echo "Case A: column k emptied"
create_table t_06317_a
damage t_06317_a k 0 0
report t_06317_a

echo "Case B: column s cut after 6 compressed blocks"
create_table t_06317_b
damage t_06317_b s 6 0
report t_06317_b
# The merged part is no longer sorted by (k, s), so its primary key misses a row the damage did
# not touch, while a full scan still finds it.
echo "  undamaged row k='4', s=50005: $(show "SELECT count() FROM t_06317_b WHERE k = '4' AND s = 50005") via primary key, $(show "SELECT countIf(k = '4' AND s = 50005) FROM t_06317_b") by full scan"

# Cutting inside a compressed block already failed the read before the fix; it stays failing.
echo "Case C: column s cut 10 bytes into the 7th compressed block"
create_table t_06317_c
damage t_06317_c s 6 10
report t_06317_c

# A healthy Wide part still reads and merges, and so do a `Nested` column (its array columns share
# an offsets stream) and a `Variant` column with no values of one variant (the data file of that
# variant is empty by design).
echo "Healthy, Nested and Variant tables"
query "CREATE TABLE t_06317_healthy (k LowCardinality(String), s Int64) ENGINE = MergeTree ORDER BY (k, s)
           SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = 0;
       INSERT INTO t_06317_healthy SELECT toString(number % 10), number + 1 FROM numbers(1000);"
echo "  healthy SELECT:             $(show "SELECT count(), countIf(s = 0) FROM t_06317_healthy")"
echo "  healthy OPTIMIZE FINAL:     $(show "OPTIMIZE TABLE t_06317_healthy FINAL")"
echo "  healthy after merge:        $(show "SELECT count(), countIf(s = 0) FROM t_06317_healthy")"

query "SET flatten_nested = 1;
       CREATE TABLE t_06317_nested (id UInt64, n Nested(a UInt64, b String)) ENGINE = MergeTree ORDER BY id
           SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = 0;
       INSERT INTO t_06317_nested SELECT number, [number, number + 1], [toString(number), toString(number + 1)] FROM numbers(1000);"
echo "  nested SELECT:              $(show "SELECT count(), sum(arraySum(n.a)), sum(length(n.b)) FROM t_06317_nested")"
echo "  nested OPTIMIZE FINAL:      $(show "OPTIMIZE TABLE t_06317_nested FINAL")"
echo "  nested after merge:         $(show "SELECT count(), sum(arraySum(n.a)), sum(length(n.b)) FROM t_06317_nested")"

query "CREATE TABLE t_06317_variant (id UInt64, v Variant(String, UInt64)) ENGINE = MergeTree ORDER BY id
           SETTINGS min_bytes_for_wide_part = 0, index_granularity = 8192, index_granularity_bytes = 0;
       INSERT INTO t_06317_variant SELECT number, CAST(toString(number), 'Variant(String, UInt64)') FROM numbers(1000);"
echo "  variant SELECT:             $(show "SELECT count(), countIf(isNotNull(v.String)), countIf(isNotNull(v.UInt64)) FROM t_06317_variant")"
echo "  variant OPTIMIZE FINAL:     $(show "OPTIMIZE TABLE t_06317_variant FINAL")"
echo "  variant after merge:        $(show "SELECT count(), countIf(isNotNull(v.String)), countIf(isNotNull(v.UInt64)) FROM t_06317_variant")"
