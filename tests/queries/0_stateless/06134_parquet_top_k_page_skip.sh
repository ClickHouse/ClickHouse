#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the Parquet format, which is not built in fasttest.

# TopN dynamic filtering skips the pages of the sort column whose column index bound is beyond the threshold
# (`ParquetTopKPrunedPages`). Every answer must be the same with and without `input_format_parquet_page_filter_push_down`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
mkdir -p "$DIR"
trap 'rm -rf "$DIR"' EXIT

# Single-threaded reading: the first file of each glob publishes the threshold before the column index of the second
# file is read.
LOCAL=(${CLICKHOUSE_LOCAL}
    --use_top_k_dynamic_filtering=1
    --query_plan_max_limit_for_top_k_optimization=1000
    --input_format_parquet_filter_push_down=1
    --input_format_parquet_preserve_order=1
    --use_query_condition_cache=0
    --max_threads=1 --max_parsing_threads=1)

PAGES="output_format_parquet_data_page_size = 800, output_format_parquet_batch_size = 100, output_format_parquet_max_dictionary_size = 0"

# Prints the answer with page skipping and whether it equals the answer without, then whether pages were skipped.
# One process for all three, so the counter is read before the query without page skipping runs.
compare() {
    local out on off
    out=$("${LOCAL[@]}" --query "$1 SETTINGS input_format_parquet_page_filter_push_down = 1; SELECT '-- 1';
        SELECT 'pages skipped', sum(value) > 0 FROM system.events WHERE event = 'ParquetTopKPrunedPages'; SELECT '-- 2';
        $1 SETTINGS input_format_parquet_page_filter_push_down = 0" 2>&1)
    on=$(sed -n '1,/^-- 1$/p' <<< "${out}" | sed '$d')
    off=$(sed -n '/^-- 2$/,$p' <<< "${out}" | sed '1d')
    echo "${on}"
    if [ "${on}" = "${off}" ]; then
        echo "OK"
    else
        echo "MISMATCH"
        diff <(echo "${on}") <(echo "${off}")
    fi
    sed -n '/^-- 1$/,/^-- 2$/p' <<< "${out}" | sed '1d;$d'
}

# The first file of each pair has the rows that publish the threshold; the second has pages of about 100 rows.
"${LOCAL[@]}" --query "
    INSERT INTO FUNCTION file('$DIR/inverted1.parquet') SELECT x AS u64 FROM values('x UInt64', 10, 20);
    INSERT INTO FUNCTION file('$DIR/inverted2.parquet') SELECT x AS u64 FROM values('x UInt64', 1, 9223372036854775808);
    INSERT INTO FUNCTION file('$DIR/pages1.parquet') SELECT toInt64(5000 + number) AS k, number AS v FROM numbers(10);
    INSERT INTO FUNCTION file('$DIR/pages2.parquet')
        SELECT multiIf(number = 50, 99999, number = 9950, -1, toInt64(number)) AS k, number AS v FROM numbers(10000) SETTINGS $PAGES;
    INSERT INTO FUNCTION file('$DIR/ties1.parquet') SELECT toInt64(5) AS k, 100 + number AS v FROM numbers(3);
    INSERT INTO FUNCTION file('$DIR/ties2.parquet')
        SELECT toInt64(5 + intDiv(number, 100)) AS k, number % 100 AS v FROM numbers(1000) SETTINGS $PAGES;
    INSERT INTO FUNCTION file('$DIR/nulls1.parquet') SELECT toNullable(toInt64(5000 + number)) AS k, number AS v FROM numbers(10);
    INSERT INTO FUNCTION file('$DIR/nulls_hi.parquet')
        SELECT if(number >= 6000 AND number % 1000 BETWEEN 50 AND 99, NULL, toInt64(number))::Nullable(Int64) AS k, number AS v
        FROM numbers(10000) SETTINGS $PAGES;
    INSERT INTO FUNCTION file('$DIR/nulls_lo.parquet')
        SELECT if(number < 4000 AND number % 1000 BETWEEN 50 AND 99, NULL, toInt64(number))::Nullable(Int64) AS k, number AS v
        FROM numbers(10000) SETTINGS $PAGES"

echo "-- inverted UInt64 statistics (min 2^63, max 1, as polars 0.20 writes them) read as DateTime decode to [-inf, 1]:"
echo "-- a page is skipped only by bounds that both decode, so the page holding 2^63 (the DateTime maximum) is read"

# Swap min_value / max_value in the statistics and the column index of inverted2.parquet (one row group, one page).
python3 - "$DIR/inverted2.parquet" <<'PYEOF'
import struct, sys
buf = bytearray(open(sys.argv[1], "rb").read())

def varint(pos):
    r = s = 0
    while True:
        b = buf[pos]; pos += 1; r |= (b & 0x7F) << s; s += 7
        if not b & 0x80: return r, pos

def walk(pos, ct, path, out):
    """Skips one Thrift compact protocol value of type `ct`; out[path] = (value start, end, int value)."""
    start, val = pos, None
    if ct == 3: pos += 1
    elif ct in (4, 5, 6): u, pos = varint(pos); val = (u >> 1) ^ -(u & 1)
    elif ct == 7: pos += 8
    elif ct == 8: n, pos = varint(pos); pos += n
    elif ct in (9, 10):
        h = buf[pos]; pos += 1; n = h >> 4
        if n == 15: n, pos = varint(pos)
        for i in range(n): pos = pos + 1 if h & 15 in (1, 2) else walk(pos, h & 15, path + (i,), out)
    elif ct == 12:
        fid = 0
        while buf[pos]:
            h = buf[pos]; pos += 1
            if h >> 4: fid += h >> 4
            else: u, pos = varint(pos); fid = (u >> 1) ^ -(u & 1)
            pos = walk(pos, h & 15, path + (fid,), out)
        pos += 1
    elif ct not in (1, 2): raise ValueError(ct)
    out[path] = (start, pos, val)
    return pos

def swap(a, b):
    (s1, e1, _), (s2, e2, _) = a, b
    assert e1 - s1 == e2 - s2 and buf[s1:e1] != buf[s2:e2], (a, b)
    buf[s1:e1], buf[s2:e2] = bytes(buf[s2:e2]), bytes(buf[s1:e1])

meta = {}
walk(len(buf) - 8 - struct.unpack("<I", buf[-8:-4])[0], 12, (), meta)
assert (4, 0) in meta and (4, 1) not in meta
# FileMetaData.row_groups[0].columns[0]: meta_data 3 -> statistics 12 (max 1, min 2, max_value 5, min_value 6).
st = (4, 0, 1, 0, 3, 12)
assert st + (1,) not in meta and st + (2,) not in meta
swap(meta[st + (6,)], meta[st + (5,)])
# ColumnChunk.column_index_offset 6 -> ColumnIndex: min_values 2, max_values 3.
index = {}
walk(meta[(4, 0, 1, 0, 6)][2], 12, (), index)
assert (2, 1) not in index
swap(index[(2, 0)], index[(3, 0)])
open(sys.argv[1], "wb").write(buf)
PYEOF

"${LOCAL[@]}" --query "SELECT row_groups[1].columns[1].statistics.min, row_groups[1].columns[1].statistics.max FROM file('$DIR/inverted2.parquet', ParquetMetadata)"
compare "SELECT toUnixTimestamp(u64) FROM file('$DIR/inverted{1,2}.parquet', Parquet, 'u64 DateTime') ORDER BY u64 DESC LIMIT 1"
compare "SELECT toUnixTimestamp(u64) FROM file('$DIR/inverted{1,2}.parquet', Parquet, 'u64 DateTime') ORDER BY u64 LIMIT 1"

echo "-- pages beyond the threshold are skipped in both directions, by the minimum (ASC) or the maximum (DESC) of the page"
compare "SELECT k, v FROM file('$DIR/pages{1,2}.parquet') ORDER BY k LIMIT 3"
compare "SELECT k, v FROM file('$DIR/pages{1,2}.parquet') ORDER BY k DESC LIMIT 3"

echo "-- a page whose bound equals the threshold is read: its rows may still enter the heap by the next sort column"
compare "SELECT k, v FROM file('$DIR/ties{1,2}.parquet') ORDER BY k, v LIMIT 3"

echo "-- a Nullable sort column: a page with NULLs is read even when its non-null values are beyond the threshold"
for order in "ASC NULLS FIRST" "ASC NULLS LAST"; do
    echo "${order}"
    compare "SELECT k, v FROM file('$DIR/nulls{1,_hi}.parquet') ORDER BY k ${order}, v LIMIT 3"
done
for order in "DESC NULLS FIRST" "DESC NULLS LAST"; do
    echo "${order}"
    compare "SELECT k, v FROM file('$DIR/nulls{1,_lo}.parquet') ORDER BY k ${order}, v LIMIT 3"
done

echo "-- the sort column also has a WHERE condition"
compare "SELECT k, v FROM file('$DIR/pages{1,2}.parquet') WHERE k > 250 ORDER BY k LIMIT 3"
