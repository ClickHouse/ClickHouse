#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fasttest build is compiled without Parquet support.

# A Parquet integer leaf carries either the current `logicalType` INTEGER annotation or the
# deprecated `converted_type` one (INT_8 .. UINT_64) that writers predating the logical-type
# system emit. In both spellings the digest of an integer leaf is the XXH64 of the little-endian
# PLAIN-encoded bytes of its physical value, per
# https://github.com/apache/parquet-format/blob/master/BloomFilter.md
# so `isParquetIntegerTypeSupportedForBloomFilters`
# (src/Processors/Formats/Impl/Parquet/parquetBloomFilterHash.cpp) accepts the deprecated
# annotation too, and the digest-based row group filters stay available for such a file.
#
# Those filters skip whole row groups. Were a legacy-annotated leaf hashed by another convention,
# the digest would not match the one taken from the file's own dictionary, the row group holding
# the match would be skipped, and the query would silently lose rows. This test pins the opposite:
# through each of the eight deprecated annotations the row holding 12 is still found and its value
# decoded, while a value present in no row group still returns nothing.
#
# ClickHouse's writer always emits `logicalType` for integers (.../Impl/Parquet/Write.cpp), and no
# file under tests/queries/0_stateless/data_parquet carries the deprecated annotation for all eight
# widths, so the file is embedded here. It was produced by writing the eight columns with
# ClickHouse (8 rows; two dictionary-encoded row groups of four, holding 0,1,2,3 and 10,11,12,13)
# and then rewriting only the footer, so that every leaf keeps its `converted_type` and has no
# `logicalType`. The data and dictionary pages are untouched, so the file still reads as
# Int8 .. UInt64.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_FILE=$CLICKHOUSE_TMP/legacy_converted_int_$CLICKHOUSE_TEST_UNIQUE_NAME.parquet

base64 -d <<'EOF' | gunzip > "$DATA_FILE"
H4sIAAAAAAACAwtwDDIUZRFVAMJL+77+YLER5RBlgABGIGYCYmYgFmUAinOIbm7efI5TBsgQEGUT
ZZORYAHJSbCAVFsgsQUFQVqZnzCo7WGUEWWSVGUQkJRgyrQQZRDjENvCCERqfmoc+LRL6gAdxSDK
BLJYAEjZgNxAO2d2scCdyZxpaIbkzjnMateYBpFL77EhudTYCMmlH1jVVrGS4VIHIHy9/f97XiSX
wlzLAHUxA9TVDLhdzgGTl+CAmWCBRQzhk09A3Swwn5iZgH3yhRGI1J5wqP1jJ8VEqsZBBNZwP8eD
SMilkIQ8hxGI1H5wq23iRtdEBwd94EMkhFJokoW4aBaf2hXeAXDRFEEkF0GTJsRF+wTUfvAT6SLq
JMcIvEnvhTAi6ZVCk94ZRiBSaxJWmyOESzeeMNw6p3kXG9TFXEDMDcQ8QMyLJ6vzgkODC5xREWyE
K7eI4Sg7j4mqNYjiM4DODm2TxFV6zpBQuyQ+iFx6SxpX6flGSm2ZFBkuBSXXY39/nuNDcikD1LUM
UBczQF2Nr/TkhSc4LnhZhymG8Mk7OVyl5wNZtV8ypJhI1TiIwBrupxRxlJ5fFNTWKaBrooOD3ijj
Kj2nKatdUBoAF01Qw1V67lJV+6JCpIuokxwj8Ca9Jxq4Ss9/6moz1HHpxu5iyTkebMXJGam5iaIC
QElVBlBZpyoHYYJKE1UFGNvYSFUJqAPMNjNRVYEqL7VQFYMqAcakqgSMDVQuBVUOdKWqDIOYgKSO
ZA9Vm6TUbjhSu3lH60YWFZpF1GjIUKPpQc1GgdgGbjEONQ4gxQBMcNStx6ld21K7TqR1zUSFuoQa
pT81ymtqlqSQJNcgCkpzGt7OOZnJ2R75pcWpCmWpRcWZ+XkKRmZ6hkZ6hgoaSaWZOSkK5sapponm
yRYGJikWxgZmFpbG5pZJaSYG5oZmKUkpqWaJqUapliYGqZqSPTIMDFgRwz5WBoYAxyBDAMX5FHZE
EAAA
EOF

# The deprecated annotations have to map to the eight integer types.
$CLICKHOUSE_LOCAL -q "
    SELECT toTypeName(i8), toTypeName(i16), toTypeName(i32), toTypeName(i64),
           toTypeName(u8), toTypeName(u16), toTypeName(u32), toTypeName(u64)
    FROM file('$DATA_FILE', Parquet) LIMIT 1"

# All three settings are randomized by clickhouse-test, and this test observes the pruning, so all
# three are pinned: the dictionary filter needs its memory budget, the bloom filter has to be
# enabled, and switching the min/max statistics off leaves the digest-based filters as the only
# thing that can skip a row group.
SETTINGS="input_format_parquet_dictionary_filter_push_down = 1048576,
          input_format_parquet_bloom_filter_push_down = 1,
          input_format_parquet_filter_push_down = 0"

# 12 is in the second row group only, so the first one is skipped and the matching row is still
# returned, with its `i64` value decoded. 7 is in neither row group, so both are skipped.
#
# The counts and the sums alone would stay the same if the legacy annotation were rejected and no
# filtering happened at all, so the number of row groups the digest filter actually skipped is
# asserted as well: after each query the running value of ParquetDictionaryFilterPrunedRowGroups is
# stored, and the per-query increase is printed at the end. It must be 1 for each `= 12` (only the
# row group without the match can go) and 2 for each `= 7` (both go). A legacy-annotated leaf that
# `isParquetIntegerTypeSupportedForBloomFilters` refused would leave the column without a digest
# filter and print 0 there.
QUERIES="CREATE TABLE ev (i UInt32, label String, v UInt64) ENGINE = Memory;"
k=0
for col in i8 i16 i32 i64 u8 u16 u32 u64; do
    for value in 12 7; do
        k=$((k + 1))
        QUERIES+="SELECT '$col = $value', count(), sum(i64) FROM file('$DATA_FILE', Parquet)
                  WHERE $col = $value SETTINGS $SETTINGS;
                  INSERT INTO ev SELECT $k, '$col = $value', sum(value) FROM system.events
                  WHERE event = 'ParquetDictionaryFilterPrunedRowGroups';"
    done
done
QUERIES+="SELECT label, v - lagInFrame(v, 1, 0) OVER (ORDER BY i) AS pruned_row_groups
          FROM ev ORDER BY i;"
$CLICKHOUSE_LOCAL -q "$QUERIES"

rm "$DATA_FILE"
