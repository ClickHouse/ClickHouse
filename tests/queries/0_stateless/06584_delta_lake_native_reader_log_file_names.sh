#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest: the Delta Lake kernel (Rust) is not built in the fast test
# no-msan: the Delta Lake kernel (Rust) is not built with MSan

# The native reader of the transaction log of Delta Lake tables (`enable_delta_lake_native_metadata_reader`)
# recognizes in `_delta_log` only the file names that the Delta Lake protocol defines for log entries
# (https://github.com/delta-io/delta/blob/master/PROTOCOL.md#delta-log-entries): `<20 digits>.json` for a
# commit, and `<20 digits>.checkpoint.parquet`, `<20 digits>.checkpoint.<36 characters>.{json,parquet}` or
# `<20 digits>.checkpoint.<10 digits>.<10 digits>.parquet` with a part number from 1 to the number of parts
# for a checkpoint. Every other name (checksums, compacted commits, unknown files) is optional and does not
# change what a snapshot contains, so it is ignored: the contract of `tryParseLogFileName` in
# src/Storages/ObjectStorage/DataLakes/DeltaLake/LogSegment.h. A log directory that holds a near miss of
# every one of these shapes therefore reads as the same table as a clean one, while a name of the shape of
# a commit is read as one more commit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BASE="${CLICKHOUSE_USER_FILES_UNIQUE}_log_file_names"
rm -rf "$BASE"
mkdir -p "$BASE/clean/_delta_log"

# add <data file> <size>: an `add` action
function add()
{
    echo "{\"add\":{\"path\":\"$1\",\"partitionValues\":{},\"size\":$2,\"modificationTime\":0,\"dataChange\":true}}"
}

# A table of one column and three rows: one data file, added by the commit of version 0.
$CLICKHOUSE_LOCAL --query "INSERT INTO FUNCTION file('$BASE/clean/1.parquet') SELECT number::Int32 AS x FROM numbers(3)"
SIZE=$(wc -c < "$BASE/clean/1.parquet")
{
    echo '{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}'
    echo '{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"x\",\"type\":\"integer\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{}}}'
    add 1.parquet "$SIZE"
} > "$BASE/clean/_delta_log/00000000000000000000.json"

cp -r "$BASE/clean" "$BASE/near_miss"
cp -r "$BASE/clean" "$BASE/one_more_commit"

# A second commit, of the shape that is recognized, which adds a copy of the data file.
cp "$BASE/one_more_commit/1.parquet" "$BASE/one_more_commit/2.parquet"
add 2.parquet "$SIZE" > "$BASE/one_more_commit/_delta_log/00000000000000000001.json"

V=00000000000000000000                  # a version: 20 digits
U=123e4567-e89b-12d3-a456-426614174000  # the shape of the uuid of a V2 checkpoint: 36 characters
# Each of these names misses exactly one condition of the recognized shapes: a version that is not 20 digits
# or does not fit in UInt64, a checkpoint whose single part is not Parquet, whose uuid is not 36 characters
# or whose extension is neither JSON nor Parquet, and a part of a multi-part checkpoint whose numbers are
# not 10 digits each, do not fit in UInt32, or are not a part from 1 to the number of parts. The content of
# the files is not a log entry either, so a name that were recognized would fail the query instead of
# changing the result of the table silently.
for NAME in \
    "0000000000000000000x.json" \
    "99999999999999999999.json" \
    "$V.checkpoint.json" \
    "$V.checkpoint.abc.parquet" \
    "$V.checkpoint.$U.csv" \
    "$V.checkpoint.0000000001.0000000001.json" \
    "$V.checkpoint.1.0000000001.parquet" \
    "$V.checkpoint.000000000x.0000000001.parquet" \
    "$V.checkpoint.0000000001.1.parquet" \
    "$V.checkpoint.0000000001.000000000x.parquet" \
    "$V.checkpoint.9999999999.9999999999.parquet" \
    "$V.checkpoint.0000000001.9999999999.parquet" \
    "$V.checkpoint.0000000000.0000000001.parquet" \
    "$V.checkpoint.0000000002.0000000001.parquet"
do
    echo 'not a log entry' > "$BASE/near_miss/_delta_log/$NAME"
done

$CLICKHOUSE_LOCAL --enable_delta_lake_native_metadata_reader 1 --query "
    SELECT 'clean', count(), sum(x) FROM deltaLakeLocal('$BASE/clean');
    SELECT 'near_miss', count(), sum(x) FROM deltaLakeLocal('$BASE/near_miss');
    SELECT 'one_more_commit', count(), sum(x) FROM deltaLakeLocal('$BASE/one_more_commit');"

rm -rf "$BASE"
