#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: paimonLocal and the Avro and Parquet formats are not built in fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Paimon TIMESTAMP partition key of a precision above 3 is not compact: its 8-byte field slot holds
# `(sub_offset << 32) | nanoOfMillisecond` and the millisecond lives in the variable-length part of
# the row, at `offset() + sub_offset`. See `BinaryRow.getTimestamp` and
# `MemorySegmentUtils.readTimestampData` in Paimon, mirrored by `BinaryRow::getTimestamp` in
# src/Storages/ObjectStorage/DataLakes/Paimon/BinaryRow.cpp. Paimon keeps nanoOfMillisecond in
# [0, 999999] when it constructs a `Timestamp`, and a row that has no 8 bytes at `sub_offset` cannot
# hold the millisecond at all, so such a `_PARTITION` blob is malformed metadata rather than an
# unusual timestamp: the read has to fail instead of decoding bytes outside of the row.
# Every blob below is the 4-byte big-endian arity 1, the 8 zero bytes of the null bitset, the 8-byte
# little-endian field slot and 8 bytes of variable-length part, so each row is 28 bytes long.

BASE_DIR="${CLICKHOUSE_USER_FILES_UNIQUE}/paimon_timestamp_partition_malformed"
rm -rf "${BASE_DIR}"

# $1 - table name, $2 - hex of the `_PARTITION` blob, $3 - partition directory to put a data file in
create_table()
{
    local dir="${BASE_DIR}/$1"
    mkdir -p "${dir}/schema" "${dir}/snapshot" "${dir}/manifest"
    if [ -n "${3:-}" ]; then
        mkdir -p "${dir}/$3/bucket-0"
        ${CLICKHOUSE_CLIENT} -q "
            INSERT INTO FUNCTION file('${dir}/$3/bucket-0/data.parquet', 'Parquet', 'p DateTime64(6, \\'UTC\\'), data String')
            VALUES (toDateTime64('2024-01-15 11:30:00.000456', 6, 'UTC'), 'INSIDE')"
        size=$(wc -c < "${dir}/$3/bucket-0/data.parquet")
    else
        size=1
    fi
    echo '{"version":3,"id":0,"highestFieldId":1,"partitionKeys":["p"],"primaryKeys":[],"options":{},"timeMillis":0,"fields":[{"id":0,"name":"p","type":"TIMESTAMP(6) NOT NULL"},{"id":1,"name":"data","type":"STRING NOT NULL"}]}' > "${dir}/schema/schema-0"
    echo -n '1' > "${dir}/snapshot/LATEST"
    echo '{"id":1,"schemaId":0,"baseManifestList":"manifest-list-1","deltaManifestList":"manifest-list-1","commitUser":"test","commitIdentifier":0,"commitKind":"APPEND","timeMillis":0}' > "${dir}/snapshot/snapshot-1"

    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION file('${dir}/manifest/manifest-list-1', 'Avro',
            '_FILE_NAME String, _FILE_SIZE Int64, _NUM_ADDED_FILES Int64, _NUM_DELETED_FILES Int64,
             _PARTITION_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)), _SCHEMA_ID Int64')
        VALUES ('manifest-1', 1, 1, 0, ('', '', [0]), 0)"

    ${CLICKHOUSE_CLIENT} -q "
        INSERT INTO FUNCTION file('${dir}/manifest/manifest-1', 'Avro',
            '_KIND Int32, _PARTITION String, _BUCKET Int32, _TOTAL_BUCKETS Int32,
             _FILE Tuple(_FILE_NAME String, _FILE_SIZE Int64, _ROW_COUNT Int64, _MIN_KEY String, _MAX_KEY String,
                 _KEY_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)),
                 _VALUE_STATS Tuple(_MAX_VALUES String, _MIN_VALUES String, _NULL_COUNTS Array(Int64)),
                 _MIN_SEQUENCE_NUMBER Int64, _MAX_SEQUENCE_NUMBER Int64, _SCHEMA_ID Int64, _LEVEL Int32,
                 _EXTRA_FILES Array(String), _CREATION_TIME Nullable(DateTime64(6)), _DELETE_ROW_COUNT Nullable(Int64),
                 _EMBEDDED_FILE_INDEX Nullable(String), _FILE_SOURCE Nullable(Int8), _VALUE_STATS_COLS Array(Int64))')
        VALUES (0, unhex('$2'), 0, 1,
            ('data.parquet', ${size}, 1, '', '', ('', '', [0]), ('', '', [0]), 0, 0, 0, 0, [], NULL, NULL, NULL, NULL, []))"
}

# The row that the table holds, or the error code name of the read.
read_table()
{
    echo -n "$1 "
    ${CLICKHOUSE_CLIENT} -q "SELECT data FROM paimonLocal('${BASE_DIR}/$1', 'Parquet')" 2>&1 \
        | grep -o -m1 -E 'INSIDE|BAD_ARGUMENTS'
}

# A well-formed slot: nanoOfMillisecond 456000 at sub_offset 16, where the millisecond 1705318200000
# is. The data file sits in the directory that Paimon names from that value, so the row comes back
# only if both parts of the timestamp are decoded.
create_table valid '00000001000000000000000040F5060010000000C0B2E20C8D010000' 'p=2024-01-15T11%3A30%3A00.000456'
read_table valid

# The partition pruner decodes the same blob: the microsecond of the partition value is kept apart
# from a bound one microsecond away. Both counts stay the same when the pruning is off, because the
# data file holds `p` as well. `p` is DateTime64(6, 'UTC'), so the bounds name their time zone and
# the counts do not depend on the session one.
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM paimonLocal('${BASE_DIR}/valid', 'Parquet')
    WHERE p = toDateTime64('2024-01-15 11:30:00.000456', 6, 'UTC') SETTINGS use_paimon_partition_pruning = 1"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM paimonLocal('${BASE_DIR}/valid', 'Parquet')
    WHERE p = toDateTime64('2024-01-15 11:30:00.000457', 6, 'UTC') SETTINGS use_paimon_partition_pruning = 1"

# nanoOfMillisecond -1 and 1000000, one below and one above the range Paimon allows.
create_table nano_negative '000000010000000000000000FFFFFFFF100000000000000000000000'
read_table nano_negative
create_table nano_too_large '00000001000000000000000040420F00100000000000000000000000'
read_table nano_too_large

# A negative variable-length offset, which would seek backwards out of the row.
create_table offset_negative '00000001000000000000000000000000FFFFFFFF0000000000000000'
read_table offset_negative

# An offset of 2147483647, so that `offset() + sub_offset` does not fit into Int32 any more; one of
# 1000, past the end of the 28-byte row; and one of 20, which leaves 4 of the needed 8 bytes.
create_table offset_int32_overflow '00000001000000000000000000000000FFFFFF7F0000000000000000'
read_table offset_int32_overflow
create_table offset_past_end '00000001000000000000000000000000E80300000000000000000000'
read_table offset_past_end
create_table offset_truncated '00000001000000000000000000000000140000000000000000000000'
read_table offset_truncated

rm -rf "${BASE_DIR}"
