#!/usr/bin/env bash
# The buffers of an Arrow file are little-endian on every host. The server and `clickhouse-local` read the files of each
# other: when the server is a big-endian build and `clickhouse-local` is not, the files cross byte orders.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE}"
mkdir -p "$DIR"
trap 'rm -rf "$DIR"' EXIT

QUERY="
    WITH toInt64(number) - 1 AS i
    SELECT
        CAST(number = 1, 'Bool') AS b,
        CAST(i * 1000, 'Int16') AS i16,
        CAST(number * 1000000, 'UInt32') AS u32,
        i * 1000000000000 AS i64,
        CAST(i / 4, 'Float32') AS f32,
        i / 8 AS f64,
        CAST(if(number = 1, 'x', 'y'), 'Enum16(''x'' = -1000, ''y'' = 1000)') AS e16,
        toDate('2024-01-02') + number AS d,
        toDate32('1960-01-02') + number AS d32,
        toDateTime('2024-01-02 03:04:05', 'UTC') + number AS dt,
        toDateTime64('1960-01-02 03:04:05.678', 3, 'UTC') + number AS dt64,
        CAST('03:04:05', 'Time') + number AS t,
        CAST('03:04:05.678901', 'Time64(6)') + number AS t64,
        CAST(i * 1234.5, 'Decimal32(2)') AS dec32,
        CAST(i * 123456789.25, 'Decimal64(4)') AS dec64,
        CAST(i * 123456789.25, 'Decimal128(10)') AS dec128,
        CAST(i * 123456789.25, 'Decimal256(20)') AS dec256,
        i * toInt128('12345678901234567890123456789') AS i128,
        number * toUInt256('123456789012345678901234567890123456789012345678901234567890') AS u256,
        i * toInt512('1234567890123456789012345678901234567890123456789012345678901234567890') AS i512,
        toIPv4(concat('1.2.3.', toString(number))) AS ip4,
        toIPv6(concat('2001:db8::', toString(number))) AS ip6,
        if(number = 1, toUUID('61f0c404-5cb3-11e7-907b-a6006ad3dba0'), toUUID('00010203-0405-0607-0809-0a0b0c0d0e0f')) AS u,
        if(number = 1, NULL, concat('string ', toString(number))) AS s,
        toFixedString(concat('fixed', toString(number)), 8) AS fs,
        arrayMap(x -> toUInt16(x * 1000), range(number + 1)) AS a,
        map('key', toInt32(i * 1000000), concat('key', toString(number)), 1) AS m,
        toLowCardinality(if(number = 1, 'even', 'odd')) AS lc,
        if(number = 1, CAST(toUInt64(1000), 'Variant(String, UInt64)'), CAST('text', 'Variant(String, UInt64)')) AS v,
        toIntervalSecond(i * 100000) AS iv
    FROM numbers(3)"
STRUCTURE="b Bool, i16 Int16, u32 UInt32, i64 Int64, f32 Float32, f64 Float64, e16 Enum16(''x'' = -1000, ''y'' = 1000),
    d Date, d32 Date32, dt DateTime(''UTC''), dt64 DateTime64(3, ''UTC''), t Time, t64 Time64(6),
    dec32 Decimal32(2), dec64 Decimal64(4), dec128 Decimal128(10), dec256 Decimal256(20),
    i128 Int128, u256 UInt256, i512 Int512, ip4 IPv4, ip6 IPv6, u UUID, s Nullable(String), fs FixedString(8),
    a Array(UInt16), m Map(String, Int32), lc LowCardinality(String), v Variant(String, UInt64), iv IntervalSecond"

# `encoded` has compressed buffers and a dictionary, and stores `Date`, `FixedString` and `UUID` as other Arrow types.
declare -A SETTINGS=(
    [plain]="output_format_arrow_compression_method = 'none'"
    [encoded]="output_format_arrow_low_cardinality_as_dictionary = 1, output_format_arrow_date_as_uint16 = 1,
        output_format_arrow_fixed_string_as_fixed_byte_array = 0, output_format_arrow_uuid_as_fixed_byte_array = 1"
)

function write_queries()
{
    for format in Arrow ArrowStream; do
        for kind in plain encoded; do
            echo "INSERT INTO FUNCTION file('$DIR/$1.$kind.$format', '$format') SETTINGS ${SETTINGS[$kind]} $QUERY;"
        done
    done
}

function read_queries()
{
    for format in Arrow ArrowStream; do
        for kind in plain encoded; do
            echo "SELECT * FROM file('$DIR/$1.$kind.$format', '$format', '$STRUCTURE');"
        done
    done
}

# Every query returns three rows.
function compare()
{
    local first=1
    for format in Arrow ArrowStream; do
        for kind in plain encoded; do
            diff <(echo "$EXPECTED") <(sed -n "${first},$((first + 2))p" <<< "$3") && echo "$1 reads $2.$kind.$format: OK"
            first=$((first + 3))
        done
    done
}

EXPECTED=$(${CLICKHOUSE_CLIENT} --query "$QUERY")
echo "$EXPECTED"

${CLICKHOUSE_CLIENT} --query "$(write_queries server)"
${CLICKHOUSE_LOCAL} --query "$(write_queries local)"

for format in Arrow ArrowStream; do
    cmp "$DIR/server.plain.$format" "$DIR/local.plain.$format" && echo "$format: same bytes"
done

compare server local "$(${CLICKHOUSE_CLIENT} --query "$(read_queries local)")"
compare local server "$(${CLICKHOUSE_LOCAL} --query "$(read_queries server)")"
