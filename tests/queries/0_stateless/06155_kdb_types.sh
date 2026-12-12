#!/usr/bin/env bash

# The types of kdb+ and of ClickHouse: what the values of a table are written as, and what they are read as.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

# Prints the type of kdb+ in a file of a column: the byte at the offset 2, or at the offset 4082 if the file starts with a page.
function kdb_type()
{
    local offset=2
    [ "$(od -An -tx1 -N2 "$DIR/t/$1" | tr -d ' \n')" = "fd20" ] && offset=4082
    echo "$1 $(od -An -tu1 -j$offset -N1 "$DIR/t/$1" | tr -d ' \n')"
}

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE t
    (
        id Int64,
        b Nullable(Bool), x Nullable(UInt8), h Nullable(Int16), i Nullable(Int32), j Nullable(Int64),
        e Nullable(Float32), f Nullable(Float64), c Nullable(FixedString(1)), s LowCardinality(Nullable(String)), g Nullable(UUID),
        p Nullable(DateTime64(9, 'UTC')), d Nullable(Date32), n Nullable(Time64(9)), v Nullable(Time), t Nullable(Time64(3)),
        str Nullable(String), fs Nullable(FixedString(3)),
        i8 Nullable(Int8), u16 Nullable(UInt16), u32 Nullable(UInt32), u64 Nullable(UInt64),
        d16 Nullable(Date), dt Nullable(DateTime('UTC')), dt3 Nullable(DateTime64(3, 'UTC')), t6 Nullable(Time64(6)), en Nullable(Enum8('buy' = 1, 'sell' = 2))
    )
    ENGINE = KDB('$DIR/t');

    INSERT INTO t VALUES
        (1, true, 255, -32767, -2147483647, -9223372036854775807, 1.5, 0.1, 'a', 'AAPL', '8c6b8b64-6815-6084-0a3e-178401251b68',
            '2024-02-29 12:34:56.123456789', '2024-02-29', '12:34:56.123456789', '23:59:59', '01:02:03.456',
            'hello', 'abc', -128, 65535, 4294967295, 9223372036854775807,
            '2024-02-29', '2024-02-29 12:34:56', '2024-02-29 12:34:56.789', '12:34:56.123456', 'sell'),
        (2, false, 0, 32767, 2147483647, 9223372036854775807, -inf, inf, ' ', '', '00000000-0000-0000-0000-000000000001',
            '1969-12-31 23:59:59.999999999', '1900-01-01', '-00:00:00.000000001', '-00:00:01', '100:00:00.000',
            '', 'x', 127, 0, 0, 0,
            '1970-01-01', '1970-01-01 00:00:00', '1900-01-01 00:00:00.001', '-00:00:00.000001', 'buy'),
        (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL, NULL,
            NULL, NULL, NULL, NULL, NULL);
"

echo "--- The types of kdb+ in the files"
for column in id b x h i j e f c s g p d n v t str fs i8 u16 u32 u64 d16 dt dt3 t6 en
do
    kdb_type "$column"
done | tr '\n' ',' | sed 's/,$/\n/'

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The table as it is declared';
    SELECT * FROM t ORDER BY id FORMAT Vertical SETTINGS output_format_pretty_single_large_number_tip_threshold = 0;

    SELECT '--- The columns that are found in the files';
    DESCRIBE kdb('$DIR/t') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/t') ORDER BY id FORMAT Vertical SETTINGS output_format_pretty_single_large_number_tip_threshold = 0;

    SELECT '--- Without Nullable';
    DESCRIBE kdb('$DIR/t') SETTINGS describe_compact_output = 1, schema_inference_make_columns_nullable = 0 FORMAT TSV;
    SELECT id, h, i, j, p, d, n, v, t FROM kdb('$DIR/t') ORDER BY id SETTINGS schema_inference_make_columns_nullable = 0;

    SELECT '--- The smallest integers are not written as the nulls of kdb+';
    INSERT INTO FUNCTION kdb('$DIR/smallest')
        SELECT toInt16(-32768) AS h, toInt32(-2147483648) AS i, toInt64('-9223372036854775808') AS j, toInt8(-128) AS i8,
            [toInt16(-32768), 0] AS hs, [toInt32(-2147483648), 0] AS is, [toInt64('-9223372036854775808'), 0] AS js;
    SELECT * FROM kdb('$DIR/smallest');
    CREATE TABLE smallest (h Int16, i Int32, j Int64) ENGINE = KDB('$DIR/smallest');
    SELECT * FROM smallest;
    DROP TABLE smallest;

    SELECT '--- An integer that does not fit';
    INSERT INTO FUNCTION kdb('$DIR/u64') SELECT 18446744073709551615 AS x; -- { serverError CANNOT_CONVERT_TYPE }
    SELECT count() FROM kdb('$DIR/u64'); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }

    SELECT '--- The types that kdb+ does not have';
    INSERT INTO FUNCTION kdb('$DIR/bad') SELECT toDecimal64(1, 2) AS x; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/bad') SELECT map('a', 1) AS x; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/bad') SELECT (1, 2) AS x; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/bad') SELECT toInt128(1) AS x; -- { serverError NOT_IMPLEMENTED }
    INSERT INTO FUNCTION kdb('$DIR/bad') SELECT toIPv4('1.2.3.4') AS x; -- { serverError NOT_IMPLEMENTED }

    SELECT '--- A symbol cannot have a zero byte';
    INSERT INTO FUNCTION kdb('$DIR/zero') SELECT 1 AS x, 'a\0b'::LowCardinality(String) AS s; -- { serverError BAD_ARGUMENTS }

    DROP TABLE t;
"

rm -rf "$DIR"
