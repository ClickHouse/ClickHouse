#!/usr/bin/env bash

# The columns of kdb+ whose rows are lists: strings, arrays, arrays of arrays.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_USER_FILES_UNIQUE:?}"
rm -rf "$DIR"

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    CREATE TABLE t
    (
        id Int64,
        str String,
        ints Array(Int32),
        longs Array(Nullable(Int64)),
        floats Array(Float64),
        syms Array(LowCardinality(String)),
        strs Array(String),
        nested Array(Array(Int16)),
        deep Array(Array(Array(String))),
        dates Array(Nullable(Date32)),
        stamps Array(DateTime64(9, 'UTC')),
        bools Array(Bool),
        guids Array(UUID),
        bytes Array(UInt8),
        fs FixedString(5)
    )
    ENGINE = KDB('$DIR/t');

    -- A list is written with a short header if it is at most 95 bytes, and with a long one otherwise: there are rows of both kinds.
    INSERT INTO t VALUES
        (1, 'hello', [1, 2, 3], [1, NULL, 3], [0.5, -0.5], ['a', 'b', 'a'], ['x', '', 'yz'], [[1, 2], [], [3]], [[['p', 'q'], []], []],
            ['2024-02-29', NULL], ['2024-02-29 12:34:56.123456789'], [true, false], ['8c6b8b64-6815-6084-0a3e-178401251b68'], [0, 255], 'abcde'),
        (2, '', [], [], [], [], [], [], [], [], [], [], [], [], ''),
        (3, repeat('long ', 40), range(100), arrayMap(x -> if(x % 7 = 0, NULL, x), range(50)), arrayMap(x -> x / 4, range(30)),
            arrayMap(x -> 'sym' || toString(x % 5), range(60)), arrayMap(x -> repeat('s', x), range(20)),
            arrayMap(x -> range(x), range(15)), [[arrayMap(x -> toString(x), range(40))]],
            arrayMap(x -> toDate32('2000-01-01') + x, range(40)), arrayMap(x -> toDateTime64('2000-01-01 00:00:00', 9, 'UTC') + x, range(20)),
            arrayMap(x -> x % 3 = 0, range(120)), arrayMap(x -> toUUID('00000000-0000-0000-0000-0000000000' || leftPad(toString(x), 2, '0')), range(10)),
            range(200), 'x');
"

echo "--- The files"
ls -A "$DIR/t" | LC_ALL=C sort | tr '\n' ' ' | sed 's/ $/\n/'

$CLICKHOUSE_CLIENT --enable_kdb 1 -q "
    SELECT '--- The table as it is declared';
    SELECT * FROM t WHERE id < 3 ORDER BY id FORMAT Vertical SETTINGS output_format_pretty_single_large_number_tip_threshold = 0;
    SELECT id, length(str), length(ints), length(longs), length(floats), length(syms), length(strs), length(nested), length(deep),
        length(dates), length(stamps), length(bools), length(guids), length(bytes) FROM t ORDER BY id;
    SELECT cityHash64(str, ints, longs, floats, syms, strs, nested, deep, dates, stamps, bools, guids, bytes, fs)
        = cityHash64(repeat('long ', 40), range(100)::Array(Int32), arrayMap(x -> if(x % 7 = 0, NULL, x), range(50))::Array(Nullable(Int64)),
            arrayMap(x -> x / 4, range(30)),
            arrayMap(x -> 'sym' || toString(x % 5), range(60))::Array(LowCardinality(String)), arrayMap(x -> repeat('s', x), range(20)),
            arrayMap(x -> range(x), range(15))::Array(Array(Int16)), [[arrayMap(x -> toString(x), range(40))]],
            arrayMap(x -> toDate32('2000-01-01') + x, range(40))::Array(Nullable(Date32)),
            arrayMap(x -> toDateTime64('2000-01-01 00:00:00', 9, 'UTC') + x, range(20)),
            arrayMap(x -> x % 3 = 0, range(120))::Array(Bool),
            arrayMap(x -> toUUID('00000000-0000-0000-0000-0000000000' || leftPad(toString(x), 2, '0')), range(10)),
            range(200)::Array(UInt8), 'x'::FixedString(5))
    FROM t WHERE id = 3;

    SELECT '--- The columns that are found in the files';
    DESCRIBE kdb('$DIR/t') SETTINGS describe_compact_output = 1 FORMAT TSV;
    SELECT * FROM kdb('$DIR/t') WHERE id = 1 FORMAT Vertical SETTINGS output_format_pretty_single_large_number_tip_threshold = 0;

    SELECT '--- Many rows, in many blocks';
    INSERT INTO FUNCTION kdb('$DIR/many')
        SELECT number AS id, repeat('a', number % 200) AS str, range(number % 50) AS longs,
            arrayMap(x -> toString(x), range(number % 30)) AS strs, arrayMap(x -> toLowCardinality('s' || toString(x % 10)), range(number % 40)) AS syms
        FROM numbers(20000) SETTINGS max_block_size = 3000, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0;
    SELECT count(), sum(length(str)), sum(arraySum(longs)), sum(length(strs)), sum(length(arrayStringConcat(strs))), sum(length(syms))
        FROM kdb('$DIR/many');
    SELECT uniqExact(s) FROM kdb('$DIR/many') ARRAY JOIN syms AS s;
    SELECT count() FROM kdb('$DIR/many')
        WHERE str = repeat('a', id % 200) AND longs = range(id % 50) AND strs = arrayMap(x -> toString(x), range(id % 30))
            AND syms = arrayMap(x -> 's' || toString(x % 10), range(id % 40));
    SELECT id, str, longs, strs, syms FROM kdb('$DIR/many') WHERE id IN (0, 3, 19999) ORDER BY id SETTINGS max_block_size = 1000;

    SELECT '--- The types of a table and of the files are converted to each other as CAST does';
    CREATE TABLE other (id String, str String, longs Array(String), strs Array(Int64), syms Array(LowCardinality(String))) ENGINE = KDB('$DIR/many');
    SELECT * FROM other WHERE id = '3';
    INSERT INTO other VALUES ('20000', 'x', ['1', '2'], [3], ['s0', 'new']);
    SELECT * FROM kdb('$DIR/many') WHERE id = 20000;
    DROP TABLE other;

    CREATE TABLE other (id Int64, str Array(String), longs Int64, strs Array(String), syms Array(String)) ENGINE = KDB('$DIR/many');
    INSERT INTO other VALUES (1, ['a'], 1, ['a'], ['a']); -- { serverError TYPE_MISMATCH }
    SELECT longs FROM other WHERE id = 3; -- { serverError ILLEGAL_TYPE_OF_ARGUMENT }
    SELECT str FROM other WHERE id = 3; -- { serverError CANNOT_READ_ARRAY_FROM_TEXT }
    SELECT id, strs, syms FROM other WHERE id = 3;
    DROP TABLE other;
    SELECT count() FROM kdb('$DIR/many');

    DROP TABLE t;
"

rm -rf "$DIR"
