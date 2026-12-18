#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the Avro and ORC formats are not built in the fast test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "${DIR}"
trap 'rm -rf "${DIR}"' EXIT

# The typed path `a` gets values stored as five types, `b` gets Int8 values like `a` and a String. `p` and `t` are
# stored as types equal to the requested ones under other names. Every type repeats, so each conversion is used again.
# `arr` is stored as an array or as a string, and their conversions to `Array(Int64)` differ.
${CLICKHOUSE_LOCAL} -q "
    INSERT INTO FUNCTION file('${DIR}/v.parquet', Parquet)
    SELECT number AS n, multiIf(
        number % 5 = 0, ('{\"a\": ' || toString(number) || ', \"b\": 7}')::JSON(a Int8, b Int8)::Dynamic,
        number % 5 = 1, ('{\"a\": ' || toString(300 + number) || ', \"b\": 8}')::JSON(a Int16, b Int8)::Dynamic,
        number % 5 = 2, ('{\"a\": ' || toString(70000 + number) || ', \"b\": 9}')::JSON(a Int32, b Int8)::Dynamic,
        number % 5 = 3, ('{\"a\": \"' || toString(number) || '\", \"b\": 10}')::JSON(a String, b Int8)::Dynamic,
        ('{\"a\": ' || toString(number) || '.5, \"b\": \"x\", \"p\": 1234567.25, \"t\": \"2020-01-01 00:00:00.123456\"}')::JSON(a Float64, b String, p Decimal(9, 2), t DateTime64(6, 'UTC'))::Dynamic) AS v
    FROM numbers(10);
    -- The Avro and ORC files copy the binary \`metadata\` and \`value\` of the rows. The Parquet writer shreds the object
    -- fields into \`typed_value\`, so the rows are written once more next to string rows that are not copied: then the
    -- shredded type is \`String\` and every object is kept whole in \`value\`.
    INSERT INTO FUNCTION file('${DIR}/unshredded.parquet', Parquet)
    SELECT n, v FROM file('${DIR}/v.parquet', Parquet, 'n UInt64, v Dynamic')
    UNION ALL SELECT 10 + number, toString(number)::Dynamic FROM numbers(20);
    INSERT INTO FUNCTION file('${DIR}/v.avro', Avro) SELECT n, v FROM file('${DIR}/unshredded.parquet', Parquet, 'n UInt64, v Tuple(metadata String, value String)') WHERE n < 10
        SETTINGS output_format_avro_string_column_pattern = '^never\$';
    INSERT INTO FUNCTION file('${DIR}/v.orc', ORC) SELECT n, v FROM file('${DIR}/unshredded.parquet', Parquet, 'n UInt64, v Tuple(metadata String, value String)') WHERE n < 10
        SETTINGS output_format_orc_string_as_string = 0;
    INSERT INTO FUNCTION file('${DIR}/arr.parquet', Parquet)
    SELECT number AS n, if(number % 2 = 0, ('{\"arr\": [' || toString(number) || ', 1]}')::JSON(arr Array(Int8))::Dynamic, ('{\"arr\": \"[' || toString(number) || ', 2]\"}')::JSON(arr String)::Dynamic) AS v
    FROM numbers(4);
    INSERT INTO FUNCTION file('${DIR}/bad_value.parquet', Parquet)
    SELECT number AS n, if(number = 3, '{\"a\": \"abc\"}', '{\"a\": \"' || toString(number) || '\"}')::JSON(a String)::Dynamic AS v
    FROM numbers(4);
    INSERT INTO FUNCTION file('${DIR}/bad_type.parquet', Parquet)
    SELECT number AS n, if(number = 3, '{\"a\": [1, 2]}'::JSON(a Array(Int8))::Dynamic, ('{\"a\": \"' || toString(number) || '\"}')::JSON(a String)::Dynamic) AS v
    FROM numbers(4);
"

echo '--- the stored types'
${CLICKHOUSE_LOCAL} -q "SELECT n, v, dynamicType(v.a), dynamicType(v.b) FROM file('${DIR}/v.parquet', Parquet, 'n UInt64, v JSON') ORDER BY n"

for format in Parquet Avro ORC; do
    file="${DIR}/v.$(echo ${format} | tr '[:upper:]' '[:lower:]')"
    echo "--- ${format}"
    ${CLICKHOUSE_LOCAL} -q "
        SELECT n, v.a, v.b, v.p, v.t FROM file('${file}', ${format}, 'n UInt64, v JSON(a Int64, b String, p Decimal(5, 2), t DateTime64(6, \'Asia/Istanbul\'))') ORDER BY n;
        SELECT n, v.a, v.b, toTypeName(v.a), toTypeName(v.b) FROM file('${file}', ${format}, 'n UInt64, v JSON(a Nullable(Int64), b LowCardinality(String))') ORDER BY n;
    "
done

echo '--- an array and a string into an array typed path'
${CLICKHOUSE_LOCAL} -q "SELECT n, v.arr, dynamicType(v.arr) FROM file('${DIR}/arr.parquet', Parquet, 'n UInt64, v JSON') ORDER BY n"
${CLICKHOUSE_LOCAL} -q "SELECT n, v.arr FROM file('${DIR}/arr.parquet', Parquet, 'n UInt64, v JSON(arr Array(Int64))') ORDER BY n"

echo '--- a value that does not convert, after values of its type that do'
${CLICKHOUSE_LOCAL} -q "SELECT n, v.a FROM file('${DIR}/bad_value.parquet', Parquet, 'n UInt64, v JSON(a Int64)')" 2>&1 | grep -o 'Code: [0-9]*' | head -1
echo '--- a value whose type has no conversion, after values of another type'
${CLICKHOUSE_LOCAL} -q "SELECT n, v.a FROM file('${DIR}/bad_type.parquet', Parquet, 'n UInt64, v JSON(a Int64)')" 2>&1 | grep -o 'Code: [0-9]*' | head -1
