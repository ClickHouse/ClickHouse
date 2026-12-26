#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MongoDB table function and dictionary source are not built in the Fast test build

# `Decimal` columns over every BSON type that holds a number, `Decimal128` in `Float` columns, and the BSON types that
# have no counterpart in JSON as strings: at the top level, in a document and in an array.
# MongoDB compares the stored value and not the value that is read, so a filter of a `Decimal` column is compared with
# the same filter over a local copy.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"

python3 "$CUR_DIR"/helpers/fake_mongodb_server.py --port-file "$WORK_DIR/ports" --log "$WORK_DIR/log" &
SERVER_PID=$!
cleanup()
{
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS local_copy;
        DROP TABLE IF EXISTS local_copy_nullable;
        DROP DICTIONARY IF EXISTS d_hashed;
        DROP DICTIONARY IF EXISTS d_direct;"
    kill $SERVER_PID 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
PORT=$(head -n1 "$WORK_DIR/ports")

# The table function over the collection $1 with the structure $2.
collection()
{
    echo "mongodb('127.0.0.1:${PORT}', 'db', '$1', '', '', '$2')"
}

echo '--- Decimal columns'
for type in 'Decimal(9, 2)' 'Nullable(Decimal(9, 2))' 'Decimal(18, 4)' 'Decimal(38, 10)' 'Decimal(76, 20)' 'Decimal(100, 3)'; do
    $CLICKHOUSE_CLIENT -q "
        SELECT '$type', groupArray(ifNull(toString(price), 'NULL'))
        FROM (SELECT price FROM $(collection decimals "id Int32, price $type") ORDER BY id)"
done
for type in 'Array(Decimal(9, 2))' 'Array(Nullable(Decimal(9, 2)))' 'Array(Decimal(100, 3))' 'Array(Float64)'; do
    $CLICKHOUSE_CLIENT -q "SELECT '$type', decimals FROM $(collection rare_types "decimals $type")"
done
$CLICKHOUSE_CLIENT -q "SELECT nested_decimals FROM $(collection rare_types 'nested_decimals Array(Array(Decimal(9, 2)))')"

echo '--- Float columns'
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM $(collection rare_types '
        decimal Float32, large_decimal Float64, nan Float64, inf Float32, minus_inf Float64, huge_decimal Float64, tiny_decimal Float64')"

echo '--- Strings'
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM $(collection rare_types '
        decimal String, large_decimal String, nan String, inf String, minus_inf String, undefined String, code String,
        code_with_scope String, min_key String, max_key String, huge_decimal String, tiny_decimal String, document String, array String')
    FORMAT Vertical"
$CLICKHOUSE_CLIENT -q "SELECT array FROM $(collection rare_types 'array Array(String)')"
$CLICKHOUSE_CLIENT -q "
    SELECT isValidJSON(document), isValidJSON(array), isValidJSON(code_with_scope), isValidJSON(min_key), isValidJSON(max_key),
        JSONExtract(document, 'decimal', 'Decimal(9, 2)'), JSONExtract(document, 'code_with_scope', '\$scope', 'price', 'Decimal(9, 2)'),
        JSONExtractString(document, 'huge_decimal')
    FROM $(collection rare_types 'document String, array String, code_with_scope String, min_key String, max_key String')"

echo '--- Errors'
for column in 'nan Decimal(9, 2)' 'inf Decimal(9, 2)' 'large Decimal(9, 2)' 'large_double Nullable(Decimal(9, 2))' 'text Decimal(9, 2)' \
    'suffix Decimal(9, 2)' 'dash Decimal(9, 2)' 'point Decimal(9, 2)' 'points Decimal(9, 2)' 'exponent Decimal(9, 2)' \
    'array Array(Decimal(9, 2))' 'doc Decimal(9, 2)' 'large Int32'
do
    $CLICKHOUSE_CLIENT -q "SELECT * FROM $(collection decimal_errors "$column")" 2>&1 \
        | grep -o -m1 -E '(The value|Type mismatch,) .* column .*[A-Z_]{5,}\)' || echo "no error for $column"
done

echo '--- Filters: the predicate, the rows of MongoDB, the rows of the local copy'
$CLICKHOUSE_CLIENT -q "
    CREATE TABLE local_copy (id Int32, price Decimal(9, 2)) ENGINE = Memory;
    INSERT INTO local_copy SELECT * FROM $(collection decimals 'id Int32, price Decimal(9, 2)');
    CREATE TABLE local_copy_nullable (id Int32, price Nullable(Decimal(9, 2))) ENGINE = Memory;
    INSERT INTO local_copy_nullable SELECT * FROM $(collection decimals 'id Int32, price Nullable(Decimal(9, 2))');"

# The query for the predicate $3 over the `Decimal` column of the type $1 and its local copy $2.
compare()
{
    echo "
        SELECT '${3//\'/\'\'}',
            (SELECT groupArray(id) FROM (SELECT id FROM $(collection decimals "id Int32, price $1") WHERE $3 ORDER BY id)),
            (SELECT groupArray(id) FROM (SELECT id FROM $2 WHERE $3 ORDER BY id));"
}

{
    for predicate in 'price = 80' 'price = 1.23' 'price = 0.29' "price = '80.00'" 'price = 1.23::Decimal(9, 2)' 'price < 1.235' 'price <= 1.23' \
        'price > -1.239' 'price >= 80' '0.29 <= price' 'price != 80' 'price IN (80, 1.23)' "price IN ('80.00', '0.29')" 'price NOT IN (80)' \
        'price = 1.23 OR id = 7' 'price > 1 AND id < 5' 'price != 80 OR id = 7'
    do
        compare 'Decimal(9, 2)' local_copy "$predicate"
    done
    for predicate in 'price IS NULL' 'price = 1.23' 'price < 1.235' 'price IN (80, NULL)'; do
        compare 'Nullable(Decimal(9, 2))' local_copy_nullable "$predicate"
    done
} | $CLICKHOUSE_CLIENT

echo '--- What is sent to MongoDB: the operators, the limit and the sort'
for clauses in 'WHERE id > 1 ORDER BY id LIMIT 2' 'WHERE price > 1 LIMIT 2' 'WHERE price = 1 LIMIT 2' 'WHERE price != 1 LIMIT 2' \
    'WHERE price > 1 AND id < 5 LIMIT 2' 'WHERE price = 1 OR id = 7 LIMIT 2' \
    'WHERE price > 1 ORDER BY id LIMIT 2' 'ORDER BY price, id LIMIT 3' 'ORDER BY id, price LIMIT 3'
do
    : > "$WORK_DIR/log"
    $CLICKHOUSE_CLIENT -q "SELECT id FROM $(collection decimals 'id Int32, price Decimal(9, 2)') $clauses" > /dev/null
    echo "$clauses:$(grep -o -E '"(\$[a-z]+|limit|sort)":' "$WORK_DIR/log" | grep -v -F 'db' | tr -d '":' | sed 's/^/ /' | tr -d '\n')"
done
$CLICKHOUSE_CLIENT -q "SELECT id, price FROM $(collection decimals 'id Int32, price Decimal(9, 2)') ORDER BY price, id LIMIT 3"
$CLICKHOUSE_CLIENT -q "SELECT id, price FROM $(collection decimals 'id Int32, price Decimal(9, 2)') WHERE price > 1.23 ORDER BY id LIMIT 4"

echo '--- Dictionaries'
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d_hashed (id UInt64, price Decimal(9, 2)) PRIMARY KEY id
    SOURCE(MONGODB(HOST '127.0.0.1' PORT ${PORT} DB 'db' COLLECTION 'decimals')) LAYOUT(HASHED()) LIFETIME(0);
    CREATE DICTIONARY d_direct (id UInt64, price Decimal(9, 2)) PRIMARY KEY id
    SOURCE(MONGODB(HOST '127.0.0.1' PORT ${PORT} DB 'db' COLLECTION 'decimals')) LAYOUT(DIRECT());
    SELECT dictGet('d_hashed', 'price', toUInt64(1)), dictGet('d_hashed', 'price', toUInt64(4)), dictGet('d_hashed', 'price', toUInt64(12));
    SELECT dictGet('d_direct', 'price', toUInt64(1)), dictGet('d_direct', 'price', toUInt64(4)), dictGet('d_direct', 'price', toUInt64(12));"
