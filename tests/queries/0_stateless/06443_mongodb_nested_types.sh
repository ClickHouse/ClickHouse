#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MongoDB table engine, table function and dictionary source are not built in the Fast test build

# Reads documents into columns of the types `Tuple`, `Map` and `JSON`, and strings into `LowCardinality`, `FixedString`,
# `IPv4`, `IPv6` and `Enum` columns. MongoDB does not compare these values as ClickHouse does, so it must not get
# a filter, a sort or a limit that depends on them.

# A filter that is not sent is a warning in the log.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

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
        DROP DICTIONARY IF EXISTS texts_dictionary;
        DROP TABLE IF EXISTS restaurants;
        DROP TABLE IF EXISTS restaurants_copy;
        DROP TABLE IF EXISTS texts;
        DROP TABLE IF EXISTS texts_copy;"
    kill "$SERVER_PID" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

for _ in $(seq 1 300); do
    [ -s "$WORK_DIR/ports" ] && break
    sleep 0.1
done
PORT=$(head -n1 "$WORK_DIR/ports")
CLIENT="$CLICKHOUSE_CLIENT --session_timezone UTC"

echo '--- The query of the issue 51929'
$CLIENT -q "
    SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'restaurants', '', '', 'name String, restaurant_id String, cuisine String, borough String, address Tuple(building String, coord Array(Float32), street String, zipcode String)', 'connectTimeoutMS=10000&socketTimeoutMS=10000&authSource=admin') LIMIT 1 FORMAT Vertical"

RESTAURANTS="
    id Int32,
    address Tuple(building String, coord Array(Float64), street Nullable(String), zipcode String),
    grades Array(Tuple(date DateTime, grade String, score Int32)),
    building String ALIAS address.building"
TEXTS="
    id Int32,
    lc LowCardinality(String),
    alc Array(LowCardinality(String)),
    fs FixedString(3),
    ip IPv4,
    n_ip Nullable(IPv4),
    ip6 IPv6,
    e Enum8('a' = 1, 'b' = 2),
    m Map(String, Int32),
    j JSON,
    upper_lc String ALIAS upper(lc)"

$CLIENT -q "
    CREATE TABLE restaurants (${RESTAURANTS}) ENGINE = MongoDB('127.0.0.1:${PORT}', 'db', 'restaurants', '', '');
    CREATE TABLE texts (${TEXTS}) ENGINE = MongoDB('127.0.0.1:${PORT}', 'db', 'texts', '', '');
    CREATE TABLE restaurants_copy (${RESTAURANTS}) ENGINE = Memory;
    CREATE TABLE texts_copy (${TEXTS}) ENGINE = Memory;
    INSERT INTO restaurants_copy SELECT * FROM restaurants;
    INSERT INTO texts_copy SELECT * FROM texts;

    SELECT '--- Tuple and Array(Tuple)';
    SELECT * FROM restaurants;
    SELECT address.building, address.coord[1], grades.score, building FROM restaurants;

    SELECT '--- LowCardinality, FixedString, IPv4, IPv6, Enum, Map';
    SELECT id, lc, alc, hex(fs), ip, n_ip, ip6, e, m FROM texts;"

# The columns of the second argument from the only document of the collection `nested`.
nested()
{
    echo "SELECT $1 FROM mongodb('127.0.0.1:${PORT}', 'db', 'nested', '', '', '${2//\'/\'\'}')"
}

$CLIENT -q "
    SELECT '--- Tuples in tuples and in arrays, tuples without names';
    $(nested '*' 'tuples Tuple(a Int32, b Tuple(c String, d Array(Int64), e UInt8))');
    $(nested '*' 'tuple_matrix Array(Array(Tuple(a Int32, b String)))');
    $(nested '*' "tuples Tuple(a Enum8('x' = 1, '1' = 2), missing Enum8('x' = 1, 'y' = 2))");
    $(nested '*' 'positions Tuple(Int32, Nullable(Int32), String), points Array(Point), array Tuple(Int64, String)');

    SELECT '--- Map';
    $(nested '*' 'map_of_arrays Map(LowCardinality(String), Array(Int32))');
    $(nested '*' 'map_of_documents Map(String, Tuple(a Int32, b String))');
    $(nested '*' 'map_of_documents Map(String, String)');
    $(nested '*' 'maps Array(Map(String, Int32))');

    SELECT '--- Other types';
    $(nested '*' 'wide Int512, string LowCardinality(Nullable(String)), missing LowCardinality(Nullable(String)), number LowCardinality(FixedString(3))');"

echo '--- JSON'
$CLIENT -q "
    $(nested 'arrayJoin(JSONAllPathsWithTypes(json))' 'json JSON');
    $(nested 'json.date, json.old_date, json.far_date, json.timestamp, json.int64, json.array, json.document.a.b' 'json JSON');
    $(nested 'json_array, tuples, missing' 'json_array Array(JSON), tuples Nullable(JSON), missing Nullable(JSON)');
    $(nested 'json.date, json.old_date' "json JSON(date DateTime64(3, 'UTC'), old_date String)");

    -- The moment does not depend on the time zone of the session and on the format of dates.
    $(nested "dynamicType(json.date), json.date::DateTime64(3, 'UTC')" 'json JSON') SETTINGS session_timezone = 'America/New_York';
    $(nested "dynamicType(json.date), json.date::DateTime64(3, 'UTC')" 'json JSON') SETTINGS date_time_input_format = 'basic';
    $(nested 'us_date.text, us_date.date' 'us_date JSON') SETTINGS date_time_input_format = 'best_effort';
    $(nested 'us_date.text, us_date.date' 'us_date JSON') SETTINGS date_time_input_format = 'best_effort_us';
    $(nested 'us_date.text, us_date.date' 'us_date JSON') SETTINGS date_time_input_format = 'basic';

    $(nested '*' 'repeated JSON'); -- { serverError INCORRECT_DATA }
    $(nested '*' 'repeated JSON') SETTINGS type_json_skip_duplicated_paths = 1;"

echo '--- Decimal128 and the types without a counterpart in JSON'
rare_types()
{
    echo "SELECT $1 FROM mongodb('127.0.0.1:${PORT}', 'db', 'rare_types', '', '', '$2')"
}
$CLIENT -q "
    $(rare_types '*' 'document Tuple(decimal Decimal(9, 2), large_decimal Float64, code String, missing Decimal(9, 2), huge_decimal String)');
    $(rare_types "document['decimal'], document['nan'], document['max_key']" 'document Map(String, String)');
    $(rare_types '*' 'decimals Tuple(Decimal(9, 2), Nullable(Decimal(9, 2)), Decimal(9, 2), Float64, Decimal(9, 2), String)');
    $(rare_types 'arrayJoin(JSONAllPathsWithTypes(document))' 'document JSON');
    $(rare_types 'document.decimal, document.nan, document.huge_decimal' 'document JSON(decimal Decimal(9, 2))');"

echo '--- Values that do not fit the type'
$CLIENT -q "
    $(nested '*' 'string Tuple(a String)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'number Tuple(a String)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'array Tuple(a String)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'string Map(String, String)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'array Map(String, String)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'string JSON'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'number JSON'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'array JSON'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'tuples Tuple(Int32, String)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'array Tuple(Int32)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'array Tuple(Int32, Int32, Int32)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'array Array(Tuple(a Int32))'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'wrong_element Array(Tuple(a Int32, b Int32))'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'wrong_element Array(Tuple(b LowCardinality(Nullable(Int32)), a Int32))') SETTINGS allow_suspicious_low_cardinality_types = 1; -- { serverError TYPE_MISMATCH }
    $(nested '*' 'wrong_value Map(String, Int32)'); -- { serverError TYPE_MISMATCH }
    $(nested '*' 'string FixedString(4)'); -- { serverError TOO_LARGE_STRING_SIZE }
    $(nested '*' 'string IPv4'); -- { serverError CANNOT_PARSE_IPV4 }
    $(nested '*' "string Enum8('a' = 1)"); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }
    $(nested '*' 'string Variant(String, Int32)'); -- { serverError NOT_IMPLEMENTED }"

echo '--- Filters: the rows from MongoDB and from a copy of the table'
# A filter that is sent does not pass: the second query reads the rows instead of returning `NOT_IMPLEMENTED`.
check_filters()
{
    while IFS= read -r predicate; do
        echo "
            SELECT \$predicate\$${predicate}\$predicate\$,
                (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM $1 WHERE ${predicate//\{table\}/$1})),
                (SELECT arraySort(groupArray(id)) FROM (SELECT id FROM $1_copy WHERE ${predicate//\{table\}/$1_copy}))
            SETTINGS mongodb_throw_on_unsupported_query = 0;
            SELECT id FROM $1 WHERE ${predicate//\{table\}/$1}
            SETTINGS mongodb_throw_on_unsupported_query = 1; -- { serverError NOT_IMPLEMENTED }"
    done | $CLIENT --format TSVRaw
}

check_filters restaurants <<'EOF'
address = ('2780', [-73.98241999999999, 40.579505], 'Stillwell Avenue', '11224')
address != ('2780', [-73.98241999999999, 40.579505], 'Stillwell Avenue', '11224')
address IN (('2780', [-73.98241999999999, 40.579505], 'Stillwell Avenue', '11224'))
address.building = '2780'
address.building IN ('2780', '469')
empty(address.building)
building = '2780'
'2780' = building
building IN ('2780', '469')
building != '2780'
notEmpty(building)
length(grades) = 2
EOF
check_filters texts <<'EOF'
lc = 'a'
lc = '9'
lc IN ('a', '9')
lc NOT IN ('a', '9')
lc != 'a'
lc = ''
lc > '10'
empty(lc)
upper_lc = 'A'
notEmpty(upper_lc)
alc = ['a']
empty(alc)
notEmpty(alc)
fs = 'ab'
fs != 'ab'
ip = '10.0.0.1'
'9.0.0.1' >= ip
ip IN ('9.0.0.1', '10.0.0.1')
isNull(n_ip)
isNotNull(n_ip)
ip6 = '::1'
e = 'a'
e IN ('b')
m = map('a', 1, 'b', 2)
m['a'] = 1
empty(m)
notEmpty(m)
empty(j)
notEmpty(j)
j.a = 1
_table = '{table}'
_table != '{table}'
_table IN ('{table}', 'x')
notEmpty(_table)
id = 1 AND ip = '9.0.0.1'
id = 1 OR lc = '9'
EOF

echo '--- What was sent'
sent()
{
    : > "$WORK_DIR/log"
    echo "$1"
    $CLIENT -q "$1"
    python3 -c "
import json, sys
for line in open(sys.argv[1]):
    command = json.loads(line)['command']
    if 'find' in command:
        print({name: command[name] for name in ('filter', 'sort', 'limit') if command.get(name)})" "$WORK_DIR/log"
}

# A `String` column gets a superset filter, which also keeps the values the reader converts to text, so
# the `LIMIT` stays local. A sort is never sent: the order of the converted values can differ.
NUMBERS="mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32, s String')"
sent "SELECT x FROM ${NUMBERS} WHERE s = 'row 3' LIMIT 1" | sed "s/${PORT}/PORT/"
sent "SELECT x FROM ${NUMBERS} ORDER BY s DESC LIMIT 1" | sed "s/${PORT}/PORT/"

sent "SELECT id FROM texts WHERE lc = 'a' LIMIT 1 SETTINGS mongodb_throw_on_unsupported_query = 0"
sent "SELECT id FROM texts WHERE ip = '10.0.0.1' LIMIT 1 SETTINGS mongodb_throw_on_unsupported_query = 0"
sent "SELECT id FROM texts ORDER BY ip DESC LIMIT 1"
sent "SELECT id FROM texts ORDER BY lc DESC LIMIT 1 OFFSET 1"
sent "SELECT id FROM texts ORDER BY id DESC, ip LIMIT 1"
sent "SELECT id FROM texts ORDER BY upper_lc DESC LIMIT 1"
sent "SELECT id FROM texts ORDER BY _table, id LIMIT 1"
sent "SELECT id FROM restaurants ORDER BY address DESC LIMIT 1"
sent "SELECT id FROM restaurants ORDER BY building DESC LIMIT 1"
sent "SELECT id FROM restaurants ORDER BY address.building DESC LIMIT 1 SETTINGS mongodb_throw_on_unsupported_query = 0"

echo '--- Dictionary'
$CLIENT -q "
    CREATE DICTIONARY texts_dictionary (id UInt64, m Map(String, String), ip IPv4) PRIMARY KEY id
    SOURCE(MONGODB(HOST '127.0.0.1' PORT ${PORT} DB 'db' COLLECTION 'texts')) LAYOUT(HASHED()) LIFETIME(0);
    SELECT number, dictGet('texts_dictionary', ('m', 'ip'), number) FROM numbers(1, 5) ORDER BY number"
