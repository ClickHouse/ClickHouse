#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Protobuf and CapnProto are not in the fast test build.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# On the server, `output_format_schema` names a file in the shared `format_schema_path`, which every user reads through
# `format_schema`. The server's formatter is used only over HTTP: the native client formats `FORMAT Protobuf` itself.

N=$CLICKHOUSE_TEST_UNIQUE_NAME
S=$CLICKHOUSE_SCHEMA_FILES
UA=${CLICKHOUSE_DATABASE}_ua
UB=${CLICKHOUSE_DATABASE}_ub
DB=$CLICKHOUSE_DATABASE
# The exports whose temporary files are counted write to their own directory: other `.tmp` files in
# `format_schema_path` belong to queries running in parallel.
D=${N}_dir

function query()
{
    local user=$1
    shift
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -H "X-ClickHouse-User: $user" --data-binary "$*"
}

function hex() { od -An -tx1 | tr -d ' \n'; echo; }
function error() { grep -oE 'ACCESS_DENIED|FILE_ALREADY_EXISTS|BAD_ARGUMENTS' || echo 'no error'; }

function cleanup()
{
    rm -f "$S/$N".* "$S/${N}"_*.* "$S/__cache__/$N".* "$S/__CACHE__/$N".* "$CLICKHOUSE_USER_FILES/${N}"_*.pb "$CLICKHOUSE_TMP/${N}"_local.proto
    rm -rf "${S:?}/$D"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS a_data"
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS b_data"
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $UA, $UB"
}
cleanup
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
CREATE TABLE a_data (customer_id UInt64, invoice_total UInt64) ENGINE = Memory;
INSERT INTO a_data VALUES (7, 900);
CREATE TABLE b_data (seed UInt8) ENGINE = Memory;
INSERT INTO b_data VALUES (1);
CREATE USER $UA;
CREATE USER $UB;
GRANT SELECT ON $DB.a_data TO $UA;
GRANT SELECT ON $DB.b_data TO $UB;
"

A_EXPORT="SELECT customer_id, invoice_total FROM $DB.a_data FORMAT Protobuf"
B_EXPORT="SELECT toUInt64(22) AS invoice_total, toUInt64(33) AS customer_id FROM $DB.b_data FORMAT Protobuf"

echo "-- the first export creates the file, a re-run with the same schema uses it"
query "$UA" "$A_EXPORT SETTINGS output_format_schema = '$N.proto'" | hex
cp "$S/$N.proto" "$S/${N}_orig.proto"
query "$UA" "$A_EXPORT SETTINGS output_format_schema = '$N.proto'" | hex

echo "-- the other user has no access to the table and no FILE grant"
query "$UB" "SELECT * FROM $DB.a_data" | error
query "$UB" "INSERT INTO FUNCTION file('${N}_direct.txt', 'LineAsString', 'line String') SELECT toString(seed) FROM $DB.b_data" | error

echo "-- another schema under the same name is refused, the file is not changed"
query "$UB" "$B_EXPORT SETTINGS output_format_schema = '$N.proto'" | error
cmp -s "$S/$N.proto" "$S/${N}_orig.proto" && echo 'unchanged'

echo "-- the first user's export with the file as a named schema"
query default "SYSTEM CLEAR FORMAT SCHEMA CACHE FOR Protobuf"
query "$UA" "$A_EXPORT SETTINGS format_schema = '$N.proto:Message'" | hex

echo "-- a new name is created"
query "$UB" "$B_EXPORT SETTINGS output_format_schema = '${N}_b.proto'" | hex
grep -c 'invoice_total = 1' "$S/${N}_b.proto"

echo "-- the schema cache directory is refused"
query "$UB" "$B_EXPORT SETTINGS output_format_schema = '__cache__/$N.proto'" | error
query "$UB" "$B_EXPORT SETTINGS output_format_schema = './__cache__/$N.proto'" | error
query "$UB" "$B_EXPORT SETTINGS output_format_schema = '__CACHE__/$N.proto'" | error
test -e "$S/__cache__/$N.proto" && echo 'created' || echo 'not created'

echo "-- one query that builds the schema for each file"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${N}_1.pb', 'Protobuf', 'x UInt64') SELECT number FROM numbers(3)"
$CLICKHOUSE_CLIENT -q "INSERT INTO FUNCTION file('${N}_2.pb', 'Protobuf', 'x UInt64') SELECT number FROM numbers(2)"
query default "SELECT count() FROM file('${N}_{1,2}.pb', 'Protobuf', 'x UInt64') SETTINGS output_format_schema = '${N}_m.proto'"

echo "-- concurrent creations of one name: one wins, the file is complete"
X="SELECT toUInt64(1) AS a, toUInt64(2) AS b FORMAT Protobuf"
Y="SELECT toUInt64(2) AS b, toUInt64(1) AS a FORMAT Protobuf"
query default "$X SETTINGS output_format_schema = '${N}_x.proto'" > /dev/null
query default "$Y SETTINGS output_format_schema = '${N}_y.proto'" > /dev/null
query default "$X SETTINGS output_format_schema = '${N}_race.proto'" > "$CLICKHOUSE_TMP/${N}_rx.out" &
query default "$Y SETTINGS output_format_schema = '${N}_race.proto'" > "$CLICKHOUSE_TMP/${N}_ry.out" &
wait
cat "$CLICKHOUSE_TMP/${N}_rx.out" "$CLICKHOUSE_TMP/${N}_ry.out" | grep -c 'FILE_ALREADY_EXISTS'
if grep -q 'FILE_ALREADY_EXISTS' "$CLICKHOUSE_TMP/${N}_rx.out"; then WINNER=y; else WINNER=x; fi
cmp -s "$S/${N}_race.proto" "$S/${N}_$WINNER.proto" && echo 'winner'
rm -f "$CLICKHOUSE_TMP/${N}_rx.out" "$CLICKHOUSE_TMP/${N}_ry.out"

echo "-- CapnProto"
A_CAPNP="SELECT customer_id, invoice_total FROM $DB.a_data FORMAT CapnProto"
B_CAPNP="SELECT toUInt64(22) AS invoice_total, toUInt64(33) AS customer_id FROM $DB.b_data FORMAT CapnProto"
query "$UA" "$A_CAPNP SETTINGS output_format_schema = '$N.capnp'" | hex
cp "$S/$N.capnp" "$S/${N}_orig.capnp"
query "$UA" "$A_CAPNP SETTINGS output_format_schema = '$N.capnp'" | hex
cmp -s "$S/$N.capnp" "$S/${N}_orig.capnp" && echo 'unchanged'
query "$UB" "$B_CAPNP SETTINGS output_format_schema = '$N.capnp'" | error
cmp -s "$S/$N.capnp" "$S/${N}_orig.capnp" && echo 'unchanged'

echo "-- a schema that does not compile is not published, the name stays free"
mkdir -p "$S/$D"
query default "SELECT count() FROM numbers(1) FORMAT Protobuf SETTINGS output_format_schema = '$D/bad.proto'" | grep -q 'Exception' && echo 'error'
test -e "$S/$D/bad.proto" && echo 'created' || echo 'not created'
query default "SELECT count() AS cnt FROM numbers(1) FORMAT Protobuf SETTINGS output_format_schema = '$D/bad.proto'" | hex
query default "SELECT count() FROM numbers(1) FORMAT CapnProto SETTINGS output_format_schema = '$D/bad.capnp'" | grep -q 'Exception' && echo 'error'
test -e "$S/$D/bad.capnp" && echo 'created' || echo 'not created'
echo "-- a query that fails before it runs does not take the name"
query "$UB" "$A_EXPORT SETTINGS output_format_schema = '$D/denied.proto'" | error
test -e "$S/$D/denied.proto" && echo 'created' || echo 'not created'
ls "$S/$D" | grep -c '\.tmp$'

echo "-- clickhouse-local writes its own file and replaces it"
$CLICKHOUSE_LOCAL -q "SELECT toUInt64(1) AS a FORMAT Protobuf SETTINGS output_format_schema = '$CLICKHOUSE_TMP/${N}_local.proto'" > /dev/null
$CLICKHOUSE_LOCAL -q "SELECT toUInt64(1) AS b FORMAT Protobuf SETTINGS output_format_schema = '$CLICKHOUSE_TMP/${N}_local.proto'" > /dev/null
grep -c 'uint64 b = 1' "$CLICKHOUSE_TMP/${N}_local.proto"
