#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A remote query reads and sends blocks on a small coroutine stack. A value whose type is nested too deep must work or
# report TOO_DEEP_RECURSION there.

# $1 levels of Array(Dynamic), then $2 levels of JSON(a JSON(a ...)) around an Int64.
json_value() { echo "format(RowBinary, 'd Dynamic', unhex(concat(repeat('1E2B0801', $1), repeat('3000800820010161', $2), '0A', repeat('0000', $2), repeat('010161', $2), '2A00000000000000')))"; }

# $1 levels of Tuple(Dynamic) around an Int64.
tuple_value() { echo "format(RowBinary, 'd Dynamic', unhex(concat(repeat('1F012B08', $1), '0A2A00000000000000')))"; }

# $1 levels of Array(Dynamic), then $2 levels of Map(UInt8, ...) around a String.
map_value() { echo "format(RowBinary, 'd Dynamic', unhex(concat(repeat('1E2B0801', $1), repeat('2701', $2), '15', repeat('0107', $2), '0161')))"; }

# $1 levels of Array(Dynamic), then $2 levels of Array around a String of 3.2 MB. `view` keeps the String itself out of
# the text that is sent to the shard: with serialize_query_plan = 1 the shard applies max_query_size to that text.
array_value() { echo "view(SELECT d FROM format(RowBinary, 'd Dynamic', concat(unhex(concat(repeat('1E2B0801', $1), repeat('1E', $2), '15', repeat('01', $2), '80A8C301')), arrayStringConcat(arrayMap(x -> leftPad(hex(sipHash64(x)), 16, '0'), range(200000))))))"; }

settings="SETTINGS async_socket_for_remote = 1, async_query_sending_for_remote = 1"

check()
{
    local label=$1 expect=$2 query=$3
    local out
    out=$($CLICKHOUSE_CLIENT -q "$query FORMAT Null $settings" 2>&1)
    if [[ ( -z "$out" && "$expect" != throw )
        || ( "$out" == *TOO_DEEP_RECURSION* && "$expect" != ok )
        || ( "$out" == *TOO_DEEP_AST* && "$expect" == any ) ]]; then
        echo "$label: ok"
    else
        echo "$label: $out"
    fi
}

receive() { check "receive $1" "$2" "SELECT d FROM remote('127.0.0.2', $3)"; }
send() { check "send $1" "$2" "SELECT count() FROM remote('127.0.0.2', system.one) WHERE NOT ignore((SELECT d FROM $3))"; }

# 10 levels fit on every build, 180 levels exceed the coroutine stack on every build.
for depth in 10 95 130 160 180; do
    case $depth in
        10) expect=ok; json=5 ;;
        180) expect=throw; json=36 ;;
        *) expect=any; json=36 ;;
    esac
    receive "JSON $depth" "$expect" "$(json_value $depth $json)"
    send "JSON $depth" "$expect" "$(json_value $depth $json)"
done

receive "Tuple 215" any "$(tuple_value 215)"
send "Tuple 215" any "$(tuple_value 215)"

# 149 is the most levels of Map or Array that a release build accepts. A build that accepts fewer can refuse the type
# with TOO_DEEP_AST.
receive "Map 90" any "$(map_value 90 149)"
send "Map 150" any "$(map_value 150 149)"
receive "Array 135" any "$(array_value 135 149)"

$CLICKHOUSE_CLIENT -q "SELECT count() FROM remote('127.0.0.2', system.one)"
