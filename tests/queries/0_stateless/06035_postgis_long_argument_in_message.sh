#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An argument that is quoted in the message of an error can be a string of any length. The message has
# the beginning of the argument and not all of it: a message of a hundred megabytes is built, logged and sent
# for seconds, long after the time limit of the query.

$CLICKHOUSE_CLIENT --query "CREATE TABLE long_argument ENGINE = Memory AS SELECT repeat('x', 1000000) AS s"

# The code of the error, and whether the output of the client, which has the message in it, has a long piece
# of the argument.
function check()
{
    local output
    output=$($CLICKHOUSE_CLIENT --query "SELECT $1 FROM long_argument" 2>&1)
    local code
    code=$(echo "$output" | grep -o -E 'BAD_ARGUMENTS|CANNOT_PARSE_TEXT' | head -1)
    if echo "$output" | grep -q -E 'x{200}'
    then
        echo "$1: $code, the message has a long piece of the argument"
    else
        echo "$1: $code, the message is short"
    fi
}

check "swapOrdinates('POINT(1 2)', s)"
check "relateMatch('FF2FF1212', s)"
check "relateMatch(s, 'T********')"
check "ST_Relate('POINT(1 1)', 'POINT(1 1)', s)"
check "ST_Buffer('POINT(1 2)', 1, s)"
check "ST_Buffer('POINT(1 2)', 1, concat('join=', s))"
check "ST_Buffer('POINT(1 2)', 1, concat('endcap=', s))"
check "ST_Buffer('POINT(1 2)', 1, concat('side=', s))"
check "ST_Buffer('POINT(1 2)', 1, concat(s, '=1'))"
check "ST_OffsetCurve('LINESTRING(0 0,1 1)', 1, concat(s, '=1'))"
check "ST_MakeValid('POLYGON((0 0,1 1,1 0,0 0))', s)"
check "ST_MakeValid('POLYGON((0 0,1 1,1 0,0 0))', concat('method=', s))"
check "ST_MakeValid('POLYGON((0 0,1 1,1 0,0 0))', concat('keepcollapsed=', s))"
check "readWKTPoint(concat('POINT(', s, ' 1)'))"

# A short argument is quoted as it is, and a long one up to the end of a character of UTF-8.
$CLICKHOUSE_CLIENT --query "SELECT swapOrdinates('POINT(1 2)', 'xyz')" 2>&1 | grep -o -E "got '[^']*'" | head -1
$CLICKHOUSE_CLIENT --query "SELECT swapOrdinates('POINT(1 2)', concat('x', repeat('й', 100)))" 2>&1 | grep -o -E "got '[^']*'" | head -1

$CLICKHOUSE_CLIENT --query "DROP TABLE long_argument"
