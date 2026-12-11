#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# no-fasttest, no-msan: these builds have no embedded compiler.

# The compilations of one `CHJIT` instance run at the same time, each with a `TargetMachine` of its own.
# Parallel queries compile distinct regular expressions and expressions; their results must equal those of RE2 and of
# the interpreter.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Makes every pattern and expression new to the compiled-expression cache of the server, so each JIT query compiles.
salt="$RANDOM$RANDOM"

data="SELECT arrayStringConcat(arrayMap(i -> substring('ab0123456789xcd', 1 + cityHash64(number, i) % 15, 1), range(30))) AS s, number AS n FROM numbers(20000)"

patterns=(
    '[ab][0-9]x?[cd]'
    '[0-9][ab][0-9]+[cd]'
    'x[0-9]*[ab][ab]'
    '[cd][cd][0-9]x?'
    'a[0-9]+b'
    '[0-9]x[cd]+'
    '[ab]+[0-9][0-9][cd]'
    'c[ab]?[0-9]d'
)

function check_regexp()
{
    # `z` is not in the data, so the optional group changes no result.
    local pattern="${patterns[$1]}(?:z${salt})?"
    local jit re2
    jit=$($CLICKHOUSE_CLIENT --log_comment "$salt" -q "SELECT sum(match(s, '$pattern')) FROM ($data) SETTINGS compile_regular_expressions = 1, min_count_to_compile_regular_expression = 0")
    re2=$($CLICKHOUSE_CLIENT -q "SELECT sum(match(s, '$pattern')) FROM ($data) SETTINGS compile_regular_expressions = 0")
    if [[ "$jit" == "$re2" ]]
    then
        echo "regexp $1: OK"
    else
        echo "regexp $1: JIT $jit, RE2 $re2"
    fi
}

function check_expression()
{
    local expression="(n * $1 + $salt) * (n + $1)"
    local jit interpreted
    jit=$($CLICKHOUSE_CLIENT --log_comment "$salt" -q "SELECT sum($expression) FROM ($data) SETTINGS compile_expressions = 1, min_count_to_compile_expression = 0")
    interpreted=$($CLICKHOUSE_CLIENT -q "SELECT sum($expression) FROM ($data) SETTINGS compile_expressions = 0")
    if [[ "$jit" == "$interpreted" ]]
    then
        echo "expression $1: OK"
    else
        echo "expression $1: JIT $jit, interpreted $interpreted"
    fi
}

{
    for i in "${!patterns[@]}"
    do
        check_regexp "$i" &
        check_expression "$i" &
    done
    wait
} | sort

# Each JIT query compiled: each of the 8 regular expression queries its pattern, and at least one function per expression.
# A query can compile its pattern more than once: a test running in parallel can clear the compiled-expression cache
# between two blocks (`SYSTEM CLEAR COMPILED EXPRESSION CACHE`), so the queries are counted, not the compilations.
$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
    SELECT countIf(ProfileEvents['CompileRegexpFunction'] > 0), sum(ProfileEvents['CompileFunction']) >= 8
    FROM system.query_log
    WHERE event_date >= yesterday() AND current_database = currentDatabase() AND log_comment = '$salt' AND type = 'QueryFinish'"
