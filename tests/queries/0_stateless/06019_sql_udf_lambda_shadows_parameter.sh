#!/usr/bin/env bash

# A lambda in the body of a SQL function can have an argument with the name of a parameter of the function.
# `CREATE VIEW`, `CREATE TABLE ... AS SELECT` and the default of a column replace the call of the function
# with its body, and inside such a lambda the name is the argument of the lambda, not the parameter.
# The lambda of `APPLY` is one of these lambdas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    CREATE FUNCTION ${F}_apply AS x -> x + (SELECT * APPLY(x -> x + 1) FROM (SELECT 1 AS a));
    CREATE FUNCTION ${F}_map AS x -> arrayMap(x -> x + 1, [x]);
    CREATE FUNCTION ${F}_nested AS (x, y) -> arrayMap(x -> arrayMap(y -> x + y, [y]), [x]);
    CREATE FUNCTION ${F}_one_of_two AS (x, y) -> arrayMap((x, z) -> x + y + z, [x], [y]);
    CREATE FUNCTION ${F}_double AS x -> x * 2;
    CREATE FUNCTION ${F}_call AS x -> arrayMap(x -> ${F}_double(x), [x]);
    CREATE FUNCTION ${F}_apply_uses AS x -> (SELECT * APPLY(y -> y + x) FROM (SELECT 1 AS a));
    CREATE FUNCTION ${F}_apply_parameter AS x -> (SELECT * APPLY(quantileExact(x)) FROM (SELECT 1 AS a));
    CREATE FUNCTION ${F}_sum AS x -> x + arraySum(arrayMap(x -> x + 1, [1]));
    CREATE FUNCTION ${F}_inner AS (arr, n) -> arrayMap(x -> x + n, arr);
    CREATE FUNCTION ${F}_outer AS x -> ${F}_inner([1, 2], x);
    CREATE FUNCTION ${F}_free AS () -> x + 1;
    CREATE FUNCTION ${F}_outer_free AS x -> ${F}_free();
"

function check()
{
    local name=$1
    local call=$2

    echo "--- ${name}"
    $CLICKHOUSE_CLIENT --query "
        SELECT ${F}_${call} AS r;
        CREATE VIEW v_${name} AS SELECT ${F}_${call} AS r;
        SELECT * FROM v_${name};
        SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_${name}';
        CREATE TABLE t_${name} ENGINE = Memory AS SELECT ${F}_${call} AS r;
        SELECT * FROM t_${name};
    "
}

check apply 'apply(7)'
check map 'map(7)'
check nested 'nested(1, 10)'
check one_of_two 'one_of_two(1, 2)'
check call 'call(7)'
check apply_uses 'apply_uses(7)'
check apply_parameter 'apply_parameter(0.5)'
check sum 'sum(7)'

# The parameter of a function is an argument of another function, whose body has a lambda with an argument
# of the same name: the parameter is replaced in the arguments of the call, before the body of the other
# function is put instead of the call.
check outer 'outer(5)'

# A name in the body of a function that is not its parameter is a parameter of the function that calls it.
check outer_free 'outer_free(7)'

echo "--- the argument of the function is a column"
$CLICKHOUSE_CLIENT --query "
    CREATE VIEW v_column AS SELECT ${F}_map(y) AS r, ${F}_apply(y) AS s, ${F}_outer(y) AS t, ${F}_call(y + 1) AS u FROM (SELECT 7 AS y);
    SELECT * FROM v_column;
    SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_column';
"

echo "--- the default of a column"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_default (a UInt64, b Array(UInt64) DEFAULT ${F}_map(a)) ENGINE = Memory;
    INSERT INTO t_default (a) VALUES (7);
    SELECT * FROM t_default;
    SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_default' AND name = 'b';
"

$CLICKHOUSE_CLIENT --query "
    DROP FUNCTION ${F}_apply;
    DROP FUNCTION ${F}_map;
    DROP FUNCTION ${F}_nested;
    DROP FUNCTION ${F}_one_of_two;
    DROP FUNCTION ${F}_call;
    DROP FUNCTION ${F}_double;
    DROP FUNCTION ${F}_apply_uses;
    DROP FUNCTION ${F}_apply_parameter;
    DROP FUNCTION ${F}_sum;
    DROP FUNCTION ${F}_outer;
    DROP FUNCTION ${F}_inner;
    DROP FUNCTION ${F}_outer_free;
    DROP FUNCTION ${F}_free;
"
