#!/usr/bin/env bash

# `CREATE VIEW`, `CREATE TABLE ... AS SELECT` and the default of a column replace the call of a SQL function
# with its body. An identifier in an argument of the call must not become the argument of a lambda of the body
# that has the same name: the argument of the lambda is renamed if the argument of the call is put inside it.
# The result is the same as the result of the query that calls the function.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    CREATE FUNCTION ${F}_add AS y -> arrayMap(x -> x + y, [1]);
    CREATE FUNCTION ${F}_both AS (x, y) -> arrayMap(x -> x + y, [x]);
    CREATE FUNCTION ${F}_double AS arr -> arrayMap(x -> x * 2, arr);
    CREATE FUNCTION ${F}_apply AS y -> (SELECT * APPLY(x -> x + y) FROM (SELECT 1 AS b));
    CREATE FUNCTION ${F}_element AS y -> arrayMap(x -> x.a + y, [CAST((1, 2), 'Tuple(a UInt8, b UInt8)')]);
    CREATE FUNCTION ${F}_nested AS y -> arrayMap(x -> arraySum(arrayMap(x -> x + y, [x])), [1]);
    CREATE FUNCTION ${F}_inside AS y -> arrayMap(x -> arrayMap(x -> x + 1, [x + y]), [1]);
    CREATE FUNCTION ${F}_taken AS y -> arrayMap(x -> x + y + x_1, [1]);
    CREATE FUNCTION ${F}_free AS () -> x + 1;
    CREATE FUNCTION ${F}_calls_free AS y -> arrayMap(x -> ${F}_free() + y, [5]);
    CREATE FUNCTION ${F}_two AS (y, z) -> arrayMap((x, w) -> x + w + y + z, [1], [2]);
    CREATE FUNCTION ${F}_inner AS (arr, n) -> arrayMap(x -> x + n, arr);
    CREATE FUNCTION ${F}_outer AS x -> ${F}_inner([1, 2], x);
    CREATE FUNCTION ${F}_length AS y -> arrayMap(length -> length([1, 2]) + length + y, [1]);
    CREATE FUNCTION ${F}_subquery AS (arr, k) -> arrayMap(x -> x * k + (SELECT max(x) FROM (SELECT 7 AS x)), arr);
    CREATE FUNCTION ${F}_in_subquery AS y -> arrayMap(x -> x + (SELECT y + 1), [1]);
    CREATE FUNCTION ${F}_no_use AS (y, z) -> arrayMap(x -> x + ${F}_free() + (SELECT max(x) FROM (SELECT 7 AS x)), [z]);
    CREATE FUNCTION ${F}_alias AS y -> arrayMap(x -> x + y + (100 AS x_1), [1]);
    CREATE FUNCTION ${F}_higher AS g -> arrayMap(x -> arraySum(arrayMap(g, [x])), [1]);
    CREATE FUNCTION ${F}_higher_plus AS (g, y) -> arrayMap(x -> arraySum(arrayMap(g, [x])) + y, [1]);
"

function check()
{
    local name=$1
    local call=$2
    local source=${3:-(SELECT 1 AS a, 10 AS x, 100 AS w, 1000 AS x_1)}

    echo "--- ${name}"
    $CLICKHOUSE_CLIENT --query "
        SELECT ${F}_${call} AS r FROM ${source};
        CREATE VIEW v_${name} AS SELECT ${F}_${call} AS r FROM ${source};
        SELECT * FROM v_${name};
        SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_${name}';
        CREATE TABLE t_${name} ENGINE = Memory AS SELECT ${F}_${call} AS r FROM ${source};
        SELECT * FROM t_${name};
    "
}

# The argument of the call is the name of the argument of the lambda, or an expression with this name.
check add 'add(x)'
check add_expression 'add(x * 2 + a)'
check add_other 'add(a)'

# The argument of the lambda has the name of a parameter as well.
check both 'both(a, x)'
check both_same 'both(a, a)'
check both_x 'both(x, x)'

# The parameter is not used inside the lambda, so nothing is renamed.
check double 'double([x])'

# The lambda of APPLY.
check apply 'apply(x)'

# An element of the argument of the lambda, and an element of a table with the name of the argument of the lambda.
check element 'element(x)'
check add_compound 'add(x.v)' '(SELECT 10 AS v) AS x'

# A lambda inside a lambda. Each of them is renamed only if the argument of the call is put inside it.
check nested 'nested(x)'
check inside 'inside(x)'

# The first new name is used in the function already.
check taken 'taken(x)'

# A function that is called inside the lambda uses the name of the argument of the lambda.
check calls_free 'calls_free(x)'

# A lambda with two arguments.
check two 'two(x, w)'
check two_one 'two(w, 5)'

# The argument of the function is an argument of another function, whose body has the lambda.
check outer 'outer(x)'

# The name in the argument is the argument of a lambda of the argument itself, so it is not a name of the place
# of the call, and nothing is renamed. Another name in a lambda of the argument is a name of the place of the call.
check add_lambda 'add(arraySum(arrayMap(x -> x * 2, [a])))'
check add_lambda_free 'add(arraySum(arrayMap(v -> v * x, [a])))'

# A lambda as an argument is not an expression of the place of the call: the query resolves its names where
# the parameter is used, so a name in it is the argument of the lambda around that place, and nothing is renamed.
check higher 'higher(v -> v * x)'

# The same, but the argument of the lambda around that place is renamed because of another argument of the call:
# the name in the lambda that is an argument follows it.
check higher_plus 'higher_plus(v -> v * x, x)'

# A subquery inside the lambda does not see the argument of the lambda, so a name in the subquery is not renamed.
check subquery 'subquery([1, 2], x)'
check in_subquery 'in_subquery(x)'

# The argument with the name of the argument of the lambda is not put inside the lambda, although the lambda
# calls a function: nothing is renamed.
check no_use 'no_use(x, 1)'

# The first new name is an alias inside the lambda.
check alias 'alias(x)'

# A function with the name of the argument of the lambda is called inside the lambda: the call is not renamed.
check length 'length(length)' '(SELECT 10 AS length)'

echo "--- the default of a column"
$CLICKHOUSE_CLIENT --query "
    CREATE TABLE t_default (x UInt64, r Array(UInt64) DEFAULT ${F}_add(x)) ENGINE = Memory;
    INSERT INTO t_default (x) VALUES (10);
    SELECT * FROM t_default;
    SELECT default_expression FROM system.columns WHERE database = currentDatabase() AND table = 't_default' AND name = 'r';
"

$CLICKHOUSE_CLIENT --query "
    DROP FUNCTION ${F}_add;
    DROP FUNCTION ${F}_both;
    DROP FUNCTION ${F}_double;
    DROP FUNCTION ${F}_apply;
    DROP FUNCTION ${F}_element;
    DROP FUNCTION ${F}_nested;
    DROP FUNCTION ${F}_inside;
    DROP FUNCTION ${F}_taken;
    DROP FUNCTION ${F}_calls_free;
    DROP FUNCTION ${F}_two;
    DROP FUNCTION ${F}_outer;
    DROP FUNCTION ${F}_inner;
    DROP FUNCTION ${F}_length;
    DROP FUNCTION ${F}_subquery;
    DROP FUNCTION ${F}_in_subquery;
    DROP FUNCTION ${F}_no_use;
    DROP FUNCTION ${F}_alias;
    DROP FUNCTION ${F}_higher;
    DROP FUNCTION ${F}_higher_plus;
    DROP FUNCTION ${F}_free;
"
