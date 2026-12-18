#!/usr/bin/env bash

# `CREATE VIEW` and `CREATE TABLE ... AS SELECT` replace the call of a SQL function with its body.
# A lambda as an argument of a SQL function is not an expression of the place of the call: the query that calls
# the function resolves the names of the lambda where the parameter is used. So if the lambda is passed to
# another SQL function, a name in it is the argument of a lambda of the body of that function, if there is one
# with this name around the place where the lambda is used, and only otherwise it is what it is at the place of
# the call. The result is the same as the result of the query that calls the function.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    CREATE FUNCTION ${F}_use AS h -> arrayMap(x -> arraySum(arrayMap(h, [x])), [3]);
    CREATE FUNCTION ${F}_use_z AS h -> arrayMap(z -> arraySum(arrayMap(h, [z])), [3]);
    CREATE FUNCTION ${F}_use_y AS h -> arrayMap(y -> arraySum(arrayMap(h, [y])), [3]);
    CREATE FUNCTION ${F}_use_plus AS (h, w) -> arrayMap(x -> arraySum(arrayMap(h, [x])) + w, [3]);
    CREATE FUNCTION ${F}_pass AS (h, y) -> arrayMap(x -> arraySum(${F}_use(h)) + y, [5]);
    CREATE FUNCTION ${F}_pass_z AS (h, y) -> arrayMap(x -> arraySum(${F}_use_z(h)) + y, [5]);
    CREATE FUNCTION ${F}_pass_plus AS (h, y) -> arrayMap(x -> arraySum(${F}_use_plus(h, y)) + y, [5]);
    CREATE FUNCTION ${F}_last AS h -> arrayMap(x -> arraySum(arrayMap(h, [x])), [7]);
    CREATE FUNCTION ${F}_middle AS h -> arrayMap(z -> arraySum(${F}_last(h)), [3]);
    CREATE FUNCTION ${F}_pass_twice AS (h, y) -> arrayMap(x -> arraySum(${F}_middle(h)) + y, [5]);
    CREATE FUNCTION ${F}_written AS y -> arrayMap(x -> arraySum(${F}_use(a -> a + x)) + y, [5]);
    CREATE FUNCTION ${F}_written_z AS y -> arrayMap(x -> arraySum(${F}_use_z(a -> a + x)) + y, [5]);
    CREATE FUNCTION ${F}_parameter AS y -> arraySum(${F}_use(a -> a + y));
    CREATE FUNCTION ${F}_parameter_y AS y -> arraySum(${F}_use_y(a -> a + y));
    CREATE FUNCTION ${F}_again AS () -> arraySum(${F}_use(a -> arraySum(${F}_use(b -> b + a))));
    CREATE FUNCTION ${F}_inc AS v -> v + 1;
    CREATE FUNCTION ${F}_name AS (x, w) -> ${F}_inc(w);
    CREATE FUNCTION ${F}_apply AS (g, arr) -> arrayMap(g, arr);
    CREATE FUNCTION ${F}_name_of_lambda AS (h, w) -> ${F}_apply(w, [1]);
    CREATE FUNCTION ${F}_adder AS n -> (a -> a + n);
    CREATE FUNCTION ${F}_returned AS (w, x) -> arrayMap(z -> arraySum(${F}_apply(${F}_adder(w), [z])), [1, 2]);
    CREATE FUNCTION ${F}_free AS v -> v + x_1;
    CREATE FUNCTION ${F}_calls_free AS y -> ${F}_use_plus(a -> ${F}_free(a), y);
    CREATE FUNCTION ${F}_use_x_1 AS h -> arrayMap(x_1 -> arraySum(arrayMap(h, [x_1])), [3]);
    CREATE FUNCTION ${F}_use_plus_5 AS (h, w) -> arrayMap(x -> arraySum(arrayMap(h, [x])) + w, [5]);
    CREATE FUNCTION ${F}_calls_use_x_1 AS y -> ${F}_use_plus_5(a -> arraySum(${F}_use_x_1(b -> b + x)), y);
"

function check_query()
{
    local name=$1
    local query=$2

    echo "--- ${name}"
    $CLICKHOUSE_CLIENT --query "
        ${query};
        CREATE VIEW v_${name} AS ${query};
        SELECT * FROM v_${name};
        SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_${name}';
        CREATE TABLE t_${name} ENGINE = Memory AS ${query};
        SELECT * FROM t_${name};
    "
}

function check()
{
    check_query "$1" "SELECT ${F}_$2 AS r FROM (SELECT 10 AS x, 100 AS y, 1000 AS z)"
}

# Only what is stored, for a query that the analyzer does not run as it is written.
function check_view()
{
    local name=$1
    local query=$2

    echo "--- ${name}"
    $CLICKHOUSE_CLIENT --query "
        CREATE VIEW v_${name} AS ${query};
        SELECT * FROM v_${name};
        SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_${name}';
    "
}

# The lambda is passed on to a function that uses it inside a lambda with an argument `x`, and the place where
# it is passed on is inside a lambda with an argument `x` too, which is renamed because of the other argument of
# the call. The name `x` of the lambda that is passed is the argument of the lambda of the function that uses it.
check pass 'pass(a -> a + x, x)'

# The function that uses the lambda has no argument `x` around that place, so the name is the argument of
# the lambda around the place where the lambda is passed on, and it follows the new name of that argument.
check pass_z 'pass_z(a -> a + x, x)'

# The argument of the lambda of the function that uses the lambda is renamed as well.
check pass_plus 'pass_plus(a -> a + x, x)'

# The lambda is passed on twice.
check pass_twice 'pass_twice(a -> a + x, x)'

# The same for a lambda that is written in the body of a function and is an argument of another function.
check written 'written(x)'
check written_z 'written_z(x)'

# A lambda that is written in the body uses a parameter. The argument of the call for this parameter is put
# inside a lambda of the other function, and a name in it must not become the argument of that lambda.
check parameter 'parameter(x)'

# The name of the parameter is the name of the argument of a lambda of the other function around the place
# where the lambda is used: it is that argument.
check parameter_y 'parameter_y(x)'

# A lambda that is written in the body calls the function that it is an argument of. It is not a recursion,
# and the body of the function is put twice. The query that calls the function is not here: the analyzer
# takes it for a recursion (https://github.com/ClickHouse/ClickHouse/issues/137301).
check_view again "SELECT ${F}_again() AS r"

# What an argument is, is what is written. The argument of the other function is a parameter whose argument is
# a column, and the column has the name of another parameter, whose argument is a lambda: it is the column.
check name 'name(a -> a + 1, x)'

# The same with a name of a lambda of the query: it is that lambda, and not the argument for the parameter `h`.
check_query name_of_lambda "WITH (a -> a * 10) AS h SELECT ${F}_name_of_lambda(a -> a + 1, h) AS r"

# The argument of the other function is a call of a SQL function that makes a lambda. The parameter is replaced
# in the argument of that call, and the names of the lambda that is made are not replaced once more: `x` in it is
# the column, and not the second parameter. The analyzer does not run a function that returns a lambda.
check_view returned "SELECT ${F}_returned(x, 5) AS r FROM (SELECT 10 AS x, 100 AS y, 1000 AS z)"

# The body of a SQL function that is called in a lambda as an argument is put where the lambda is used, inside
# a lambda whose argument gets a new name. The new name is not a name of that body: not a free name of it,
check_query calls_free "SELECT ${F}_calls_free(x) AS r FROM (SELECT 10 AS x, 1000 AS x_1)"

# and not an argument of a lambda in it.
check calls_use_x_1 'calls_use_x_1(x)'

$CLICKHOUSE_CLIENT --query "
    DROP FUNCTION ${F}_use;
    DROP FUNCTION ${F}_use_z;
    DROP FUNCTION ${F}_use_y;
    DROP FUNCTION ${F}_use_plus;
    DROP FUNCTION ${F}_pass;
    DROP FUNCTION ${F}_pass_z;
    DROP FUNCTION ${F}_pass_plus;
    DROP FUNCTION ${F}_last;
    DROP FUNCTION ${F}_middle;
    DROP FUNCTION ${F}_pass_twice;
    DROP FUNCTION ${F}_written;
    DROP FUNCTION ${F}_written_z;
    DROP FUNCTION ${F}_parameter;
    DROP FUNCTION ${F}_parameter_y;
    DROP FUNCTION ${F}_again;
    DROP FUNCTION ${F}_inc;
    DROP FUNCTION ${F}_name;
    DROP FUNCTION ${F}_apply;
    DROP FUNCTION ${F}_name_of_lambda;
    DROP FUNCTION ${F}_adder;
    DROP FUNCTION ${F}_returned;
    DROP FUNCTION ${F}_free;
    DROP FUNCTION ${F}_calls_free;
    DROP FUNCTION ${F}_use_x_1;
    DROP FUNCTION ${F}_use_plus_5;
    DROP FUNCTION ${F}_calls_use_x_1;
"
