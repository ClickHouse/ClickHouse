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
"

function check()
{
    local name=$1
    local call=$2

    echo "--- ${name}"
    $CLICKHOUSE_CLIENT --query "
        SELECT ${F}_${call} AS r FROM (SELECT 10 AS x, 100 AS y, 1000 AS z);
        CREATE VIEW v_${name} AS SELECT ${F}_${call} AS r FROM (SELECT 10 AS x, 100 AS y, 1000 AS z);
        SELECT * FROM v_${name};
        SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_${name}';
        CREATE TABLE t_${name} ENGINE = Memory AS SELECT ${F}_${call} AS r FROM (SELECT 10 AS x, 100 AS y, 1000 AS z);
        SELECT * FROM t_${name};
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
# takes it for a recursion.
echo "--- again"
$CLICKHOUSE_CLIENT --query "
    CREATE VIEW v_again AS SELECT ${F}_again() AS r;
    SELECT * FROM v_again;
    SELECT as_select FROM system.tables WHERE database = currentDatabase() AND name = 'v_again';
"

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
"
