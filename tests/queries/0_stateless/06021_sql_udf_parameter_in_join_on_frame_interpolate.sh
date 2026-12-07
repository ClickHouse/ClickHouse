#!/usr/bin/env bash

# `CREATE VIEW` and `CREATE TABLE ... AS SELECT` replace the call of a SQL function with its body, and
# the parameters of the function with the arguments of the call. A parameter, or a call of another SQL function,
# can be the whole condition of a `JOIN`, the whole offset of a window frame or the whole expression of `INTERPOLATE`
# in the body. These nodes are kept in a member of the AST class as well as among its children, and both have to
# be replaced.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT --query "
    CREATE FUNCTION ${F}_eq AS (a, b) -> a = b;
    CREATE FUNCTION ${F}_join_call AS x -> (SELECT sum(l.number) FROM numbers(3) AS l JOIN numbers(3) AS r ON ${F}_eq(l.number + x, r.number + x));
    CREATE FUNCTION ${F}_join_parameter AS x -> (SELECT count() FROM numbers(3) AS l JOIN numbers(3) AS r ON x);
    CREATE FUNCTION ${F}_frame AS x -> (SELECT sum(number) OVER (ORDER BY number ROWS BETWEEN x PRECEDING AND CURRENT ROW) FROM numbers(5) ORDER BY number DESC LIMIT 1);
    CREATE FUNCTION ${F}_interpolate AS x -> (SELECT groupArray(c) FROM (SELECT number * 2 AS n, 1 AS c FROM numbers(3) ORDER BY n WITH FILL INTERPOLATE (c AS x)));
    CREATE FUNCTION ${F}_frame_both AS (x, y) -> (SELECT sum(number) OVER (ORDER BY number ROWS BETWEEN x PRECEDING AND y FOLLOWING) FROM numbers(5) ORDER BY number LIMIT 1 OFFSET 2);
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

check join_call 'join_call(3)'
check join_parameter 'join_parameter(1)'
check frame 'frame(2)'
check frame_both 'frame_both(1, 2)'
check interpolate 'interpolate(5)'

$CLICKHOUSE_CLIENT --query "
    DROP FUNCTION ${F}_join_call;
    DROP FUNCTION ${F}_eq;
    DROP FUNCTION ${F}_join_parameter;
    DROP FUNCTION ${F}_frame;
    DROP FUNCTION ${F}_frame_both;
    DROP FUNCTION ${F}_interpolate;
"

# The view does not need the functions.
echo "--- after the functions are dropped"
$CLICKHOUSE_CLIENT --query "SELECT * FROM v_join_call"
