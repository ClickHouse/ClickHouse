#!/usr/bin/env bash

# The parser checks `max_ast_depth` before the calls of SQL functions are replaced with the bodies of the functions.
# The replacement makes the query deeper, so the depth must be checked after it as well.
# Otherwise a query stores a definition deeper than the limit of the parser, and the definition does not load.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"

# The function with the number `i` nests 2^i calls of `sin`.
# The chains that must work are short: under TSan a query can use only 5% of the stack.
{
    echo "CREATE FUNCTION ${F}_0 AS x -> sin(x);"
    for i in {1..5}
    do
        echo "CREATE FUNCTION ${F}_${i} AS x -> ${F}_$((i - 1))(${F}_$((i - 1))(x));"
    done
} | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT -m -q "
    SET max_ast_depth = 50;

    SELECT 'a query that stores an expression';
    CREATE VIEW v_deep AS SELECT ${F}_5(number) AS r FROM numbers(1); -- { serverError TOO_DEEP_AST }
    CREATE TABLE t_deep (x Float64, y Float64 DEFAULT ${F}_5(x)) ENGINE = Memory; -- { serverError TOO_DEEP_AST }

    CREATE TABLE t (x Float64, y Float64) ENGINE = MergeTree ORDER BY x;
    ALTER TABLE t MODIFY COLUMN y Float64 DEFAULT ${F}_5(x); -- { serverError TOO_DEEP_AST }
    ALTER TABLE t UPDATE y = ${F}_5(x) WHERE 1; -- { serverError TOO_DEEP_AST }
    DELETE FROM t WHERE ${F}_5(x) > 0; -- { serverError TOO_DEEP_AST }

    SELECT 'a chain within the limit';
    CREATE VIEW v AS SELECT ${F}_3(number) AS r FROM numbers(1);
    SELECT r FROM v;
    ALTER TABLE t MODIFY COLUMN y Float64 DEFAULT ${F}_3(x);
    INSERT INTO t (x) VALUES (0);
    SELECT y, ${F}_3(x), ${F}_3(0) FROM t;

    SELECT 'no limit of the depth';
    SET max_ast_depth = 0;
    CREATE VIEW v_unlimited AS SELECT ${F}_5(number) AS r FROM numbers(1);
    SELECT r FROM v_unlimited;
"

{
    for i in {0..5}
    do
        echo "DROP FUNCTION ${F}_${i};"
    done
} | $CLICKHOUSE_CLIENT
