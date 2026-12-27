#!/usr/bin/env bash

# A query that stores an expression replaces a call of a SQL function with a copy of the body of the function.
# A chain of functions, each calling the previous one twice, doubles the expression with each function.
# The replacement must stop at `max_expanded_ast_elements` instead of exhausting the memory.
# The chains are short, and the limit is low, so that a server without the bound still finishes them.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The functions are global, so their names contain the name of the database of the test.
F="f_${CLICKHOUSE_DATABASE}"

{
    echo "CREATE FUNCTION ${F}_0 AS x -> x + 1;"
    echo "CREATE FUNCTION ${F}_ignore AS x -> 1;"
    echo "CREATE FUNCTION ${F}_ignore_0 AS x -> ${F}_ignore(x + x);"
    echo "CREATE FUNCTION ${F}_alias_0 AS x -> (x + 1 AS a) + a;"
    for i in {1..12}
    do
        echo "CREATE FUNCTION ${F}_${i} AS x -> ${F}_$((i - 1))(x) + ${F}_$((i - 1))(x);"
        echo "CREATE FUNCTION ${F}_ignore_${i} AS x -> ${F}_ignore(${F}_ignore_$((i - 1))(x) + ${F}_ignore_$((i - 1))(x));"
        echo "CREATE FUNCTION ${F}_alias_${i} AS x -> (${F}_alias_$((i - 1))(x) AS a) + a;"
    done
    echo "CREATE FUNCTION ${F}_twice AS x -> x + x;"
    # The aliased expression has about 100 elements, and the alias is used 200 times.
    echo "CREATE FUNCTION ${F}_alias_many AS x -> least(greatest(x$(printf ', %d' {1..100})) AS a$(printf ', a%.0s' {1..200}));"
} | $CLICKHOUSE_CLIENT

nested_twice=1
for _ in {1..14}
do
    nested_twice="${F}_twice(${nested_twice})"
done

$CLICKHOUSE_CLIENT --query "
    SET max_expanded_ast_elements = 10000;

    CREATE TABLE t (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a;
    INSERT INTO t VALUES (1, 0);

    SELECT 'the body is copied twice';
    CREATE VIEW v AS SELECT ${F}_12(1) AS y; -- { serverError TOO_BIG_AST }
    CREATE TABLE t_default (a UInt64, b UInt64 DEFAULT ${F}_12(a)) ENGINE = MergeTree ORDER BY a; -- { serverError TOO_BIG_AST }
    ALTER TABLE t MODIFY COLUMN b DEFAULT ${F}_12(a); -- { serverError TOO_BIG_AST }
    ALTER TABLE t UPDATE b = ${F}_12(a) WHERE 1; -- { serverError TOO_BIG_AST }
    DELETE FROM t WHERE ${F}_12(a) = 0; -- { serverError TOO_BIG_AST }

    SELECT 'the argument is copied twice';
    CREATE VIEW v AS SELECT ${nested_twice} AS y; -- { serverError TOO_BIG_AST }

    -- The expression stays small, but the number of the replaced calls doubles with each function.
    SELECT 'the copies are dropped';
    CREATE VIEW v AS SELECT ${F}_ignore_12(1) AS y; -- { serverError TOO_BIG_AST }

    -- The normalization of the body puts a copy of the aliased expression instead of the alias.
    SELECT 'the aliased expression is copied';
    SET skip_redundant_aliases_in_udf = 1;
    CREATE VIEW v AS SELECT ${F}_alias_12(1) AS y; -- { serverError TOO_BIG_AST }
    CREATE VIEW v AS SELECT ${F}_alias_many(1) AS y; -- { serverError TOO_BIG_AST }
    CREATE VIEW v_alias AS SELECT ${F}_alias_4(1) AS y;
    SELECT * FROM v_alias;
    SET skip_redundant_aliases_in_udf = 0;

    SELECT 'short chains';
    CREATE VIEW v_body AS SELECT ${F}_5(1) AS y;
    CREATE VIEW v_argument AS SELECT ${F}_twice(${F}_twice(${F}_twice(1))) AS y;
    CREATE VIEW v_dropped AS SELECT ${F}_ignore_5(1) AS y;
    SELECT * FROM v_body;
    SELECT * FROM v_argument;
    SELECT * FROM v_dropped;
    ALTER TABLE t UPDATE b = ${F}_5(a) WHERE 1 SETTINGS mutations_sync = 2;
    SELECT * FROM t;

    SELECT 'a lower limit';
    SET max_expanded_ast_elements = 100;
    CREATE VIEW v AS SELECT ${F}_5(1) AS y; -- { serverError TOO_BIG_AST }
"

{
    for i in {0..12}
    do
        echo "DROP FUNCTION ${F}_${i};"
        echo "DROP FUNCTION ${F}_ignore_${i};"
        echo "DROP FUNCTION ${F}_alias_${i};"
    done
    echo "DROP FUNCTION ${F}_ignore;"
    echo "DROP FUNCTION ${F}_twice;"
    echo "DROP FUNCTION ${F}_alias_many;"
} | $CLICKHOUSE_CLIENT
