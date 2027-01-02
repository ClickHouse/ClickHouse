#!/usr/bin/env bash

# A lambda function passed to a function that is not builtin is resolved where that function calls it, so its free names
# refer to the parameters and the aliases of the called function. The lambda form of `einsum` rejects an element of a tensor
# that would use another binding after it is moved to the arguments of `einsum`, instead of returning a wrong result.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

INVOKE="${CLICKHOUSE_DATABASE}_einsum_invoke"

# The called function binds the tensor, the index or a fixed subscript.
$CLICKHOUSE_CLIENT -q "WITH (fn, a) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> a[i], [100, 200])) FROM (SELECT [1, 2] AS a, [10, 20] AS b)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "WITH (fn, a) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> a[i], [100, 200]), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b)"
$CLICKHOUSE_CLIENT -q "WITH (fn, i) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> a[i], 1)) FROM (SELECT [1, 2] AS a, [10, 20] AS b)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "WITH (fn, k) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> m[k][i], 2)) FROM (SELECT [[1, 2], [3, 4]] AS m, [10, 20] AS b, 1 AS k)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "WITH (fn, k) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> m[k][i], 2), [1, 2]) FROM (SELECT [[1, 2], [3, 4]] AS m, [10, 20] AS b, 1 AS k)"

# Transitively: the called function passes the lambda function to another one.
$CLICKHOUSE_CLIENT -q "WITH (fn, y) -> fn(y) AS inner, (fn, z) -> inner(fn, 0) + 0 * z AS invoke SELECT einsum(i -> b[i] + invoke(x -> y[i], 0)) FROM (SELECT [1, 2] AS y, [10, 20] AS b)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

# Without shadowing, the result agrees with `arrayMap`.
$CLICKHOUSE_CLIENT -q "WITH (fn, c) -> fn(0) AS invoke SELECT einsum(i -> b[i] + invoke(x -> a[i], [100, 200])) FROM (SELECT [1, 2] AS a, [10, 20] AS b)"
$CLICKHOUSE_CLIENT -q "WITH (fn, c) -> fn(0) AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> a[i], [100, 200]), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b)"
# An argument that is not a lambda function is calculated where the function is called.
$CLICKHOUSE_CLIENT -q "WITH (fn, a) -> fn(0) + a AS invoke SELECT einsum(i -> b[i] + invoke(x -> 1, a[i])) FROM (SELECT [1, 2] AS a, [10, 20] AS b)"
$CLICKHOUSE_CLIENT -q "WITH (fn, a) -> fn(0) + a AS invoke SELECT arrayMap(i -> b[i] + invoke(x -> 1, a[i]), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b)"

# A SQL user defined function.
$CLICKHOUSE_CLIENT -q "CREATE FUNCTION ${INVOKE} AS (fn, a) -> fn(0)"
$CLICKHOUSE_CLIENT -q "SELECT einsum(i -> b[i] + ${INVOKE}(x -> a[i], [100, 200])) FROM (SELECT [1, 2] AS a, [10, 20] AS b)" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'
$CLICKHOUSE_CLIENT -q "SELECT arrayMap(i -> b[i] + ${INVOKE}(x -> a[i], [100, 200]), [1, 2]) FROM (SELECT [1, 2] AS a, [10, 20] AS b)"
$CLICKHOUSE_CLIENT -q "DROP FUNCTION ${INVOKE}"
