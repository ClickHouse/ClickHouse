#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The names of SQL UDFs are global, so the name of the function contains the name of the database of the test.
FUNCTION_NAME="f_06210_${CLICKHOUSE_DATABASE}"

# The scalar subqueries of the SQL UDFs in the sharding key of `remote` are executed before an `if` with a constant
# condition is folded, as `TreeRewriter` did: the analyzer rejects the condition of type `Nullable(Int8)`.
$CLICKHOUSE_CLIENT --multiquery "
DROP FUNCTION IF EXISTS ${FUNCTION_NAME};
CREATE FUNCTION ${FUNCTION_NAME} AS x -> if(toInt8((SELECT 1)), x, x + 1);
SELECT * FROM remote('127.0.0.1', numbers(1), ${FUNCTION_NAME}(number));
DROP FUNCTION ${FUNCTION_NAME};
"
