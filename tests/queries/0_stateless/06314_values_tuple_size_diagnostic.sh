#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Keep the diagnostic independent of the client and server exception context.
function check_tuple_size()
{
    ${CLICKHOUSE_CLIENT} --async_insert=0 --input_format_null_as_default=1 "${@:2}" --query "$1" 2>&1 |
        grep -F 'Code: 53.' | grep -oE 'Bad size of tuple in IN or VALUES section\. Expected size: [0-9]+, actual size: [0-9]+' | head -n 1
}

check_tuple_size "INSERT INTO FUNCTION null('v Tuple(UInt8, UInt8)') VALUES ((1, 2, 3))"
check_tuple_size "INSERT INTO FUNCTION null('v Tuple(UInt8, UInt8, UInt8, UInt8)') VALUES ((1, 2))"

# The other element does not fit its type, which makes the whole array or map NULL: the wrong size must still be reported,
# not replaced with an empty value.
check_tuple_size "INSERT INTO FUNCTION null('v Array(Tuple(UInt8, Tuple(UInt8, UInt8)))') VALUES ([(NULL, (1, 2, 3)), (-1, (1, 2, 3))])" \
    --input_format_values_deduce_templates_of_expressions=0
check_tuple_size "INSERT INTO FUNCTION null('v Map(String, Tuple(UInt8, Tuple(UInt8, UInt8)))') VALUES (map('a', (NULL, (1, 2, 3)), 'b', (-1, (1, 2, 3))))" \
    --input_format_values_deduce_templates_of_expressions=0

# The same for a tuple inside Nullable.
check_tuple_size "INSERT INTO FUNCTION null('v Array(Tuple(UInt8, Nullable(Tuple(UInt8, UInt8))))') VALUES ([(NULL, (1, 2, 3)), (-1, (1, 2, 3))])" \
    --input_format_values_deduce_templates_of_expressions=0
check_tuple_size "INSERT INTO FUNCTION null('v Map(String, Tuple(UInt8, Nullable(Tuple(UInt8, UInt8))))') VALUES (map('a', (NULL, (1, 2, 3)), 'b', (-1, (1, 2, 3))))" \
    --input_format_values_deduce_templates_of_expressions=0
check_tuple_size "INSERT INTO FUNCTION null('v Array(Tuple(UInt8, Array(Nullable(Tuple(UInt8, UInt8)))))') VALUES ([(NULL, [(1, 2, 3)]), (-1, [(1, 2, 3)])])" \
    --input_format_values_deduce_templates_of_expressions=0
