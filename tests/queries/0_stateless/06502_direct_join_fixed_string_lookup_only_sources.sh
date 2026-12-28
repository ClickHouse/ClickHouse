#!/usr/bin/env bash
# Tags: no-msan
# Tag no-msan: the executable sources use `vfork`, which does not work with Memory Sanitizer

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each source answers only for the keys that it is given, so the JOIN has to look them up.
# shellcheck disable=SC2016
COMMAND='while read key; do printf "$key\tKey $key\n"; done'
# The request body completes the query. With the posted key `('1')` it ends in the function call `length ('1')`.
# Without a key it ends in the column `length`, which is 0.
URL="${CLICKHOUSE_URL}&default_format=Values&query=SELECT+%271%27,%27Key+1%27+FROM+(SELECT+0+AS+length)+WHERE+length"

$CLICKHOUSE_LOCAL -q "
CREATE DICTIONARY d_executable (input String, result String DEFAULT '') PRIMARY KEY input
SOURCE(EXECUTABLE(command '$COMMAND' format 'TabSeparated' execute_direct 0)) LAYOUT(COMPLEX_KEY_DIRECT());

CREATE DICTIONARY d_executable_pool (input String, result String DEFAULT '') PRIMARY KEY input
SOURCE(EXECUTABLE_POOL(command '$COMMAND' format 'TabSeparated' execute_direct 0)) LAYOUT(COMPLEX_KEY_DIRECT());

CREATE DICTIONARY d_http (input String, result String DEFAULT '') PRIMARY KEY input
SOURCE(HTTP(url '$URL' format 'Values')) LAYOUT(COMPLEX_KEY_DIRECT());

SELECT 'executable', result FROM (SELECT toFixedString('1', 4) AS k) AS l INNER JOIN d_executable AS r ON l.k = r.input;
SELECT 'executable_pool', result FROM (SELECT toFixedString('1', 4) AS k) AS l INNER JOIN d_executable_pool AS r ON l.k = r.input;
SELECT 'http', result FROM (SELECT toFixedString('1', 4) AS k) AS l INNER JOIN d_http AS r ON l.k = r.input;
"
