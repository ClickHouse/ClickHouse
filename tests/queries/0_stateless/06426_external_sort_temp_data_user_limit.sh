#!/usr/bin/env bash
# Tags: no-replicated-database
# `max_temporary_data_on_disk_size_for_user` set in the settings of a user must be enforced on external sort spill:
# the scope of the user was created with the settings of the global context and ignored the settings of the user.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

user="user_06426_${CLICKHOUSE_DATABASE}"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user"
$CLICKHOUSE_CLIENT -q "CREATE USER $user IDENTIFIED WITH no_password SETTINGS max_temporary_data_on_disk_size_for_user = 65536"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.numbers TO $user"
$CLICKHOUSE_CLIENT -q "GRANT CREATE TEMPORARY TABLE ON *.* TO $user"

query="SELECT toString(cityHash64(number)) AS s FROM numbers(200000) ORDER BY s FORMAT Null
SETTINGS max_bytes_before_external_sort = 1000000, max_bytes_ratio_before_external_sort = 0, max_threads = 1,
    max_temporary_data_on_disk_size_for_query = 0, temporary_files_codec = 'NONE'"

echo "user limit from the user settings"
$CLICKHOUSE_CLIENT --user "$user" -q "$query" 2>&1 | grep -o -m1 'TOO_MANY_ROWS_OR_BYTES'

echo "no user limit"
$CLICKHOUSE_CLIENT --user "$user" -q "$query, max_temporary_data_on_disk_size_for_user = 0" && echo OK

echo "user limit again"
$CLICKHOUSE_CLIENT --user "$user" -q "$query" 2>&1 | grep -o -m1 'TOO_MANY_ROWS_OR_BYTES'

$CLICKHOUSE_CLIENT -q "DROP USER $user"
