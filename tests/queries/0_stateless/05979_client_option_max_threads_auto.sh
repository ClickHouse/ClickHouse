#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A client option `max_threads=auto` reaches the server as the number of threads. It must leave the setting automatic,
# not replace it by a fixed number, while an explicit value equal to the current one is still marked as changed.
for name in max_threads max_insert_threads max_final_threads; do
    $CLICKHOUSE_CLIENT "--$name=auto" -q "SELECT '$name', startsWith(value, 'auto(') FROM system.settings WHERE name = '$name'"
done
$CLICKHOUSE_CLIENT --max_threads=4 -q "SELECT 'max_threads=4', value, changed FROM system.settings WHERE name = 'max_threads'"
$CLICKHOUSE_CLIENT --group_by_overflow_mode=throw -q "SELECT 'group_by_overflow_mode', value, changed FROM system.settings WHERE name = 'group_by_overflow_mode'"

# A fixed number equal to the automatic one is still a fixed number.
threads=$($CLICKHOUSE_CLIENT -q "SELECT extract(value, '[0-9]+') FROM system.settings WHERE name = 'max_threads'")
$CLICKHOUSE_CLIENT "--max_threads=$threads" -q "SELECT 'max_threads=N', value = '$threads', changed FROM system.settings WHERE name = 'max_threads'"
