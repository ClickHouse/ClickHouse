#!/usr/bin/env bash
# Tags: no-darwin

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

{
    echo '<function><name>pipe_keys</name><type>executable_pool</type><argument><type>UInt64</type></argument>
          <return_type>String</return_type><format>TSV</format><command>pipe_udf.py</command></function>'
    shm_function shm_keys executable_pool '<shared_memory_size>4096</shared_memory_size>' shm_udf.py
} | shm_functions

# Read the process-wide counters in a fresh process for each transport.
for udf in pipe_keys shm_keys; do
    $CLICKHOUSE_LOCAL --max_threads=1 --query "
        SELECT countIf($udf(number) = concat('Key ', toString(number))) FROM numbers(100);
        SELECT event, value FROM system.events WHERE event IN ('SelectedRows', 'SelectedBytes') ORDER BY event;
    " -- --user_scripts_path="$SHM_UDF_SCRIPTS" --user_defined_executable_functions_config="$SHM_UDF_WORK/shm_function.xml" \
        > "$SHM_UDF_WORK/$udf.out"
done

head -n 1 "$SHM_UDF_WORK/pipe_keys.out"
diff -u "$SHM_UDF_WORK/pipe_keys.out" "$SHM_UDF_WORK/shm_keys.out"
