#!/usr/bin/env bash
# Tags: no-darwin
# Shared-memory UDFs require Linux.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

# The UTF-8 validator flushes the 18-byte row during finalization. Deferring the
# memory-limit check must not turn a single doubling into a 1 MiB allocation.
shm_functions <<'XML'
<function>
    <type>executable_pool</type><name>shm_json_echo</name><pool_size>1</pool_size>
    <return_type>String</return_type><return_name>value</return_name>
    <argument><name>value</name><type>String</type></argument><format>JSONEachRow</format>
    <use_shared_memory>1</use_shared_memory><shared_memory_size>16</shared_memory_size>
    <shared_memory_max_size>2097152</shared_memory_max_size><command>shm_udf.py --echo --answer-at-start</command>
</function>
XML

shm_local "
    SELECT shm_json_echo('hello') SETTINGS output_format_json_validate_utf8 = 1;
    SELECT size FROM shm_regions;
"
