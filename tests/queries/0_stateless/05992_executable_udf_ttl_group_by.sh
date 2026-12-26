#!/usr/bin/env bash
# Tags: no-darwin

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./shm_udf_scripts/common.sh
. "$CUR_DIR"/shm_udf_scripts/common.sh

shm_functions <<'XML'
    <function>
        <type>executable_pool</type>
        <name>ttl_shm_identity</name>
        <return_type>UInt64</return_type>
        <argument><type>UInt64</type></argument>
        <format>TabSeparated</format>
        <command>shm_udf.py --echo</command>
        <use_shared_memory>1</use_shared_memory>
        <shared_memory_size>4096</shared_memory_size>
        <deterministic>1</deterministic>
    </function>
XML

# The merge executes the stored `TTL GROUP BY` expression after `CREATE TABLE` has finished.
$CLICKHOUSE_LOCAL --query "
    SET default_table_engine = 'MergeTree';
    CREATE TABLE t (k UInt64, ts DateTime, v UInt64) ORDER BY k
        TTL ts + INTERVAL 1 DAY GROUP BY k SET v = ttl_shm_identity(sum(v));
    INSERT INTO t VALUES (1, '2000-01-01', 10), (1, '2000-01-01', 20);
    OPTIMIZE TABLE t FINAL;
    SELECT k, v FROM t ORDER BY k, v;
" -- --user_scripts_path="$SHM_UDF_SCRIPTS" --user_defined_executable_functions_config="$SHM_UDF_WORK/shm_function.xml"
