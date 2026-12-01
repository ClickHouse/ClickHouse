#!/usr/bin/env bash

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "${CLICKHOUSE_TMP}/executable_udf_ttl_XXXXXX")
trap 'rm -rf "$work"' EXIT

cat > "$work/identity.sh" <<'SCRIPT'
#!/usr/bin/env bash
exec cat
SCRIPT
chmod +x "$work/identity.sh"

cat > "$work/ttl_function.xml" <<'XML'
<functions>
    <function>
        <type>executable</type>
        <name>ttl_pipe_identity</name>
        <return_type>UInt64</return_type>
        <argument><type>UInt64</type></argument>
        <format>TabSeparated</format>
        <command>identity.sh</command>
        <deterministic>1</deterministic>
        <check_exit_code>1</check_exit_code>
    </function>
</functions>
XML

# The merge executes the stored `TTL GROUP BY` expression after `CREATE TABLE` has finished.
$CLICKHOUSE_LOCAL --query "
    SET default_table_engine = 'MergeTree';
    CREATE TABLE t (k UInt64, ts DateTime, v UInt64) ORDER BY k
        TTL ts + INTERVAL 1 DAY GROUP BY k SET v = ttl_pipe_identity(sum(v));
    INSERT INTO t VALUES (1, '2000-01-01', 10), (1, '2000-01-01', 20);
    OPTIMIZE TABLE t FINAL;
    SELECT k, v FROM t ORDER BY k, v;
" -- --user_scripts_path="$work" --user_defined_executable_functions_config="$work/ttl_function.xml"
