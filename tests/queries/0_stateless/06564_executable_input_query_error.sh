#!/usr/bin/env bash
# When the input of an executable source fails, the query fails at once with the error of the input.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/exec_input_error_XXXXXX")
trap 'rm -rf "${WORK_DIR}"' EXIT

cat > "${WORK_DIR}/cat.sh" <<'EOF'
#!/bin/sh
exec cat
EOF

cat > "${WORK_DIR}/late.sh" <<'EOF'
#!/bin/sh
cat
sleep 1
EOF
chmod +x "${WORK_DIR}/cat.sh" "${WORK_DIR}/late.sh"

cat > "${WORK_DIR}/config.xml" <<EOF
<clickhouse>
    <user_scripts_path>${WORK_DIR}/</user_scripts_path>
    <user_defined_executable_functions_config>${WORK_DIR}/functions.xml</user_defined_executable_functions_config>
</clickhouse>
EOF

cat > "${WORK_DIR}/functions.xml" <<'EOF'
<functions>
    <function>
        <type>executable_pool</type>
        <name>echo_pool</name>
        <return_type>String</return_type>
        <argument><type>Enum8('a' = 1)</type></argument>
        <format>TabSeparated</format>
        <command>cat.sh</command>
        <pool_size>1</pool_size>
        <command_read_timeout>60000</command_read_timeout>
    </function>
</functions>
EOF

cat > "${WORK_DIR}/queries.sql" <<'EOF'
SELECT count() FROM executable('cat.sh', 'TSV', 'x UInt64', (SELECT number + throwIf(number = 200000) FROM numbers(300000)), SETTINGS command_read_timeout = 60000); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The command does not read the second input, so sending it fails too, but later.
SELECT count() FROM executable('late.sh', 'TSV', 'x UInt64', (SELECT throwIf(sleepEachRow(0.3) = 0) FROM numbers(1)), (SELECT number FROM numbers(1000000)), SETTINGS command_read_timeout = 60000); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- An enum value without a name: the cast succeeds, writing it as text fails.
SET check_conversion_from_numbers_to_enum = 0, output_format_json_validate_utf8 = 1;

-- The format fails in the middle of a block, and it still holds a part of the block when it is destroyed.
SELECT count() FROM executable('cat.sh', 'JSONEachRow', 'x String, e String', (SELECT toString(number) AS x, CAST(toInt8(number + 1) AS Enum8('a' = 1)) AS e FROM numbers(2)), SETTINGS command_read_timeout = 60000); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }

-- The only worker of the pool is replaced after a failure.
SELECT echo_pool(CAST(toInt8(number + 1) AS Enum8('a' = 1))) FROM numbers(2); -- { serverError UDF_EXECUTION_FAILED }
SELECT echo_pool(CAST('a' AS Enum8('a' = 1)));
EOF

$CLICKHOUSE_LOCAL --config-file="${WORK_DIR}/config.xml" --queries-file="${WORK_DIR}/queries.sql" < /dev/null
