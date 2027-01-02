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

cat > "${WORK_DIR}/close_input.sh" <<'EOF'
#!/bin/sh
exec 0</dev/null
yes 1 | head -n 3000000
EOF

# Replies with one row before it reads the input.
cat > "${WORK_DIR}/reply_first.sh" <<'EOF'
#!/bin/sh
echo warning >&2
echo 1
echo 1
sleep 0.5
exec cat > /dev/null
EOF
chmod +x "${WORK_DIR}/cat.sh" "${WORK_DIR}/close_input.sh" "${WORK_DIR}/reply_first.sh"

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
SELECT count() FROM executable('cat.sh', 'TSV', 'x UInt64', (SELECT number + throwIf(number = 200000) FROM numbers(300000)), SETTINGS command_read_timeout = 60000, command_write_timeout = 60000); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The command does not read the second input, so sending it fails too, but later.
SELECT count() FROM executable('cat.sh', 'TSV', 'x UInt64', (SELECT throwIf(sleepEachRow(0.3) = 0) FROM numbers(1)), (SELECT number FROM numbers(1000000)), SETTINGS command_read_timeout = 60000, command_write_timeout = 60000); -- { serverError FUNCTION_THROW_IF_VALUE_IS_NON_ZERO }

-- The query fails while a thread still parses the output of the command.
SELECT count() FROM executable('close_input.sh', 'TSV', 'x UInt64', (SELECT number FROM numbers(1000000)), SETTINGS command_read_timeout = 60000, command_write_timeout = 60000) SETTINGS max_parsing_threads = 4; -- { serverError CANNOT_WRITE_TO_FILE_DESCRIPTOR }

-- An enum value without a name: the cast succeeds, writing it as text fails.
SET check_conversion_from_numbers_to_enum = 0, output_format_json_validate_utf8 = 1;

-- The format fails in the middle of a block, and it still holds a part of the block when it is destroyed.
SELECT count() FROM executable('cat.sh', 'JSONEachRow', 'x String, e String', (SELECT toString(number) AS x, CAST(toInt8(number + 1) AS Enum8('a' = 1)) AS e FROM numbers(2)), SETTINGS command_read_timeout = 60000); -- { serverError UNKNOWN_ELEMENT_OF_ENUM }

-- A pooled command does not wait for the read timeout either, and the pool stays usable.
SELECT echo_pool(CAST(toInt8(number + 1) AS Enum8('a' = 1))) FROM numbers(2); -- { serverError UDF_EXECUTION_FAILED }
SELECT echo_pool(CAST('a' AS Enum8('a' = 1)));

-- The reply is complete when the input fails, but the command must not be reused: its input is closed.
CREATE TABLE t_pool (x UInt64) ENGINE = ExecutablePool('reply_first.sh', 'TSV', (SELECT CAST(toInt8(1 + (number = 299999)) AS Enum8('a' = 1)) AS e, number FROM numbers(300000)))
SETTINGS pool_size = 1, stderr_reaction = 'throw', command_read_timeout = 60000, command_write_timeout = 60000;
SELECT count() FROM t_pool; -- { serverError UNSUPPORTED_METHOD, UNKNOWN_ELEMENT_OF_ENUM }
SELECT count() FROM t_pool; -- { serverError UNSUPPORTED_METHOD, UNKNOWN_ELEMENT_OF_ENUM }
EOF

$CLICKHOUSE_LOCAL --config-file="${WORK_DIR}/config.xml" --queries-file="${WORK_DIR}/queries.sql" < /dev/null
