#!/usr/bin/env bash
# A process of an executable_pool that wrote more than its reply must not be reused:
# the next call would read the rest as its own result. A line feed after the reply is not such a rest,
# and neither is the next result of a process that writes results without any input.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/exec_pool_extra_output_XXXXXX")
trap 'rm -rf "${WORK_DIR}"' EXIT

# Replies with the number of the request in this process.
# The first process writes the rest of its first reply after sync.sh has started, so after the reply was read.
cat > "${WORK_DIR}/worker.sh" <<'SCRIPT'
#!/usr/bin/env bash
state="$(dirname "$0")/$1"
request=0
while IFS= read -r _; do
    request=$((request + 1))
    printf '{"result": %s}' "${request}"
    if [[ ! -e "${state}.written" ]]; then
        until [[ -e "${state}.read" ]]; do sleep 0.01; done
        if [[ "$1" == extra_row ]]; then
            printf '\n{"result": 999}'
        fi
        printf '\n'
        touch "${state}.written"
    else
        printf '\n'
    fi
done
SCRIPT

# Writes two results without being asked, each after its number of rows, the second one after the first was read.
cat > "${WORK_DIR}/stream.sh" <<'SCRIPT'
#!/usr/bin/env bash
state="$(dirname "$0")/no_input"
printf '1\n1\n'
until [[ -e "${state}.read" ]]; do sleep 0.01; done
printf '1\n2\n'
touch "${state}.written"
read -r _
SCRIPT

cat > "${WORK_DIR}/sync.sh" <<'SCRIPT'
#!/usr/bin/env bash
state="$(dirname "$0")/$1"
touch "${state}.read"
until [[ -e "${state}.written" ]]; do sleep 0.01; done
SCRIPT
chmod +x "${WORK_DIR}"/*.sh

cat > "${WORK_DIR}/config.xml" <<EOF
<clickhouse>
    <user_scripts_path>${WORK_DIR}/</user_scripts_path>
    <user_defined_executable_functions_config>${WORK_DIR}/*_function.xml</user_defined_executable_functions_config>
</clickhouse>
EOF

for name in extra_row line_feed; do
    cat > "${WORK_DIR}/${name}_function.xml" <<EOF
<functions>
    <function>
        <type>executable_pool</type>
        <name>${name}</name>
        <return_type>UInt64</return_type>
        <argument><type>UInt64</type></argument>
        <format>JSONEachRow</format>
        <command>worker.sh ${name}</command>
        <pool_size>1</pool_size>
        <command_read_timeout>60000</command_read_timeout>
    </function>
</functions>
EOF

    $CLICKHOUSE_LOCAL --config-file="${WORK_DIR}/config.xml" --query "
SELECT '${name}', 'call 1', ${name}(1);
SELECT * FROM executable('sync.sh ${name}', 'TSV', 'x UInt8', SETTINGS command_read_timeout = 60000);
SELECT '${name}', 'call 2', ${name}(2);
SELECT '${name}', 'call 3', ${name}(3);
" < /dev/null
done

$CLICKHOUSE_LOCAL --config-file="${WORK_DIR}/config.xml" --query "
CREATE TABLE no_input (x UInt64) ENGINE = ExecutablePool('stream.sh', 'TSV') SETTINGS pool_size = 1, command_read_timeout = 60000;
SELECT 'no_input', 'read 1', x FROM no_input;
SELECT * FROM executable('sync.sh no_input', 'TSV', 'x UInt8', SETTINGS command_read_timeout = 60000);
SELECT 'no_input', 'read 2', x FROM no_input;
" < /dev/null
