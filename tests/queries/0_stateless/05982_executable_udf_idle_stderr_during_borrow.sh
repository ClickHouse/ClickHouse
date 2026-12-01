#!/usr/bin/env bash
set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "$CLICKHOUSE_TMP/idle-stderr.XXXXXX")
trap 'rm -rf "$work"' EXIT
printf '${0:Raw}\n' > "$work/row.format"
mkfifo "$work/next.format"

# Opening the FIFO for writing waits until the second borrow opens its row template.
# Its first check has already selected the idle PID. The diagnostic is on stderr
# before the format constructor can finish and the senders can start.
cat > "$work/worker" <<'WORKER'
#!/usr/bin/env bash
set -e
cd "$(dirname "$0")"
while read -r _; do
    echo "$$"
    if [[ -p next.format ]]; then
        {
            echo 'diagnostic from the previous call' >&2
            cp row.format replacement.format
            mv replacement.format next.format
            cat row.format
        } > next.format
    fi
done
WORKER
chmod +x "$work/worker"

cat > "$work/functions.xml" <<'XML'
<functions>
    <function>
        <type>executable_pool</type><name>worker_pid</name><command>worker</command>
        <argument><type>UInt64</type></argument><return_type>UInt64</return_type>
        <pool_size>1</pool_size><format>Template</format><stderr_reaction>throw</stderr_reaction>
    </function>
</functions>
XML

$CLICKHOUSE_LOCAL --path "$work/local" --query "
    SET format_template_rows_between_delimiter = '';
    SET format_template_row = '$work/row.format';
    CREATE TABLE first_call (pid UInt64) ENGINE = Memory;
    INSERT INTO first_call SELECT worker_pid(number) FROM numbers(1);
    SET format_template_row = '$work/next.format';
    SELECT worker_pid(number) != (SELECT pid FROM first_call) FROM numbers(1);
" -- --user_scripts_path="$work" --user_defined_executable_functions_config="$work/functions.xml"
