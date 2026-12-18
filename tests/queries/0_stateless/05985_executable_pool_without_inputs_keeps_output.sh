#!/usr/bin/env bash

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "${CLICKHOUSE_TMP}/autonomous_pool_XXXXXX")
trap 'rm -rf "$work"' EXIT
mkfifo "$work/release" "$work/published"

cat > "$work/producer.sh" <<'SCRIPT'
#!/usr/bin/env bash
cd "$(dirname "$0")" || exit 1
printf '1\n10\n'
[[ -f done ]] && exit 0
read -r _ < release || exit 1
# One write puts both future results in the pipe. Closing stdout leaves them readable.
printf '1\n20\n1\n30\n'
exec >&-
touch done
echo ready > published
SCRIPT

cat > "$work/publish.sh" <<'SCRIPT'
#!/usr/bin/env bash
cd "$(dirname "$0")" || exit 1
echo go > release
read -r _ < published || exit 1
echo ready
SCRIPT

chmod +x "$work/producer.sh" "$work/publish.sh"
$CLICKHOUSE_LOCAL --query "
    CREATE TABLE feed (v UInt32) ENGINE = ExecutablePool('producer.sh', TSV)
        SETTINGS pool_size = 1, check_exit_code = 1;
    SELECT v FROM feed;
    SELECT * FROM executable('publish.sh', TSV, 'status String');
    SELECT v FROM feed;
    SELECT v FROM feed;
" -- --user_scripts_path="$work"
