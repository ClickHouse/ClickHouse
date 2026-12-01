#!/usr/bin/env bash

set -e

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

work=$(mktemp -d "${CLICKHOUSE_TMP}/autonomous_pool_json_XXXXXX")
trap 'rm -rf "$work"' EXIT
mkfifo "$work/release" "$work/published"

cat > "$work/producer.sh" <<'SCRIPT'
#!/usr/bin/env bash
cd "$(dirname "$0")" || exit 1
if [[ -f done ]]; then
    printf '1\n{"v":40}\n'
    read -r _ || :
    exit 0
fi

printf '1\n{"v":10}\n1\n{"v":20}\n0\n1\n{"v":30}\n'
read -r _ < release || exit 1
# Leave a separator in the pipe after the last result has been read.
printf '\n'
exec >&-
touch done
echo ready > published
SCRIPT

cat > "$work/publish.sh" <<'SCRIPT'
#!/usr/bin/env bash
cd "$(dirname "$0")" || exit 1
echo go > release
read -r ready < published || exit 1
echo "$ready"
SCRIPT
chmod +x "$work/producer.sh" "$work/publish.sh"

$CLICKHOUSE_LOCAL --query "
    CREATE TABLE feed (v UInt32) ENGINE = ExecutablePool('producer.sh', JSONEachRow)
        SETTINGS pool_size = 1, check_exit_code = 1;
    SELECT v FROM feed;
    SELECT v FROM feed;
    SELECT count() FROM feed;
    SELECT v FROM feed;
    SELECT * FROM executable('publish.sh', TSV, 'status String');
    SELECT v FROM feed;
" -- --user_scripts_path="$work"
