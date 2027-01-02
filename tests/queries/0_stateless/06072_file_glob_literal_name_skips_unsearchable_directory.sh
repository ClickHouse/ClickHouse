#!/usr/bin/env bash

# A glob skips a directory it cannot search, whether the name after the glob is literal or a pattern.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="$(cd "${CLICKHOUSE_TMP}" && pwd)/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DIR"
mkdir -p "$DIR/a/protected/sub" "$DIR/a/x" "$DIR/locked" "$DIR/readable/sub"
echo 1 > "$DIR/a/data.csv"
echo 1 > "$DIR/a/x/data.tsv"
chmod 0 "$DIR/locked" "$DIR/a/protected"
# Readable but not searchable: listing works and finds a subdirectory that cannot be entered.
ln -s ../a "$DIR/readable/link"
chmod 0444 "$DIR/readable"
trap 'chmod 0755 "$DIR/locked" "$DIR/a/protected" "$DIR/readable"; rm -rf "$DIR"' EXIT

# Root searches any directory unless it drops the capabilities that bypass file permissions.
DROP_CAPS=()
[ "$(id -u)" -eq 0 ] && DROP_CAPS=(setpriv --bounding-set=-dac_override,-dac_read_search --inh-caps=-dac_override,-dac_read_search)

for pattern in '*/*.csv' '*/data.csv' '**/*.csv' '**/data.csv' '*/x/*.tsv' '**/x/*.tsv' '**/protected/sub/data.csv'; do
    "${DROP_CAPS[@]}" $CLICKHOUSE_LOCAL --query "SELECT '$pattern', count() FROM file('$DIR/$pattern', 'CSV', 'x UInt8')" 2>&1 \
        | grep -oE "^[^[:space:]]+[[:space:]][0-9]+$|Cannot expand the glob: Permission denied"
done
