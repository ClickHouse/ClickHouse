#!/usr/bin/env bash
# Tags: no-fasttest
# The fast test build does not include yaml-cpp.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
dir=$(mktemp -d "$CLICKHOUSE_TMP/yaml_pool.XXXXXX")
trap 'rm -rf "$dir"' EXIT
mkdir "$dir/main.d"

# Exceed the default Poco pool both in a single file and when importing an XML fragment.
{
    echo "users:"
    for i in {1..600}; do printf '  user%d:\n    profile: p%d\n' "$i" "$i"; done
} > "$dir/users.yaml"

echo "a: ok" > "$dir/main.yaml"
{
    echo "<clickhouse><users>"
    for i in {1..600}; do printf '<user%d><profile>p%d</profile></user%d>' "$i" "$i" "$i"; done
    echo "</users></clickhouse>"
} > "$dir/main.d/users.xml"

for file in users.yaml main.yaml; do
    $CLICKHOUSE_BINARY extract-from-config --config-file "$dir/$file" --key users.user600.profile
done
