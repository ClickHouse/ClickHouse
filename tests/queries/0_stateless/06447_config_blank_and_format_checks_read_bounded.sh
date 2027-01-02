#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

mkdir -p "$CUR_DIR/tmp"
test_dir=$(mktemp -d "$CUR_DIR/tmp/06447_XXXXXX")
trap 'rm -r "$test_dir"' EXIT

mkdir "$test_dir/config.d"

tee "$test_dir/config.xml" >/dev/null <<'EOF'
<clickhouse>
    <key>main</key>
</clickhouse>
EOF

tee "$test_dir/config.d/override.xml" >/dev/null <<'EOF'
<clickhouse>
    <key replace="1">override</key>
</clickhouse>
EOF

# Whitespace longer than the read buffer is still blank.
python3 -c 'print(" " * (3 << 20))' > "$test_dir/config.d/blank.xml"
"$CLICKHOUSE_BINARY" extract-from-config --config-file "$test_dir/config.xml" --key key

# Content after whitespace longer than the read buffer is still found.
python3 -c 'print(" " * (3 << 20) + "<clickhouse>")' > "$test_dir/config.d/malformed.xml"
"$CLICKHOUSE_BINARY" extract-from-config --config-file "$test_dir/config.xml" --key key 2>&1 | grep -c "Failed to merge config with '.*/malformed.xml'"
rm "$test_dir/config.d/malformed.xml"

# Peak memory in MiB of a command that is expected to fail.
function peak_memory_mib()
{
    python3 -c '
import resource, subprocess, sys
subprocess.run(sys.argv[1:], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
rss = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss
print(rss >> 20 if sys.platform == "darwin" else rss >> 10)
' "$@"
}

# A large file is not read whole to check whether it is blank (a merge file)
# or to detect its format (a file with an unknown extension).
# The XML parser stops at the first zero byte, so only these checks could read the rest.
function write_broken_xml()
{
    printf '<clickhouse>\0' > "$1"
    truncate -s "$2" "$1"
}

write_broken_xml "$test_dir/config.d/broken.xml" 13
merge_small=$(peak_memory_mib "$CLICKHOUSE_BINARY" extract-from-config --config-file "$test_dir/config.xml" --key key)
write_broken_xml "$test_dir/config.d/broken.xml" 1G
merge_large=$(peak_memory_mib "$CLICKHOUSE_BINARY" extract-from-config --config-file "$test_dir/config.xml" --key key)
echo $(( merge_large - merge_small < 256 ))
rm "$test_dir/config.d/broken.xml"

write_broken_xml "$test_dir/broken.conf" 13
format_small=$(peak_memory_mib "$CLICKHOUSE_BINARY" extract-from-config --config-file "$test_dir/broken.conf" --key key)
write_broken_xml "$test_dir/broken.conf" 1G
format_large=$(peak_memory_mib "$CLICKHOUSE_BINARY" extract-from-config --config-file "$test_dir/broken.conf" --key key)
echo $(( format_large - format_small < 256 ))
