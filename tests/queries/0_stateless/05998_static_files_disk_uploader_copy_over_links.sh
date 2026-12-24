#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A copy into an output populated before with `--link` must replace the symlinks it finds there, not write
# through them: that would truncate the source files, including those of projections (`p.proj`).

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir/store/table/part/p.proj" "$dir/out"
printf 'part data\n' > "$dir/store/table/part/data.bin"
printf 'projection data\n' > "$dir/store/table/part/p.proj/data.bin"

$CLICKHOUSE_BINARY static-files-disk-uploader --metadata-path "$dir/store/table" --output-dir "$dir/out" --link > /dev/null 2>&1
test -L "$dir/out/table/part/p.proj/data.bin" && echo 'linked'

$CLICKHOUSE_BINARY static-files-disk-uploader --metadata-path "$dir/store/table" --output-dir "$dir/out" > /dev/null 2>&1
test -L "$dir/out/table/part/p.proj/data.bin" || echo 'copied'

cat "$dir/store/table/part/data.bin" "$dir/store/table/part/p.proj/data.bin"
cat "$dir/out/table/part/data.bin" "$dir/out/table/part/p.proj/data.bin"

rm -rf "$dir"
