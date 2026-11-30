#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `static-files-disk-uploader` must refuse an output directory inside the directory it uploads,
# directly or through a symlink, instead of copying its own output into itself without end.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir/store/table/export" "$dir/out"
printf 'source data\n' > "$dir/store/table/x.txt"
ln -s "$dir/store/table" "$dir/alias"

for output in "$dir/store/table/export" "$dir/store/table" "$dir/alias/export"
do
    timeout 60 $CLICKHOUSE_BINARY static-files-disk-uploader --metadata-path "$dir/store/table" --output-dir "$output" 2>&1 \
        | grep -c 'is inside the metadata path'
done

# The generated tree was not created.
find "$dir/store/table" -name '.index' | wc -l

# An output directory outside the source still works.
$CLICKHOUSE_BINARY static-files-disk-uploader --metadata-path "$dir/store/table" --output-dir "$dir/out" > /dev/null 2>&1
cat "$dir/out/table/x.txt"

rm -rf "$dir"
