#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `static-files-disk-uploader` must refuse an output that overlaps the directory it uploads, directly or
# through a symlink: one inside it is copied into itself without end, and one that leads back to it - the
# parent of `store/table`, with `table` appended - truncates the files it reads.

dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$dir"
mkdir -p "$dir/store/table/export" "$dir/out"
printf 'source data\n' > "$dir/store/table/x.txt"
ln -s "$dir/store/table" "$dir/alias"

for output in "$dir/store/table/export" "$dir/store/table" "$dir/alias/export" "$dir/store"
do
    timeout 60 $CLICKHOUSE_BINARY static-files-disk-uploader --metadata-path "$dir/store/table" --output-dir "$output" 2>&1 \
        | grep -c 'overlaps the metadata path'
done

# The generated tree was not created, and the source is intact.
find "$dir/store/table" -name '.index' | wc -l
cat "$dir/store/table/x.txt"

# An output directory outside the source still works.
$CLICKHOUSE_BINARY static-files-disk-uploader --metadata-path "$dir/store/table" --output-dir "$dir/out" > /dev/null 2>&1
cat "$dir/out/table/x.txt"

rm -rf "$dir"
