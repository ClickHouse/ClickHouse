#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A data part can have only the serialization kinds Default and Sparse in serialization.json.
# A part with another kind stack must not load, and valid parts must stay readable.

data_path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$data_path"

# Wide part in full storage, so that serialization.json is a file on disk. Most values of `s` are 0, so `s` is Sparse.
$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
CREATE TABLE tab (k UInt64, s UInt64, m Map(String, UInt64)) ENGINE = MergeTree ORDER BY k
SETTINGS min_bytes_for_wide_part = 0, min_bytes_for_full_part_storage = 0, ratio_of_defaults_for_sparse_serialization = 0.5;
INSERT INTO tab SELECT number, if(number % 10 = 0, number, 0), map('a', number) FROM numbers(100);
SELECT column, serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table = 'tab' AND active ORDER BY column;
ALTER TABLE tab DETACH PARTITION tuple();
INSERT INTO tab SELECT number + 100, if(number % 10 = 0, 1, 0), map('a', 1000 + number) FROM numbers(100);
"

part_dir=$(find "$data_path" -type d -path '*/detached/all_1_1_0' | head -n 1)
table_dir=$(dirname "$(dirname "$part_dir")")
clean_part="$data_path/clean_part"
cp -r "$part_dir" "$clean_part"

# Writes checksums.txt again in the legacy format version 2 with the real file sizes, so that an edited file passes the size check.
# Only portable tools here, because the test also runs on macOS.
fix_checksums() {
    local dir=$1 entries="$1.entries" count=0 file name
    chmod -R u+w "$dir"
    : > "$entries"
    for file in "$dir"/*; do
        name=$(basename "$file")
        if [ ! -f "$file" ] || [ "$name" = "checksums.txt" ]; then
            continue
        fi
        printf '%s\n\tsize: %s\n\thash: 0 0\n\tcompressed: 0\n' "$name" "$(wc -c < "$file" | tr -d ' ')" >> "$entries"
        count=$((count + 1))
    done
    # Without these entries, the part fails for a reason other than its kind stack.
    if ! grep -q -x -F 'serialization.json' "$entries" || ! grep -q -x -F 's.bin' "$entries"; then
        echo "fix_checksums: wrote $count entries for $dir, but serialization.json or s.bin is missing" >&2
        exit 1
    fi
    {
        printf 'checksums format version: 2\n%s files:\n' "$count"
        cat "$entries"
    } > "$dir/checksums.txt"
    rm "$entries"
}

# Applies a sed expression to serialization.json of the detached part. No `sed -i`, because macOS has another syntax for it.
edit_json() {
    local file="$part_dir/serialization.json"
    sed "$1" "$file" > "$file.tmp" && mv "$file.tmp" "$file"
}

restore_clean_part() {
    rm -rf "$part_dir"
    cp -r "$clean_part" "$part_dir"
    chmod -R u+w "$part_dir"
}

attach() {
    $CLICKHOUSE_LOCAL --path "$data_path" -q "ALTER TABLE tab ATTACH PART 'all_1_1_0'" 2>&1 | grep -o -a -F -m 1 "$1"
}

echo "SparseOverSparse"
restore_clean_part
edit_json 's/"kind":"Sparse","name":"s"/"kind":"SparseOverSparse","name":"s"/'
grep -c -F '"kind":"SparseOverSparse","name":"s"' "$part_dir/serialization.json"
fix_checksums "$part_dir"
attach "Serialization kind Sparse is out of order in a kind stack: While checking serialization info of column 's'"
attach "INCORRECT_DATA"
$CLICKHOUSE_LOCAL --path "$data_path" -q "SELECT count(), sum(s) FROM tab"

echo "Detached Map"
restore_clean_part
edit_json 's/"columns":\[/"columns":[{"kind":"Detached","name":"m","num_defaults":0,"num_rows":100},/'
grep -c -F '"kind":"Detached","name":"m"' "$part_dir/serialization.json"
fix_checksums "$part_dir"
attach "Unexpected serialization kind Detached in the received data: While checking serialization info of column 'm'"
attach "INCORRECT_DATA"
$CLICKHOUSE_LOCAL --path "$data_path" -q "SELECT count(), sum(m.key_a), sum(m['a']) FROM tab"

echo "Broken parts on start"
# The parts with bad kind stacks are in the table directory. On start, the table detaches them as broken and loads the rest.
cp -r "$part_dir" "$table_dir/all_4_4_0"
restore_clean_part
edit_json 's/"kind":"Sparse","name":"s"/"kind":"SparseOverSparse","name":"s"/'
fix_checksums "$part_dir"
cp -r "$part_dir" "$table_dir/all_3_3_0"
$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
SELECT name, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 'tab' AND reason != '' ORDER BY name;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active AND rows > 0 ORDER BY name;
SELECT count(), sum(s), sum(m.key_a), sum(m['a']) FROM tab;
"

echo "Valid part"
# The same edit and checksums as in the Detached Map case, but with a valid kind. So the bad cases fail only because of the kind stack.
restore_clean_part
edit_json 's/"columns":\[/"columns":[{"kind":"Default","name":"m","num_defaults":0,"num_rows":100},/'
grep -c -F '"kind":"Default","name":"m"' "$part_dir/serialization.json"
fix_checksums "$part_dir"
grep -c -x -F 'checksums format version: 2' "$part_dir/checksums.txt"
$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
ALTER TABLE tab ATTACH PART 'all_1_1_0';
SELECT count(), sum(s), sum(m.key_a), sum(m['a']) FROM tab;
SELECT DISTINCT column, serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table = 'tab' AND active AND column IN ('s', 'm') ORDER BY column;
"

rm -rf "$data_path"
