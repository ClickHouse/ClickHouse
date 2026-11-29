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
fix_checksums() {
    local dir=$1
    chmod -R u+w "$dir"
    local files
    files=$(cd "$dir" && find . -maxdepth 1 -type f ! -name 'checksums.txt' -printf '%f\n' | sort)
    {
        printf 'checksums format version: 2\n'
        printf '%s files:\n' "$(echo "$files" | wc -l)"
        for f in $files; do
            printf '%s\n\tsize: %s\n\thash: 0 0\n\tcompressed: 0\n' "$f" "$(stat -c%s "$dir/$f")"
        done
    } > "$dir/checksums.txt"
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
sed -i 's/"kind":"Sparse","name":"s"/"kind":"SparseOverSparse","name":"s"/' "$part_dir/serialization.json"
grep -c -F '"kind":"SparseOverSparse","name":"s"' "$part_dir/serialization.json"
fix_checksums "$part_dir"
attach "INCORRECT_DATA"
$CLICKHOUSE_LOCAL --path "$data_path" -q "SELECT count(), sum(s) FROM tab"

echo "Detached Map"
restore_clean_part
sed -i 's/"columns":\[/"columns":[{"kind":"Detached","name":"m","num_defaults":0,"num_rows":100},/' "$part_dir/serialization.json"
grep -c -F '"kind":"Detached","name":"m"' "$part_dir/serialization.json"
fix_checksums "$part_dir"
attach "INCORRECT_DATA"
$CLICKHOUSE_LOCAL --path "$data_path" -q "SELECT count(), sum(m.key_a), sum(m['a']) FROM tab"

echo "Broken parts on start"
# The parts with bad kind stacks are in the table directory. On start the table detaches them as broken and loads the rest.
cp -r "$part_dir" "$table_dir/all_4_4_0"
restore_clean_part
sed -i 's/"kind":"Sparse","name":"s"/"kind":"SparseOverSparse","name":"s"/' "$part_dir/serialization.json"
fix_checksums "$part_dir"
cp -r "$part_dir" "$table_dir/all_3_3_0"
$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
SELECT name, reason FROM system.detached_parts WHERE database = currentDatabase() AND table = 'tab' AND reason != '' ORDER BY name;
SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active AND rows > 0 ORDER BY name;
SELECT count(), sum(s), sum(m.key_a), sum(m['a']) FROM tab;
"

echo "Valid part"
restore_clean_part
$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
ALTER TABLE tab ATTACH PART 'all_1_1_0';
SELECT count(), sum(s), sum(m.key_a), sum(m['a']) FROM tab;
SELECT DISTINCT column, serialization_kind FROM system.parts_columns WHERE database = currentDatabase() AND table = 'tab' AND active AND column = 's';
"

rm -rf "$data_path"
