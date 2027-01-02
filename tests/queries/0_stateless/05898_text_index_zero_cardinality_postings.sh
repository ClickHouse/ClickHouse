#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

# A token info with cardinality 0 has no row range; reading it must fail with CORRUPTED_DATA.
data_path="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
    CREATE TABLE tab
    (
        id UInt32, str String,
        INDEX text_idx str TYPE text(tokenizer = 'splitByNonAlpha', dictionary_block_frontcoding_compression = 0)
    )
    ENGINE = MergeTree ORDER BY id;
    -- 'emb' (3 rows) has embedded postings, 'raw' (10 rows) has raw postings in one block.
    INSERT INTO tab SELECT number, concat('aaa', if(number < 3, ' emb', ''), if(number BETWEEN 10 AND 19, ' raw', '')) FROM numbers(100);
"

part_path=$($CLICKHOUSE_LOCAL --path "$data_path" -q "
    SELECT path FROM system.parts
    WHERE database = currentDatabase() AND table = 'tab' AND active")
dictionary_file="${part_path}skp_idx_text_idx.dct.idx"
# A case-insensitive file system stores the stream under the hash of its name.
[ -f "$dictionary_file" ] || dictionary_file="${part_path}$($CLICKHOUSE_LOCAL -q "SELECT lower(hex(reverse(sipHash128('skp_idx_text_idx.dct'))))").idx"
checksums_file="${part_path}checksums.txt"
cp "$dictionary_file" "${data_path}/dictionary.bak"
cp "$checksums_file" "${data_path}/checksums.bak"

run_query()
{
    if $CLICKHOUSE_LOCAL --path "$data_path" -q "$1" > "${data_path}/query.log" 2>&1; then
        echo "Unexpected success: $(cat "${data_path}/query.log")"
    else
        grep -o -m 1 'CORRUPTED_DATA' "${data_path}/query.log"
    fi
}

# Replaces the token info of `token` (and its embedded postings) with `replacement`: `03 00` is
# embedded raw postings with cardinality 0, `00 00 00` is cardinality 0 with zero posting blocks.
for args in "emb 0300" "raw 000000"; do
    read -r token replacement <<< "$args"
    echo "-- $token: $replacement"
    $CLICKHOUSE_COMPRESSOR --decompress < "${data_path}/dictionary.bak" > "${data_path}/dictionary.raw"

    python3 - "${data_path}/dictionary.raw" "$token" "$replacement" <<'PY'
import sys
from pathlib import Path

path = Path(sys.argv[1])
target = sys.argv[2].encode()
replacement = bytes.fromhex(sys.argv[3])
data = path.read_bytes()
pos = 0


def read_var_uint():
    global pos
    value = 0
    shift = 0
    while True:
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value
        shift += 7


assert read_var_uint() == 0  # Raw strings.
tokens = []
for _ in range(read_var_uint()):
    size = read_var_uint()
    tokens.append(data[pos:pos + size])
    pos += size
assert tokens == [b"aaa", b"emb", b"raw"], tokens

for token in tokens:
    begin = pos
    header = read_var_uint()
    cardinality = read_var_uint()
    assert not header & ((1 << 5) | (1 << 6))  # No positions.
    if header & (1 << 1):  # Embedded postings.
        for _ in range(cardinality):
            read_var_uint()
    else:
        num_blocks = 1 if header & (1 << 2) else read_var_uint()
        for _ in range(3 * num_blocks):
            read_var_uint()
    if token == target:
        print(f"header {header}, cardinality {cardinality}")
        path.write_bytes(data[:begin] + replacement + data[pos:])
        break
PY

    $CLICKHOUSE_COMPRESSOR < "${data_path}/dictionary.raw" > "$dictionary_file"
    # Without checksums.txt the part loader recomputes the checksums of the rewritten file.
    rm -f "$checksums_file"
    run_query "SELECT count() FROM tab WHERE hasToken(str, '$token')"
    run_query "SELECT groupArray(id) FROM tab WHERE hasToken(str, '$token')"
    run_query "SELECT groupArray(id) FROM tab WHERE str LIKE '%${token:0:2}%' SETTINGS text_index_like_min_pattern_length = 2"
done

echo "-- valid index"
cp "${data_path}/dictionary.bak" "$dictionary_file"
cp "${data_path}/checksums.bak" "$checksums_file"
$CLICKHOUSE_LOCAL --path "$data_path" -m -q "
    SELECT count() FROM tab WHERE hasToken(str, 'emb');
    SELECT groupArray(id) FROM tab WHERE hasToken(str, 'emb');
    SELECT groupArray(id) FROM tab WHERE str LIKE '%em%' SETTINGS text_index_like_min_pattern_length = 2;
    SELECT count() FROM tab WHERE hasToken(str, 'raw');
    SELECT groupArray(id) FROM tab WHERE hasToken(str, 'raw');
    SELECT groupArray(id) FROM tab WHERE str LIKE '%ra%' SETTINGS text_index_like_min_pattern_length = 2;
"
rm -rf "${data_path:?}"
