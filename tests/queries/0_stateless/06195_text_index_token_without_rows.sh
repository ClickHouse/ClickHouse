#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A token with zero row ids in the dictionary of a text index is corrupted data, not a logical error.

dir="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME"
rm -rf "$dir"
mkdir -p "$dir"

$CLICKHOUSE_LOCAL --path "$dir/data" -m -q "
CREATE TABLE t (n UInt32, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor'))
ENGINE = MergeTree ORDER BY n
SETTINGS min_bytes_for_wide_part = 0, replace_long_file_name_to_hash = 0;
INSERT INTO t SELECT number, if(number >= 200, 'aaa', 'bbb') FROM numbers(700);"

parts=("$dir"/data/store/*/*/all_*)
part="${parts[0]}"

# On a case-insensitive file system, such as the default one of macOS, a part names every stream by
# the hash of its name, whatever the value of replace_long_file_name_to_hash.
if [ -f "$part/skp_idx_idx.dct.idx" ]; then
    dct_file="$part/skp_idx_idx.dct.idx"
else
    dct_file="$part/$($CLICKHOUSE_LOCAL -q "SELECT lower(hex(reverse(sipHash128('skp_idx_idx.dct'))))").idx"
fi

# The token info of 'aaa' is the header flags 0x1c, the cardinality 500, the offset 0 in the .pst and the
# row range 200..699, every number a VarUInt. It becomes raw embedded postings (0x03) with the cardinality 0.
# The file is padded with zeros to its old size, so the part stays consistent with the sizes in checksums.txt.
size=$(wc -c < "$dct_file")
$CLICKHOUSE_COMPRESSOR --decompress < "$dct_file" > "$dir/dct.raw"
python3 - "$dir/dct.raw" <<'PY'
import sys
data = open(sys.argv[1], 'rb').read()
old = bytes.fromhex('1c' 'f403' '00' 'c801' 'bb05')
assert data.count(old) == 1
open(sys.argv[1], 'wb').write(data.replace(old, bytes.fromhex('03' '00')))
PY
$CLICKHOUSE_COMPRESSOR < "$dir/dct.raw" > "$dct_file"
python3 -c "import sys; open(sys.argv[1], 'ab').write(bytes(int(sys.argv[2]) - len(open(sys.argv[1], 'rb').read())))" "$dct_file" "$size"

# The part is loaded, not detached as broken.
$CLICKHOUSE_LOCAL --path "$dir/data" -q "SELECT count() FROM t SETTINGS use_skip_indexes = 0"

$CLICKHOUSE_LOCAL --path "$dir/data" -q "SELECT count() FROM t WHERE hasAnyTokens(s, ['aaa', 'zzz'])" 2>&1 | grep -o -m1 'CORRUPTED_DATA'
$CLICKHOUSE_LOCAL --path "$dir/data" -q "SELECT n FROM t WHERE hasToken(s, 'aaa') ORDER BY n LIMIT 2" 2>&1 | grep -o -m1 'CORRUPTED_DATA'

rm -rf "$dir"
