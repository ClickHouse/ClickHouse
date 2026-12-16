#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A token with zero row ids in the dictionary of a text index is corrupted data, not a logical error.

dir="$CLICKHOUSE_TMP/$CLICKHOUSE_TEST_UNIQUE_NAME"
rm -rf "$dir"
mkdir -p "$dir"

$CLICKHOUSE_LOCAL --path "$dir/data" --query "
    CREATE TABLE t (n UInt32, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor')) ENGINE = MergeTree ORDER BY n;
    INSERT INTO t SELECT number, if(number >= 200, 'aaa', 'bbb') FROM numbers(700);
"

# The metadata of the token `aaa` (500 row ids in one block of rows 200..699) becomes raw embedded postings with zero row ids.
part=$(find "$dir/data" -type d -name 'all_1_1_0')
for file in "$part"/*.idx; do
    $CLICKHOUSE_COMPRESSOR --decompress < "$file" > "$dir/raw" 2> /dev/null || continue
    python3 -c "
import sys
data = open(sys.argv[1], 'rb').read()
old = bytes.fromhex('1cf40300c801bb05')
if data.count(old) != 1:
    sys.exit(1)
open(sys.argv[1], 'wb').write(data.replace(old, bytes.fromhex('0300')))
" "$dir/raw" || continue
    $CLICKHOUSE_COMPRESSOR < "$dir/raw" > "$file"
    echo 'the dictionary is changed'
done

$CLICKHOUSE_LOCAL --path "$dir/data" --query "SELECT count() FROM t WHERE hasAnyTokens(s, ['aaa', 'zzz'])" 2>&1 | grep -o -m1 'CORRUPTED_DATA'
$CLICKHOUSE_LOCAL --path "$dir/data" --query "SELECT n FROM t WHERE hasToken(s, 'aaa') ORDER BY n LIMIT 2" 2>&1 | grep -o -m1 'CORRUPTED_DATA'

rm -rf "$dir"
