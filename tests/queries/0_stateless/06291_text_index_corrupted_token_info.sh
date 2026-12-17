#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# TextIndexSerialization::deserializeTokenInfo (src/Storages/MergeTree/MergeTreeIndexText.cpp) parses
# the metadata that a dictionary block of a text index holds for one token. Its layout is specified in
# the format comment of src/Storages/MergeTree/MergeTreeIndexText.h: the header flags and the
# cardinality, then the byte length of the token's positions if they are embedded (or their offset and
# byte length in the .pos file if they are not), then either the embedded posting list or the number
# of posting list blocks and, for each block, its offset in the .pst file and its row range. The parse
# must reject every combination that a writer cannot produce, so that corrupted metadata cannot turn
# into a wrong result, a huge allocation or an out-of-bounds read. 06150 covers the checks of
# PostingListCursor on the segment metadata of the .pst; the checks below belong to the dictionary
# parse itself. No blocks together with no row ids is not asserted: the parse accepts it and returns
# an empty row range, which violates the precondition of TextIndexAnalyzer::addTokenInfo, a defect
# tracked in https://github.com/ClickHouse/ClickHouse/issues/141900 .
# A case rewrites the metadata of the token 'aaa' in the single dictionary block and keeps the metadata
# of the second token, so that the rest of the block still parses. The block is recompressed, which
# recomputes its checksum, and the stream is padded back to its original length: a part whose stream has
# an unexpected size is detached as broken before the query runs. Every case gets its own copy of the
# data directory, which differs from the pristine one in the bytes of that one stream only, so the
# pristine read proves that the part stays attached and that every error below is the answer of the
# parse, not of a missing part. The reads run at the same time, because each one starts a process.
data="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.data"
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.work"
rm -rf "${data:?}" "${work:?}"; mkdir -p "$work"

# 'aaa' in the rows 200 to 699 and 'zzz' in the rows 0 to 199: a dictionary of two tokens, and a
# posting list of two blocks for 'aaa', so the pristine metadata holds every field that a case needs.
$CLICKHOUSE_LOCAL --path "$data" -m -q "
CREATE TABLE t (n UInt32, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor'))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, replace_long_file_name_to_hash = 0, text_index_dictionary_block_size = 1024,
    text_index_dictionary_block_frontcoding_compression = 1, text_index_posting_list_block_size = 256;
INSERT INTO t SELECT number, if(number < 200, 'zzz', 'aaa') FROM numbers(700);"

query="SELECT (SELECT count() FROM t WHERE hasToken(s, 'aaa')), (SELECT count() FROM t WHERE hasToken(s, 'zzz')) FORMAT CSV"

parts=("$data"/store/*/*/all_*)
part="${parts[0]}"
dct="$part/skp_idx_idx.dct.idx"
# On a case-insensitive file system a part may name a stream by the hash of its name.
[ -f "$dct" ] || dct="$part/$($CLICKHOUSE_LOCAL -q "SELECT lower(hex(reverse(sipHash128('skp_idx_idx.dct'))))").idx"
rel="${dct#"$data"/}"

size=$(wc -c < "$dct")
$CLICKHOUSE_COMPRESSOR --decompress < "$dct" > "$work/pristine.dctraw"

python3 - "$work" <<'PY'
import os, sys
work = sys.argv[1]
def rd(b, i):                                  # the VarUInt at b[i], and the position after it
    v = s = 0
    while True:
        x = b[i]; i += 1; v |= (x & 0x7F) << s; s += 7
        if not x & 0x80:
            return v, i
def wr(v):                                     # a number back as a VarUInt
    o = bytearray()
    while v >= 0x80:
        o.append((v & 0x7F) | 0x80); v >>= 7
    o.append(v); return bytes(o)
dct = open(os.path.join(work, 'pristine.dctraw'), 'rb').read()
fmt, i = rd(dct, 0); num_tokens, i = rd(dct, i)            # the format of the tokens, then their number
n, i = rd(dct, i); searched = dct[i:i + n]; i += n         # the searched token, as a raw string
p, i = rd(dct, i); n, i = rd(dct, i); i += n               # the second token, front-coded
head = dct[:i]
# The metadata of the searched token: the header flags, the cardinality and the posting list blocks.
header, i = rd(dct, i); cardinality, i = rd(dct, i); num_blocks, i = rd(dct, i)
blocks = []
for _ in range(num_blocks):
    o, i = rd(dct, i); b, i = rd(dct, i); e, i = rd(dct, i); blocks.append((o, b, e))
tail = dct[i:]                                 # the metadata of the second token, kept as it is
assert (num_tokens, searched, p, cardinality, blocks) == (2, b'aaa', 0, 500, [(0, 200, 455), (33, 456, 699)]) and tail
SINGLE_BLOCK, HAS_POSITIONS, EMBEDDED_POSITIONS = 4, 32, 64
assert header & (SINGLE_BLOCK | HAS_POSITIONS | EMBEDDED_POSITIONS) == 0
def case(name, h=header, positions=b'', blks=blocks):
    body = wr(h) + wr(cardinality) + positions
    if not h & SINGLE_BLOCK:
        body += wr(len(blks))
    for b in blks:
        body += b''.join(map(wr, b))
    out = head + body + tail
    # A longer block would compress to a longer stream than the part records the size of.
    assert len(out) <= len(dct), (name, len(out), len(dct))
    open(os.path.join(work, name + '.dctraw'), 'wb').write(out)
# The positions are embedded, but the flag that says the token has any of them is unset.
case('c1_embedded_positions_without_flag', h=header | EMBEDDED_POSITIONS)
# The embedded positions are longer than TextIndexBlockedPositionsCodec::MAX_EMBEDDED_BYTES, which is 32.
case('c2_embedded_positions_over_maximum', h=header | EMBEDDED_POSITIONS | HAS_POSITIONS, positions=wr(33), blks=blocks[:1])
# The posting list has no blocks, but the token has 500 row ids.
case('c3_no_blocks_but_row_ids', blks=[])
# The row range of the first block is inverted.
case('c4_inverted_row_range', blks=[(0, 455, 200), blocks[1]])
# The row range of the second block overlaps the range of the first one.
case('c5_row_ranges_not_increasing', blks=[blocks[0], (33, 455, 699)])
PY

for f in "$work"/c*.dctraw; do
    name=$(basename "$f" .dctraw)
    cp -r "$data" "$work/$name"
    $CLICKHOUSE_COMPRESSOR < "$f" > "$work/$name/$rel"
    truncate -s "$size" "$work/$name/$rel"
    $CLICKHOUSE_LOCAL --path "$work/$name" -q "$query" > "$work/$name.out" 2>&1 &
done
$CLICKHOUSE_LOCAL --path "$data" -q "$query" > "$work/pristine.out" 2>&1 &
wait

echo '-- the untouched index'
cat "$work/pristine.out"
for f in "$work"/c*.dctraw; do
    name=$(basename "$f" .dctraw)
    printf '%s ' "$name"
    grep -o -m1 -E 'CORRUPTED_DATA|^[0-9]+,[0-9]+$' < "$work/$name.out"
done

rm -rf "${data:?}" "${work:?}"
