#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A posting list of more than one segment is applied lazily: PostingListCursor builds one segment at
# a time and checks the segment metadata of the .pst against the row range the .dct records for that
# segment before it decodes a block (PostingListCursor::buildPostingSegment and
# PostingListCursor::prepareSegment in src/Storages/MergeTree/PostingListCursor.cpp, with
# TokenPostingsInfo::checkSegmentRowRange). Each of those checks must surface as CORRUPTED_DATA,
# so corrupted metadata cannot produce a wrong result, a huge allocation or an out-of-bounds read.
# The two layouts are specified in the format comment of src/Storages/MergeTree/MergeTreeIndexText.h:
#   .pst, per segment: the codec type, the payload bytes, the cardinality, the first row id, the
#         payload, then the index section: the number of blocks, that many block last row ids and
#         that many block offsets into the payload.
#   .dct, per token: the header flags, the cardinality, the number of posting list blocks and, for
#         each of them, its offset in the .pst and its row range. Every number is a VarUInt.
# A case rewrites exactly one of those numbers in the first segment and keeps the length of both
# files, so the part stays consistent with checksums.txt and only the check under test fires.

data="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.data"
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.work"
rm -rf "${data:?}" "${work:?}"
mkdir -p "$work"

# 'aaa' in the rows 200 to 699 and no other token: one posting list of two compressed segments of
# 256 and 244 row ids, each of them two 128-id blocks, the first segment at offset 0 of the .pst.
$CLICKHOUSE_LOCAL --path "$data" -m -q "
CREATE TABLE t (n UInt32, s String, INDEX idx s TYPE text(tokenizer = 'splitByNonAlpha', posting_list_codec = 'pfor'))
ENGINE = MergeTree ORDER BY tuple()
SETTINGS min_bytes_for_wide_part = 0, replace_long_file_name_to_hash = 0, text_index_posting_list_block_size = 256;
INSERT INTO t SELECT number, if(number < 200, '', 'aaa') FROM numbers(700);"

# min(n) and max(n) need the decoded row ids, so the query reads the posting list through the cursor
# instead of answering from the cardinality in the dictionary.
query="SELECT count(), min(n), max(n) FROM t WHERE hasToken(s, 'aaa') SETTINGS
    text_index_posting_list_apply_mode = 'lazy', use_text_index_postings_cache = 0,
    use_text_index_header_cache = 0, use_text_index_tokens_cache = 0, use_uncompressed_cache = 0"

parts=("$data"/store/*/*/all_*)
part="${parts[0]}"

# On a case-insensitive file system, such as the default one of macOS, a part names every stream by
# the hash of its name, whatever the value of replace_long_file_name_to_hash.
function stream_file()
{
    if [ -f "$part/$1.idx" ]; then
        echo "$part/$1.idx"
    else
        echo "$part/$($CLICKHOUSE_LOCAL -q "SELECT lower(hex(reverse(sipHash128('$1'))))").idx"
    fi
}
pst_file=$(stream_file skp_idx_idx.pst)
dct_file=$(stream_file skp_idx_idx.dct)

cp "$pst_file" "$work/pristine.pst"
$CLICKHOUSE_COMPRESSOR --decompress < "$dct_file" > "$work/pristine.dctraw"

# the posting list decodes to its 500 row ids while both files are untouched
$CLICKHOUSE_LOCAL --path "$data" -q "$query"

python3 - "$work" <<'PY'
import os, sys
work = sys.argv[1]
def rd(b, i):                                 # the VarUInt at b[i], and the position after it
    v = s = 0
    while True:
        x = b[i]; i += 1; v |= (x & 0x7F) << s; s += 7
        if not x & 0x80:
            return v, i
def wr(v):
    o = bytearray()
    while v >= 0x80:
        o.append((v & 0x7F) | 0x80); v >>= 7
    o.append(v); return bytes(o)
def back(b, k):                               # the VarUInt ending at b[k - 1], and where it starts
    s = k - 1
    while s and b[s - 1] & 0x80:
        s -= 1
    return rd(b, s)[0], s
pst = open(os.path.join(work, 'pristine.pst'), 'rb').read()
codec, i = rd(pst, 0)
payload, i = rd(pst, i)
card, i = rd(pst, i)
first, i = rd(pst, i)
blob = pst[i:i + payload]; i += payload
blocks, i = rd(pst, i)
last, off = [], []
for a in (last, off):
    for _ in range(blocks):
        v, i = rd(pst, i); a.append(v)
tail = pst[i:]
assert (codec, card, first, blocks, off[0]) == (2, 256, 200, 2, 0) and last == [327, 455] and tail
dct = open(os.path.join(work, 'pristine.dctraw'), 'rb').read()
k, meta = len(dct), []
for _ in range(9):                            # the token info is the tail of the dictionary block
    v, k = back(dct, k); meta.append(v)
meta.reverse()
assert meta[1:] == [500, 2, 0, 200, 455, len(pst) - len(tail), 456, 699] and meta[0] & 16
def case(name, h=meta[0], c=codec, p=payload, cd=card, f=first, n=blocks, l=last, o=off):
    b = wr(c) + wr(p) + wr(cd) + wr(f) + blob + wr(n) + b''.join(map(wr, l + o)) + tail
    # A field whose VarUInt grew or shrank shifts the second segment, which no case reads: keep the
    # length, so that the size each stream is recorded with stays its size on disk.
    open(os.path.join(work, name + '.pst'), 'wb').write(b[:len(pst)].ljust(len(pst), b'\0'))
    open(os.path.join(work, name + '.dctraw'), 'wb').write(dct[:k] + wr(h) + b''.join(map(wr, meta[1:])))
case('c01_unknown_codec_type', c=0)
case('c02_cardinality_over_range_span', cd=card + 1)
case('c03_first_row_id_not_range_begin', f=first + 1)
case('c04_payload_bytes_over_cap', p=16383)
case('c05_block_index_flag_unset', h=meta[0] & ~16)
case('c06_zero_blocks', n=0)
case('c07_block_count_mismatch', n=blocks - 1)
case('c08_last_row_ids_not_monotonic', l=[last[0], last[0]])
case('c09_first_block_before_segment', l=[first - 100, last[1]])
case('c10_last_block_not_range_end', l=[last[0], last[1] - 1])
case('c11_offset_outside_payload', o=[off[0], payload])
case('c12_offsets_not_monotonic', o=[off[0], off[0]])
PY

for f in "$work"/c*.pst; do
    name="${f%.pst}"
    cp "$f" "$pst_file"
    $CLICKHOUSE_COMPRESSOR < "$name.dctraw" > "$dct_file"
    printf '%s ' "$(basename "$name")"
    $CLICKHOUSE_LOCAL --path "$data" -q "$query" 2>&1 | grep -o -m1 CORRUPTED_DATA || echo 'no error'
done

rm -rf "${data:?}" "${work:?}"
