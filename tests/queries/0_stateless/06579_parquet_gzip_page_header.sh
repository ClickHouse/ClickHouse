#!/usr/bin/env bash
# The gzip container of a GZIP-compressed Parquet data page: the fixed header, the optional
# FEXTRA / FNAME / FCOMMENT / FHCRC fields and the CRC32 footer.
# The expected results are those of RFC 1952 "GZIP file format specification version 4.3",
# sections 2.2 and 2.3.1: a member that only carries optional fields decompresses to the same
# data, a member whose header or footer breaks the specification is rejected.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DIR="${CLICKHOUSE_TMP:?}/${CLICKHOUSE_TEST_UNIQUE_NAME:?}"
rm -rf "${DIR}"
mkdir -p "${DIR}"

# One row group with one PLAIN-encoded GZIP data page and nothing else, so that the generator
# below finds exactly one gzip member. Every setting that moves a byte of the layout is pinned.
${CLICKHOUSE_LOCAL} -q "
    SELECT number AS n FROM numbers(3)
    INTO OUTFILE '${DIR}/base.parquet' TRUNCATE FORMAT Parquet
    SETTINGS output_format_parquet_compression_method = 'gzip',
             output_format_parquet_use_data_page_v2 = 0,
             output_format_parquet_write_checksums = 0,
             output_format_parquet_max_dictionary_size = 0,
             output_format_parquet_write_page_index = 0,
             output_format_parquet_write_bloom_filter = 0,
             output_format_parquet_parallel_encoding = 0,
             output_format_parquet_data_page_size = 1048576,
             output_format_parquet_batch_size = 1024,
             output_format_parquet_row_group_size = 1000000"

# Rewrite the gzip member of that page, once per variant. Every offset is derived from the file
# and asserted, so a change of the Parquet layout breaks this test instead of silently passing.
python3 - "${DIR}" << 'PY'
import sys, zlib
out_dir = sys.argv[1]
d = open(out_dir + '/base.parquet', 'rb').read()
assert d[:4] == b'PAR1' and d.count(b'\x1f\x8b\x08') == 1, 'expected one gzip member'
g = d.index(b'\x1f\x8b\x08')
inf = zlib.decompressobj(-15)
inf.decompress(d[g + 10:])
mlen = len(d) - (g + 10) - len(inf.unused_data) + 18   # 10 header + deflate stream + 8 footer
md = len(d) - 8 - int.from_bytes(d[-8:-4], 'little')   # the FileMetaData of the footer

def vi(v):                               # a zigzag varint of the Thrift compact protocol
    v *= 2
    r = b''
    while v > 127:
        r += bytes([(v & 127) | 128])
        v >>= 7
    return r + bytes([v])

pre, hdr, body = d[:g], d[g:g + 10], d[g + 10:g + mlen]
tail, fmeta = d[g + mlen:md], d[md:-8]
size_f = b'\x15' + vi(mlen)              # PageHeader.compressed_page_size
comp_f = b'\x16' + vi(g + mlen - 4)      # ColumnMetaData.total_compressed_size, and the row group's
off_f = b'\x26' + vi(g + mlen)           # ColumnChunk.file_offset
assert pre.count(size_f) == 1, 'expected one compressed_page_size'
assert fmeta.count(comp_f) == 2 and fmeta.count(off_f) == 1, 'expected the sizes of one chunk'
i = pre.index(size_f)

def emit(name, member, declared=None):
    """Put `member` in place of the gzip member, and keep the offsets and the sizes consistent."""
    ph = pre[:i] + b'\x15' + vi(len(member) if declared is None else declared) + pre[i + len(size_f):]
    delta = len(ph) - len(pre) + len(member) - mlen

    def fix(b):
        return b.replace(comp_f, b'\x16' + vi(g + mlen - 4 + delta)) \
                .replace(off_f, b'\x26' + vi(g + mlen + delta))

    m = fix(fmeta)
    with open('%s/%s.parquet' % (out_dir, name), 'wb') as f:
        f.write(ph + member + fix(tail) + m + len(m).to_bytes(4, 'little') + b'PAR1')

def fl(bits):                                          # set bits in FLG
    return hdr[:3] + bytes([hdr[3] | bits]) + hdr[4:]

def hc(h):                                             # append the FHCRC of RFC 1952 2.3.1
    return h + (zlib.crc32(h) & 0xFFFF).to_bytes(2, 'little')

emit('ok', hdr + body)                                 # the member as it was written
emit('short', hdr + body, 10)                          # shorter than the header and the footer
emit('reserved', fl(0x20) + body)                      # a reserved bit of FLG is set
emit('extra', fl(0x04) + b'\x04\x00EXTR' + body)       # FEXTRA of four bytes
emit('extra_big', fl(0x04) + b'\xff\x00' + body)       # FEXTRA longer than the member
emit('name', fl(0x08) + b'n\x00' + body)               # FNAME "n"
emit('name_bad', fl(0x08) + b'x' * 12)                 # FNAME without its zero byte
emit('comment', fl(0x10) + b'c\x00' + body)            # FCOMMENT "c"
emit('comment_bad', fl(0x10) + b'x' * 12)              # FCOMMENT without its zero byte
emit('hcrc', hc(fl(0x02)) + body)                      # the right FHCRC
emit('hcrc_bad', fl(0x02) + b'\x00\x01' + body)        # the wrong FHCRC
emit('hcrc_short', hc(fl(0x02)) + b'x' * 6)            # no room for the footer behind the FHCRC
emit('footer', hdr + body[:-8] + bytes([body[-8] ^ 1]) + body[-7:])     # one bit of the CRC32
emit('all', hc(fl(0x1E) + b'\x02\x00XX' + b'n\x00' + b'c\x00') + body)  # the four optional fields
PY

# The sum of the three rows, or the name of the error code that the malformed member produces.
for v in ok short reserved extra extra_big name name_bad comment comment_bad hcrc hcrc_bad \
         hcrc_short footer all
do
    printf '%s\t' "$v"
    ${CLICKHOUSE_LOCAL} -q "SELECT sum(n) FROM file('${DIR}/${v}.parquet', Parquet)" 2>&1 \
        | grep -oE '^[0-9]+$|\([A-Z_]+\)' | head -1 | tr -d '()'
done

rm -rf "${DIR}"
