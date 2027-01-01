#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Arrow IPC formats need USE_ARROW, which the fasttest build does not enable.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An Arrow IPC record batch body may hold compressed buffers: each is an 8-byte little-endian
# uncompressed length (-1 means "stored raw") followed by one ZSTD or LZ4 frame, see "Buffer
# compression" in https://arrow.apache.org/docs/format/Columnar.html. Per the contract documented
# above DB::ArrowIPC::Decompressor::decompress in
# src/Processors/Formats/Impl/ArrowIPC/BufferCompression.cpp, the reader must reject a buffer whose
# frame cannot be decoded, produces a number of bytes other than the declared one, or is left
# unfinished, rather than accept partly decoded data. ClickHouse writes one single-batch stream per
# codec; python3 then rewrites the one compressed data buffer of each with a crafted payload of
# exactly the same length, so every Arrow offset and length stays valid and only the compressed
# bytes change. Every crafted buffer keeps declaring its true uncompressed length of 4096 bytes, the
# length the 4096-row UInt8 column really needs, so nothing but `decompress` itself can reject it:
# were one of its checks to stop working the read would return rows instead of the error below,
# rather than run into a later size validation. The untouched streams must still read their sum.

D="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$D" && mkdir -p "$D"
trap 'rm -rf "$D"' EXIT

# One block of 4096 rows per stream, so each holds exactly one record batch and one compressed buffer.
PIN="max_block_size = 4096, max_threads = 1, max_insert_threads = 1,
     output_format_parallel_formatting = 0, engine_file_truncate_on_insert = 1"
$CLICKHOUSE_LOCAL --query "
    INSERT INTO FUNCTION file('$D/z.arrows', 'ArrowStream')
        SELECT toUInt8(number % 251) AS a FROM numbers(4096)
        SETTINGS output_format_arrow_compression_method = 'zstd', $PIN;
    INSERT INTO FUNCTION file('$D/l.arrows', 'ArrowStream')
        SELECT toUInt8(intDiv(number, 16) % 256) AS a FROM numbers(4096)
        SETTINGS output_format_arrow_compression_method = 'lz4_frame', $PIN;"

python3 - "$D" <<'EOF'
import struct, sys
D, M = sys.argv[1], 0xffffffff
def xxh32(b):   # xxHash32 with seed 0; only the two-byte LZ4 frame descriptor goes through it
    h = (374761393 + len(b)) & M
    for c in b:
        h = (h + c * 374761393) & M
        h = ((h << 11 | h >> 21) & M) * 2654435761 & M
    h = (h ^ h >> 15) * 2246822519 & M
    h = (h ^ h >> 13) * 3266489917 & M
    return h ^ (h >> 16)
def zstd_end(d, p):   # offset just past the ZSTD frame that starts at p
    h = d[p + 4]
    p += 5 + (0 if (h >> 5) & 1 else 1) + [(h >> 5) & 1, 2, 4, 8][h >> 6] + [0, 1, 2, 4][h & 3]
    while True:
        b = int.from_bytes(d[p:p + 3], 'little')
        p += 3 + (1 if (b >> 1) & 3 == 1 else b >> 3)
        if b & 1: return p + (4 if (h >> 2) & 1 else 0)
def lz4_end(d, p):    # offset just past the LZ4 frame that starts at p
    f = d[p + 4]
    p += 7 + (8 if f & 8 else 0)
    while True:
        b = int.from_bytes(d[p:p + 4], 'little')
        p += 4
        if not b: return p + (4 if (f >> 2) & 1 else 0)
        p += b & 0x7fffffff
def locate(name, magic, frame_end):   # the single compressed data buffer of the 4096-row UInt8 column
    pat, d = struct.pack('<q', 4096) + magic, bytearray(open('%s/%s.arrows' % (D, name), 'rb').read())
    assert d.count(pat) == 1, name + ': expected exactly one 4096-byte compressed buffer'
    s = d.find(pat)
    return d, s, frame_end(d, s + 8) - s - 8
def emit(name, src, s, pay, body):   # keep the declared length and the payload length of the original
    assert len(body) == pay, (name, len(body), pay)
    d = bytearray(src); d[s:s + 8 + pay] = struct.pack('<q', 4096) + body
    open('%s/%s.arrows' % (D, name), 'wb').write(bytes(d))
ZD, ZS, ZP = locate('z', b'\x28\xb5\x2f\xfd', zstd_end)
LD, LS, LP = locate('l', b'\x04\x22\x4d\x18', lz4_end)
# A trailing skippable frame pads to the payload length and decodes to nothing. The 8 MiB window
# descriptor (0x68), like the LZ4 filler block below, leaves the block structure able to produce
# 4096 bytes, so only decompression, not the cheaper up-front bound, can tell that it does not.
BLOCK = bytes([20 << 3]) + b'B' * 20 + b'\0'   # one compressed block: 20 raw literals, no sequences
def zemit(name, frame):
    n = ZP - len(frame)
    emit(name, ZD, ZS, ZP, frame + b'\x50\x2a\x4d\x18' + struct.pack('<I', n - 8) + b'\0' * (n - 8))
def zframe(flags, tail):
    return b'\x28\xb5\x2f\xfd' + bytes([flags, 0x68]) \
        + struct.pack('<I', len(BLOCK) << 3 | 5)[:3] + BLOCK + tail
# z1: the frame records a content checksum that its decoded bytes do not match
zemit('z1', zframe(0x04, b'\xde\xad\xbe\xef'))
# z2: a well-formed frame that decodes to 20 bytes, far fewer than the 4096 the buffer declares
zemit('z2', zframe(0x00, b''))
FLG, BD = 0x60, 0x70   # version 1, independent blocks, no content size, no checksums, 4 MiB blocks
HDR = b'\x04\x22\x4d\x18' + bytes([FLG, BD, xxh32(bytes([FLG, BD])) >> 8 & 0xff])
def comp(b): return struct.pack('<I', len(b)) + b   # a compressed block
def lits(n):   # a complete literals-only LZ4 block, producing n bytes
    tok = bytes([n << 4]) if n < 15 else b'\xf0' + b'\xff' * ((n - 15) // 255) + bytes([(n - 15) % 255])
    return tok + b'C' * n
def lemit(name, blocks):   # one frame filling the payload: the blocks, a filler block, the end mark
    fill = LP - len(HDR) - len(blocks) - 4
    emit(name, LD, LS, LP, HDR + blocks + comp(b'\xff' * (fill - 4)) + b'\0\0\0\0')
# l1: the first block expands to 5011 bytes, so the output fills up while the frame is still open
lemit('l1', comp(b'\x1f\x41\x01\x00' + b'\xff' * 19 + b'\x87' + lits(12)))
# l2: the first block asks for a match 65535 bytes back, before the start of an independent block
lemit('l2', comp(b'\0\xff\xff'))
# l3: one complete block, so the frame does finish, but it produces fewer bytes than 4096
n = next(k for k in range(LP, 0, -1) if len(lits(k)) == LP - len(HDR) - 8)
emit('l3', LD, LS, LP, HDR + comp(lits(n)) + b'\0\0\0\0')
EOF

READ="max_threads = 1, max_parsing_threads = 1, input_format_parallel_parsing = 0"
$CLICKHOUSE_LOCAL --query "
    SELECT 'zstd_base', sum(a) FROM file('$D/z.arrows', 'ArrowStream') SETTINGS $READ;
    SELECT 'lz4_base', sum(a) FROM file('$D/l.arrows', 'ArrowStream') SETTINGS $READ;"

for c in z1:zstd_checksum_mismatch z2:zstd_decodes_fewer_bytes_than_declared \
         l1:lz4_output_overruns_declared l2:lz4_bad_match_offset \
         l3:lz4_decodes_fewer_bytes_than_declared; do
    code=$($CLICKHOUSE_LOCAL --query \
        "SELECT sum(a) FROM file('$D/${c%%:*}.arrows', 'ArrowStream') SETTINGS $READ" 2>&1 \
        | grep -oE 'CANNOT_DECOMPRESS|INCORRECT_DATA' | head -1)
    printf '%s\t%s\n' "${c#*:}" "${code:-NO ERROR}"
done
