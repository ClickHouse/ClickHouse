#!/usr/bin/env bash

# The RISC-V filter of the `xz` format, which ClickHouse implements itself (`src/IO/LZMA/Filters.cpp`).
# Such a filter turns the relative addresses of the jumps in the machine code of one architecture into
# absolute ones before the compression and back after it: `doc/xz-file-format.txt` of XZ Utils has the
# format of the filters and `src/liblzma/simple/riscv.c` the algorithm of this one. The reference
# implementation in the standard library of Python knows the filters up to SPARC only, so the file is
# written here: the machine code gets the inverse transform, the result is compressed with the ARM
# filter, which leaves it as it is, and the identifier of that filter in the header of the block is
# replaced with the one of the RISC-V filter (0x0B).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$DATA_DIR"
mkdir -p "$DATA_DIR"

python3 - "$DATA_DIR" <<'EOF'
import lzma, os, sys, zlib

MASK = 0xFFFFFFFF

# The three instructions that the data needs. The immediate of a jump is scattered over it.
jal = lambda rd, imm: ((imm >> 20 & 1) << 31 | (imm >> 1 & 0x3FF) << 21 | (imm >> 11 & 1) << 20
                       | (imm >> 12 & 0xFF) << 12 | rd << 7 | 0x6F)
auipc = lambda rd, imm: imm << 12 | rd << 7 | 0x17
addi = lambda rd, rs1, imm: imm << 20 | rs1 << 15 | rd << 7 | 0x13

# Little-endian RISC-V machine code that reaches every branch of the filter. x1 = ra, x2 = sp,
# x3 = gp, x5 = t0, x10 = a0. The filter leaves the last 8 bytes of the data as they are.
CODE = [
    jal(1, 0x100),            # a jump that keeps the return address in ra: converted
    jal(3, 0x200),            # a jump that keeps it in another register: left as it is
    jal(5, 0x40),             # a jump that keeps it in t0: converted
    auipc(3, 0x12),           # an address that the instruction after it completes: the pair is converted
    addi(10, 3, 0x345),
    auipc(5, 0x1),            # an address that no instruction completes: left as it is
    addi(10, 0, 0x345),
    auipc(2, 0x10),           # the register is sp and this is not the form below: left as it is
    addi(2, 2, 0x20),
    auipc(2, 0x8003),         # the form that the filter itself writes for a pair: converted back
    addi(2, 2, 0x7F0),
]
PLAIN = b"".join((word & MASK).to_bytes(4, "little") for word in CODE) + b"\0" * 8

def inverse_filter(data):
    """The transform that the filter of the file undoes, with the start offset 0."""
    buf = bytearray(data)
    def load(at, order="little"):
        return int.from_bytes(buf[at:at + 4], order)
    def store(at, value, order="little"):
        buf[at:at + 4] = (value & MASK).to_bytes(4, order)
    i = 0
    while i <= len(buf) - 8:
        if buf[i] == 0xEF:
            b1, b2, b3 = buf[i + 1], buf[i + 2], buf[i + 3]
            if b1 & 0x0D:
                i += 2
                continue
            addr = (((b1 & 0xF0) << 8 | (b2 & 0x0F) << 16 | (b2 & 0x10) << 7 | (b2 & 0xE0) >> 4
                     | (b3 & 0x7F) << 4 | (b3 & 0x80) << 13) + i) & MASK
            buf[i + 1] = b1 & 0x0F | addr >> 13 & 0xF0
            buf[i + 2] = addr >> 9 & 0xFF
            buf[i + 3] = addr >> 1 & 0xFF
            i += 4
        elif buf[i] & 0x7F == 0x17:
            inst = load(i)
            if inst & 0xE80:
                inst2 = load(i + 4)
                if ((inst << 8) ^ (inst2 - 3)) & 0xF8003:
                    i += 6
                    continue
                store(i, 0x17 | 2 << 7 | inst2 << 12)
                store(i + 4, (inst & 0xFFFFF000) + (inst2 >> 20) - (inst2 >> 19 & 0x1000) + i, "big")
            else:
                rs1 = inst >> 27
                if (((inst - 0x3117) << 18) & MASK) >= rs1 & 0x1D:
                    i += 4
                    continue
                addr = load(i + 4)
                store(i + 4, inst >> 12 | addr << 20)
                store(i, 0x17 | rs1 << 7 | addr & 0xFFFFF000)
            i += 8
        else:
            i += 2
    return bytes(buf)

def with_riscv_filter(data):
    """An `.xz` file with the filters RISC-V and LZMA2 and without an integrity check, which would be
    computed over the data to which the filter is applied back."""
    lzma2 = {"id": lzma.FILTER_LZMA2, "preset": 1}
    arm = [{"id": lzma.FILTER_ARM}, lzma2]
    raw = lambda f: lzma.compress(data, format=lzma.FORMAT_RAW, filters=f)
    assert raw(arm) == raw([lzma2]), "the ARM filter has to leave this data as it is"
    blob = bytearray(lzma.compress(data, filters=arm, check=lzma.CHECK_NONE))
    size = (blob[12] + 1) * 4
    assert blob[13:16] == b"\x01\x07\x00", "the header of the block has two filters, ARM, no properties"
    blob[14] = 0x0B
    blob[12 + size - 4:12 + size] = zlib.crc32(bytes(blob[12:12 + size - 4])).to_bytes(4, "little")
    return bytes(blob)

for name, content in (("riscv.xz", with_riscv_filter(inverse_filter(PLAIN))),
                      ("short.xz", with_riscv_filter(addi(2, 2, 4).to_bytes(4, "little")))):
    with open(os.path.join(sys.argv[1], name), "wb") as f:
        f.write(content)
EOF

$CLICKHOUSE_LOCAL --query "
    SELECT 'The machine code of the file, a 32-bit word per line, the most significant byte first';
    SELECT hex(reverse(substring(data, n * 4 + 1, 4)))
        FROM file('$DATA_DIR/riscv.xz', RawBLOB, 'data String')
        ARRAY JOIN range(length(data) DIV 4) AS n ORDER BY n;
    SELECT 'A file shorter than the pair of instructions that the filter needs is left as it is';
    SELECT hex(reverse(data)) FROM file('$DATA_DIR/short.xz', RawBLOB, 'data String');"

rm -rf "$DATA_DIR"
