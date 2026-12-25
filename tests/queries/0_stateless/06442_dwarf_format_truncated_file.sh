#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# Tag no-fasttest: the `DWARF` format is not built in the fast test.
# Tag no-msan: the `DWARF` format is not built with MSan.

# The server must survive the truncation of a file that is being read with the `DWARF` format.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

file="${USER_FILES_PATH}/${CLICKHOUSE_TEST_UNIQUE_NAME}.elf"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${RANDOM}"
trap 'rm -f "$file"' EXIT

# A minimal ELF with 30 compilation units of one entry each.
python3 - "$file" <<'PYEOF'
import struct
import sys

abbrev = bytes([0x01, 0x11, 0x00, 0x03, 0x08, 0x00, 0x00, 0x00])  # 1: DW_TAG_compile_unit without children, with DW_AT_name of form DW_FORM_string
entry = b'\x01a\x00'
header = struct.pack('<HBBI', 5, 1, 8, 0)  # version 5, DW_UT_compile, address size 8, abbrev offset 0
info = (struct.pack('<I', len(header) + len(entry)) + header + entry) * 30
shstr = b'\x00.debug_abbrev\x00.debug_info\x00.shstrtab\x00'

abbrev_off = 64 + 56
info_off = abbrev_off + len(abbrev)
shstr_off = info_off + len(info)
sh_off = shstr_off + len(shstr)

def section(name, type, off, size):
    return struct.pack('<IIQQQQIIQQ', name, type, 0, 0, off, size, 0, 0, 1, 0)

elf = b'\x7fELF' + bytes([2, 1, 1]) + bytes(9)
elf += struct.pack('<HHIQQQIHHHHHH', 2, 0x3E, 1, 0, 64, sh_off, 0, 64, 56, 1, 64, 4, 3)
elf += struct.pack('<IIQQQQQQ', 1, 4, 0, 0, 0, 0, 0, 8)
elf += abbrev + info + shstr
elf += section(0, 0, 0, 0)
elf += section(1, 1, abbrev_off, len(abbrev))
elf += section(15, 1, info_off, len(info))
elf += section(27, 3, shstr_off, len(shstr))
open(sys.argv[1], 'wb').write(elf)
PYEOF

# The rows are much larger than all the buffers between the server and this script, so the query cannot finish before they are read below.
# With one parsing thread, at most one unit is parsed ahead.
exec {result}< <($CLICKHOUSE_CLIENT --query_id "$query_id" --max_threads 1 --max_parsing_threads 1 \
    --output_format_parallel_formatting 0 --compression 0 \
    -q "SELECT repeat(leftPad(toString(offset), 1000, 'a'), 5000) FROM file('$file', DWARF) FORMAT TSV")

# The first byte arrives when the file is loaded and is being parsed.
read -r -n 1 -u "$result" _
$CLICKHOUSE_CLIENT -q "SELECT read_rows BETWEEN 1 AND 29 FROM system.processes WHERE query_id = '$query_id'"

: > "$file"
wc -l <&"$result"
exec {result}<&-
