#!/usr/bin/env python3
"""fibstats.py <pid> : the counters of large allocations of a server built with fibmalloc and FIB_CH_STATS, by size bin.
Reads the array `fib_ch_stats` from the memory of the process (needs root: run with sudo)."""
import os, struct, subprocess, sys
pid = int(sys.argv[1])
exe = os.readlink(f'/proc/{pid}/exe')
sym = [l.split() for l in subprocess.run(['nm', '--defined-only', exe], capture_output=True, text=True).stdout.splitlines() if l.endswith(' fib_ch_stats')]
if not sym:
    sys.exit('no fib_ch_stats in the binary: build with -DALT_ALLOCATOR_DEFINES=...;FIB_CH_STATS=1')
addr = int(sym[0][0], 16)
header = open(exe, 'rb').read(32)
elf_type, entry = struct.unpack('<H', header[16:18])[0], struct.unpack('<Q', header[24:32])[0]
if elf_type == 3:
    # A position-independent executable: add the load address. It is taken from the entry point in the auxiliary vector,
    # not from /proc/<pid>/maps: the server also maps its own binary as a file, to read the symbols.
    auxv = open(f'/proc/{pid}/auxv', 'rb').read()
    for i in range(0, len(auxv) - 15, 16):
        key, value = struct.unpack('<QQ', auxv[i:i + 16])
        if key == 9:   # AT_ENTRY
            addr += value - entry
            break
ROWS = ['from cache', 'mapped', 'freed local', 'freed remote', 'unmapped', 'realloc kept', 'realloc moved', 'calloc', 'outside', 'win mapped', 'win unmapped']
with open(f'/proc/{pid}/mem', 'rb') as m:
    m.seek(addr)
    data = struct.unpack('<576Q', m.read(8 * 576))
t = [data[r * 48:(r + 1) * 48] for r in range(len(ROWS))]
print(f'{"bin":>10}' + ''.join(f'{r:>14}' for r in ROWS))
def name(b):
    return f'{1 << (b - 10)} KiB' if b < 20 else f'{1 << (b - 20)} MiB' if b < 30 else f'{1 << (b - 30)} GiB'
for b in range(10, 48):
    if any(row[b] for row in t):
        print(f'{name(b):>10}' + ''.join(f'{row[b]:>14}' for row in t))
print(f'{"total":>10}' + ''.join(f'{sum(row):>14}' for row in t))
