#!/usr/bin/env python3
"""sysdur.py <seconds> [top=12] < `perf script -F tid,time,event,trace` of syscalls:sys_enter_X / sys_exit_X :
durations of system calls by kind (the name, and for `madvise` the advice, for `mmap` the protection and MAP_FIXED):
calls per second, time inside per second of wall time, average, the longest, how many took over 1 ms and over 10 ms,
then the longest calls with their arguments."""
import sys, re, collections
secs = float(sys.argv[1]); top = int(sys.argv[2]) if len(sys.argv) > 2 else 12
LINE = re.compile(r'^\s*(\d+)\s+(?:\[\d+\]\s+)?(\d+\.\d+):\s+syscalls:sys_(enter|exit)_(\w+):\s*(.*)$')
ADV = {0: 'NORMAL', 4: 'DONTNEED', 8: 'FREE', 14: 'HUGEPAGE', 15: 'NOHUGEPAGE', 22: 'POPULATE_READ', 23: 'POPULATE_WRITE'}
def num(args, name):
    m = re.search(name + r':\s*(0x[0-9a-fA-F]+|\d+)', args)
    return int(m.group(1), 0) if m else 0
def kind(name, args):
    if name == 'madvise': return 'madvise ' + ADV.get(num(args, 'behavior'), str(num(args, 'behavior')))
    if name == 'mmap':
        prot = num(args, 'prot'); flags = num(args, 'flags')
        return 'mmap ' + ('NONE' if prot == 0 else 'RW' if prot == 3 else hex(prot)) + (' FIXED' if flags & 0x10 else '')
    if name == 'mprotect': return 'mprotect ' + ('NONE' if num(args, 'prot') == 0 else 'RW' if num(args, 'prot') == 3 else hex(num(args, 'prot')))
    return name
def length(name, args):
    for k in ('len_in', 'len', 'old_len'):
        if re.search(r'\b' + k + r':', args): return num(args, k)
    return 0
start = {}; agg = collections.defaultdict(lambda: [0, 0.0, 0.0, 0, 0, 0]); longest = []
for line in sys.stdin:
    m = LINE.match(line)
    if not m: continue
    tid, t, what, name, args = m.group(1), float(m.group(2)), m.group(3), m.group(4), m.group(5)
    if what == 'enter': start[tid] = (name, t, args); continue
    s = start.pop(tid, None)
    if not s or s[0] != name: continue
    d = t - s[1]; k = kind(name, s[2]); a = agg[k]
    a[0] += 1; a[1] += d; a[2] = max(a[2], d); a[3] += d > 0.001; a[4] += d > 0.010; a[5] += length(name, s[2])
    longest.append((d, k, length(name, s[2])))
print(f'{"call":28} {"calls/s":>9} {"s/s":>8} {"avg us":>8} {"max ms":>8} {">1 ms":>7} {">10 ms":>7} {"avg KiB":>9}')
for k, a in sorted(agg.items(), key=lambda x: -x[1][1]):
    print(f'{k:28} {a[0] / secs:9.0f} {a[1] / secs:8.3f} {1e6 * a[1] / a[0]:8.0f} {1e3 * a[2]:8.1f} {a[3]:7d} {a[4]:7d} {a[5] / a[0] / 1024:9.0f}')
print('-- the longest calls')
for d, k, n in sorted(longest, reverse=True)[:top]: print(f'{1e3 * d:9.1f} ms  {k:24} {n / 1048576:10.2f} MiB')
