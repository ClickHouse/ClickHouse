#!/usr/bin/env python3
"""sysusers.py <kernel frame regex> [user frames=3] [top=15] < `perf script -F pid,tid,time,event,ip,sym` :
for the samples whose call chain has a kernel frame matching the regex, counts by the first user-space frames of the chain."""
import sys, re, collections
rx = re.compile(sys.argv[1]); nuser = int(sys.argv[2]) if len(sys.argv) > 2 else 3; top = int(sys.argv[3]) if len(sys.argv) > 3 else 15
ENTRY = re.compile(r'^(el0t_64_sync|entry_SYSCALL_64|asm_exc_page_fault)')
def simp(s):
    for _ in range(4): s = re.sub(r'<[^<>]*>', '', s)
    return re.sub(r'\([^()]*\)', '', s)[:60]
hit = collections.Counter(); frames = []; total = 0
def flush():
    global total
    if not frames: return
    total += 1
    for i, f in enumerate(frames):
        if ENTRY.match(f):
            if any(rx.search(k) for k in frames[:i]):
                hit[' < '.join(simp(u) for u in frames[i + 1:i + 1 + nuser])] += 1
            return
for line in sys.stdin:
    if not line.strip(): flush(); frames = []; continue
    if line[0] not in ' \t': flush(); frames = []; continue
    parts = line.split(None, 1)
    frames.append(parts[1].strip() if len(parts) > 1 else '?')
flush()
n = sum(hit.values())
print(f'{n} of {total} samples match')
for k, v in hit.most_common(top): print(f'{v:8d} {100 * v / total:6.2f}%  {k}')
