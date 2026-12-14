#!/usr/bin/env python3
"""acmp.py <label A> <label B> [N] : symbols whose self sample counts differ most between two profiles in /work/prof (B minus A).
The profiles must be recorded with the same frequency over the same workload, so sample counts are CPU time (999 Hz)."""
import sys, subprocess, re, collections, os
FREQ = float(os.environ.get("ACMP_FREQ", "999"))
def load(label):
    out = subprocess.run(['sudo', 'perf', 'report', '-f', '-i', f'/work/prof/{label}.data', '--no-children', '-g', 'none', '--sort', 'symbol',
                          '-F', 'sample,symbol', '--stdio'], capture_output=True, text=True).stdout
    d = collections.Counter()
    for line in out.splitlines():
        m = re.match(r'\s*(\d+)\s+\[([.k])\]\s+(.*)$', line)
        if m: d[f'[{m[2]}] {m[3].strip()}'] += int(m[1])
    return d
a, b = load(sys.argv[1]), load(sys.argv[2]); n = int(sys.argv[3]) if len(sys.argv) > 3 else 30
ta, tb = sum(a.values()), sum(b.values())
ka = sum(v for k, v in a.items() if k.startswith('[k]')); kb = sum(v for k, v in b.items() if k.startswith('[k]'))
print(f'CPU seconds: {sys.argv[1]} {ta/FREQ:.1f} (kernel {ka/FREQ:.1f}), {sys.argv[2]} {tb/FREQ:.1f} (kernel {kb/FREQ:.1f}), delta {(tb-ta)/FREQ:+.1f}')
rows = sorted(((b[k] - a[k], k) for k in set(a) | set(b)), key=lambda r: -abs(r[0]))
for d, k in rows[:n]:
    print(f'{d/FREQ:+8.2f} s  {a[k]/FREQ:7.2f} -> {b[k]/FREQ:7.2f}  {k[:100]}')
