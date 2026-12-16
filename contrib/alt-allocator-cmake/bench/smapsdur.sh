#!/bin/bash
# smapsdur.sh <variant> <label> : how long one read of /proc/<pid>/smaps_rollup of the server takes under the QPS load
#   (10 connections, the harness itself does not read it), how many mappings the server has, and the largest ones.
#   Output: /work/prof/<label>.smaps.out
V=${1:?variant}; L=${2:?label}
mkdir -p /work/prof; cd /work
BINV=$(python3 -c "import sys; sys.path.insert(0, '/work/bench'); import bench; print(bench.load_variants()['$V']['bin'])")
BENCH_NO_ROLLUP=1 python3 bench/bench.py --run smd_$L --variants $V --tests qps --duration 60 --no-query-log > /work/prof/$L.smaps.bench.log 2>&1 &
BP=$!
python3 - "$BINV" > /work/prof/$L.smaps.out 2>&1 <<'PY'
import os, subprocess, sys, time
binv = sys.argv[1]
# The server of the test: wait for it to appear, then for the load to be under way (the test lasts 60 s).
pid = None
for i in range(120):
    out = subprocess.run(['pgrep', '-f', f'clickhouse-{binv} server'], capture_output=True, text=True).stdout.split()
    if out:
        pid = int(out[0])
        break
    time.sleep(1)
time.sleep(20)
durs = []
for i in range(10):
    t0 = time.time()
    with open(f'/proc/{pid}/smaps_rollup') as f:
        f.read()
    durs.append(time.time() - t0)
    time.sleep(1)
sizes = []
for line in open(f'/proc/{pid}/maps'):
    a, b = line.split()[0].split('-')
    sizes.append((int(b, 16) - int(a, 16), line.split()[1]))
rss = [l.split()[1] for l in open(f'/proc/{pid}/status') if l.startswith('VmRSS')][0]
sizes.sort(reverse=True)
print(f'variant {binv}: read of smaps_rollup, ms: ' + ' '.join(f'{1000 * d:.0f}' for d in durs))
print(f'  mean {1000 * sum(durs) / len(durs):.0f} ms, max {1000 * max(durs):.0f} ms; mappings {len(sizes)}; RSS {int(rss) / 1048576:.1f} GiB')
print('  largest mappings, GiB: ' + ', '.join(f'{s / 2**30:.1f} ({p})' for s, p in sizes[:6]))
big = sum(1 for s, p in sizes if s >= 2**30)
print(f'  mappings of 1 GiB and more: {big}; accessible (rw) bytes in mappings of 1 GiB and more: {sum(s for s, p in sizes if s >= 2**30 and p.startswith("rw")) / 2**30:.1f} GiB')
PY
wait $BP
cat /work/prof/$L.smaps.out
