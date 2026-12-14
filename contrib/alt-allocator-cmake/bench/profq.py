#!/usr/bin/env python3
"""profq.py <variant> <label> <duration s> [connections=10] [freq=199] : system-wide profile of the concurrent QPS test (warm page cache).
Output in /work/prof/<label>.{data,stat,hw,jsonl}; view with aview.py / acmp.py (sample counts depend on the frequency)."""
import sys, subprocess, json, time, os
sys.path.insert(0, '/work/bench')
import bench
variant, label, duration = sys.argv[1], sys.argv[2], int(sys.argv[3])
conns = int(sys.argv[4]) if len(sys.argv) > 4 else 10
freq = sys.argv[5] if len(sys.argv) > 5 else '199'
P = f'/work/prof/{label}'
bench.variants = bench.load_variants()
bench.out_file = open(f'{P}.jsonl', 'w')
procs = []
if freq != '0':
    procs.append(subprocess.Popen(['sudo', 'perf', 'record', '-a', '-g', '-F', freq, '-o', f'{P}.data'], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
procs.append(subprocess.Popen(['sudo', 'perf', 'stat', '-a', '-x,', '-o', f'{P}.stat', '-e',
    'syscalls:sys_enter_madvise,syscalls:sys_enter_munmap,syscalls:sys_enter_mmap,syscalls:sys_enter_futex,syscalls:sys_enter_mremap,syscalls:sys_enter_sched_yield,page-faults,context-switches,cpu-migrations'],
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
HW = ('cycles,instructions,l2d_cache_lmiss_rd,ll_cache_miss_rd,remote_access,dtlb_walk,stalled-cycles-backend' if os.uname().machine == 'aarch64'
      else 'cycles,instructions,cache-misses,dTLB-load-misses')
procs.append(subprocess.Popen(['sudo', 'perf', 'stat', '-a', '-x,', '-o', f'{P}.hw', '-e', HW], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
time.sleep(1)
bench.test_qps(variant, 0, 'main', conns=conns, duration=duration, cold=False)
subprocess.run(['sudo', 'pkill', '-INT', '-x', 'perf'])
for p in procs: p.wait()
bench.out_file.close()
r = json.loads(open(f'{P}.jsonl').read().splitlines()[-1])
n = max(r['ok'], 1)
print(f"== {label}: variant {variant}, {conns} connections, {duration} s: QPS {r['qps']:.2f}, user {r['utime']:.0f} s ({r['utime']/n:.2f}/query), sys {r['stime']:.0f} s ({r['stime']/n:.3f}/query), "
      f"faults {r['minflt']/1e6:.1f} M, RSS avg {r['rss_avg_kb']/1048576:.1f} GB max {r['rss_max_kb']/1048576:.1f} GB, THP {(r.get('thp_kb') or 0)/1048576:.1f} GB")
def show(path, scale, fmt):
    out = []
    if not os.path.exists(path):
        return
    for line in open(path):
        f = line.strip().split(',')
        if len(f) > 2 and f[0][:1].isdigit() and not f[2].startswith('smmuv3'):
            out.append(f"{f[2].replace('syscalls:sys_enter_', '')}={fmt % (float(f[0]) / scale / n)}")
    print('   per query: ' + '  '.join(out))
show(f'{P}.stat', 1, '%.0f')
show(f'{P}.hw', 1e9, '%.3fB')
