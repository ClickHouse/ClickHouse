#!/usr/bin/env python3
"""vmq.py <run> <variant> <round> <duration s> [connections=10] [http] : the concurrent QPS test (warm page cache), plain (no perf;
"http": over persistent HTTP connections),
with the deltas of the NUMA balancing counters of /proc/vmstat over the test, from the start of the server to its stop.
Appends to /work/results/<run>.jsonl: the row of the test, then a row {"test": "vmstat", ...}."""
import sys, json
sys.path.insert(0, '/work/bench')
import bench
run, variant, rnd, duration = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
conns = int(sys.argv[5]) if len(sys.argv) > 5 else 10
use_http = len(sys.argv) > 6 and sys.argv[6] == 'http'
KEYS = ('numa_pte_updates', 'numa_hint_faults', 'numa_hint_faults_local', 'numa_pages_migrated', 'pgmigrate_success')


def snap():
    d = dict(line.split() for line in open('/proc/vmstat'))
    return {k: int(d.get(k, 0)) for k in KEYS}


bench.variants = bench.load_variants()
bench.out_file = open(f'/work/results/{run}.jsonl', 'a')
before = snap()
bench.test_qps(variant, rnd, 'main', conns=conns, duration=duration, cold=False, use_http=use_http)
after = snap()
row = {'test': 'vmstat', 'variant': variant, 'round': rnd, 'numa_balancing': int(open('/proc/sys/kernel/numa_balancing').read())}
row.update({k: after[k] - before[k] for k in KEYS})
bench.out_file.write(json.dumps(row) + '\n')
bench.out_file.close()
print(row, flush=True)
