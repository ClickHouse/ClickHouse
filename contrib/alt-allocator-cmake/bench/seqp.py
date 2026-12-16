#!/usr/bin/env python3
"""seqp.py <run> <connections> <variant>... : QPS tests over persistent HTTP connections, 60 s each, in the given order inside
ONE process (as `bench.py` runs them), without a discarded test. To tell the state that a test leaves in the process of the
harness from the state it leaves in the system (`vmq.py` runs one test per process)."""
import sys
sys.path.insert(0, '/work/bench')
import bench
run, conns = sys.argv[1], int(sys.argv[2])
bench.variants = bench.load_variants()
bench.out_file = open(f'/work/results/{run}.jsonl', 'a')
for i, v in enumerate(sys.argv[3:]):
    bench.test_qps(v, i, 'main', conns=conns, duration=60, cold=False, use_http=True)
bench.out_file.close()
