#!/usr/bin/env python3
"""report.py <run>... [--base jemalloc] [--queries] [--keep-first] : summarize the JSONL results of bench.py.

Sequential test, per variant: the sum over the 43 queries of the hot time (ClickBench: min of tries 2 and 3; the median over
the rounds) and of the cold time (try 1), the geometric mean of the ratio to the base variant with the ClickBench shift of
10 ms, the server's CPU time (user, system), page faults and peak RSS (summed / maximum over the per-query server instances).
"""
import collections
import json
import math
import statistics
import sys

args = [a for a in sys.argv[1:] if not a.startswith('--')]
base = 'jemalloc'
if '--base' in sys.argv:
    base = sys.argv[sys.argv.index('--base') + 1]
    args.remove(base)
show_queries = '--queries' in sys.argv
keep_first = '--keep-first' in sys.argv

# The first warm QPS test of an invocation of bench.py is 3 to 4% faster than the same variant later (see README), so it is
# left out, unless bench.py has run a discarded warm-up test before it (records `warmup_*`) or `--keep-first` is given.
# Invocations in one file are told apart by the `start` record, or, in files written before it existed, by a round number
# that goes back or a test that repeats.
recs = []
skipped = []
for run in args:
    path = run if run.endswith('.jsonl') else f'/work/results/{run}.jsonl'
    first, warmed, seen, prev_round = True, False, set(), None
    for line in open(path):
        r = json.loads(line)
        if r['test'] == 'start':
            first, warmed, seen, prev_round = True, False, set(), None
            continue
        if r['test'].startswith('warmup_'):
            warmed = True
            continue
        if r['test'] == 'qps' and 'qps' in r and not r['cold']:
            key = (r['variant'], r['round'], r['conns'], r['duration'])
            if key in seen or (prev_round is not None and r['round'] < prev_round):
                first, warmed, seen = True, False, set()
            seen.add(key)
            prev_round = r['round']
            if first and not warmed and not keep_first:
                skipped.append(f"{r['variant']} {r['qps']:.2f}")
                first = False
                continue
            first = False
        recs.append(r)

order = []
for r in recs:
    if r['variant'] not in order:
        order.append(r['variant'])


def med(xs):
    xs = [x for x in xs if x is not None]
    return statistics.median(xs) if xs else None


def geomean(xs):
    return math.exp(sum(math.log(x) for x in xs) / len(xs)) if xs else float('nan')


def fmt(x, w=8, p=3):
    return f'{x:{w}.{p}f}' if x is not None else ' ' * (w - 1) + '-'


for r in recs:
    if 'error' in r:
        print('ERROR', r['test'], r['variant'], r['round'], r['error'][-300:].replace('\n', ' | '))

for test in ('seq', 'hot'):
    tries = collections.defaultdict(dict)   # (variant, round, q) -> {try: time}
    for r in recs:
        if r['test'] == test and 'error' not in r:
            tries[(r['variant'], r['round'], r['q'])][r['try']] = r['time']
    if not tries:
        continue
    hot = collections.defaultdict(list)     # (variant, q) -> per-round hot time
    cold = collections.defaultdict(list)
    failed = collections.Counter()
    for (v, rnd, q), t in tries.items():
        h = [x for k, x in t.items() if k > 0 and x is not None]
        if any(x is None for x in t.values()):
            failed[v] += 1
        if h:
            hot[(v, q)].append(min(h))
        if t.get(0) is not None:
            cold[(v, q)].append(t[0])
    qs = sorted({q for (_, q) in hot})
    srv = collections.defaultdict(lambda: collections.defaultdict(list))
    for r in recs:
        if r['test'] == test + '_srv':
            for k in ('utime', 'stime', 'minflt', 'VmHWM', 'startup'):
                if k in r:
                    srv[r['variant']][(r['round'], k)].append(r[k])
    rounds = len({rnd for (_, rnd, _) in tries})
    print(f'\n== {test}: {len(qs)} queries, {rounds} round(s); hot = median over rounds of min(tries 2..), base = {base}')
    print(f'{"variant":22} {"hot sum":>8} {"cold sum":>8} {"geomean":>8} {"faster":>6} {"slower":>6} {"user s":>8} {"sys s":>8} {"faults M":>8} {"HWM GB":>7} {"fail":>4}')
    for v in order:
        hs = {q: med(hot[(v, q)]) for q in qs if hot.get((v, q))}
        if not hs:
            continue
        cs = [med(cold[(v, q)]) for q in qs if cold.get((v, q))]
        ratios = [(hs[q] + 0.01) / (med(hot[(base, q)]) + 0.01) for q in hs if hot.get((base, q))]
        faster = sum(1 for x in ratios if x < 0.95)
        slower = sum(1 for x in ratios if x > 1.05)
        s = srv[v]
        def per_round(k, f):
            vals = [f(s[(rnd, k)]) for rnd in range(64) if (rnd, k) in s]
            return med(vals)
        print(f'{v:22} {fmt(sum(hs.values()))} {fmt(sum(cs)) if cs else "       -"} {fmt(geomean(ratios))} {faster:6} {slower:6} '
              f'{fmt(per_round("utime", sum), 8, 1)} {fmt(per_round("stime", sum), 8, 1)} '
              f'{fmt((per_round("minflt", sum) or 0) / 1e6, 8, 2)} {fmt((per_round("VmHWM", max) or 0) / 1048576, 7, 2)} {failed[v]:4}')
    if show_queries:
        print('\nper query hot time, s:')
        print('  q ' + ' '.join(f'{v[:10]:>10}' for v in order))
        for q in qs:
            print(f'{q:3} ' + ' '.join(fmt(med(hot.get((v, q), [])), 10) for v in order))

for test in ('qps', 'qpsh'):
    rows = collections.defaultdict(list)
    for r in recs:
        if r['test'] == test and 'error' not in r:
            rows[(r['variant'], r['conns'], r['duration'], r['cold'])].append(r)
    if not rows:
        continue
    print(f'\n== {test}: QPS (mean [min .. max] over rounds), base = {base}')
    if test == 'qps' and skipped:
        print(f'   left out as the first test of a run: {", ".join(skipped)}')
    print(f'{"variant":22} {"conns":>5} {"dur":>4} {"cold":>5} {"n":>2} {"QPS":>8} {"min":>8} {"max":>8} {"ratio":>6} {"err":>4} {"user s":>8} {"sys s":>8} {"faults M":>8} {"RSS avg":>7} {"RSS max":>7}')
    for (v, conns, dur, cold), rs in rows.items():
        q = [r['qps'] for r in rs]
        b = rows.get((base, conns, dur, cold))
        ratio = statistics.mean(q) / statistics.mean([r['qps'] for r in b]) if b else None
        print(f'{v:22} {conns:5} {dur:4} {str(cold):>5} {len(q):2} {statistics.mean(q):8.2f} {min(q):8.2f} {max(q):8.2f} {fmt(ratio, 6)} {sum(r["err"] for r in rs):4} '
              f'{statistics.mean(r["utime"] for r in rs):8.0f} {statistics.mean(r["stime"] for r in rs):8.0f} {statistics.mean(r["minflt"] for r in rs) / 1e6:8.1f} '
              f'{statistics.mean(r["rss_avg_kb"] for r in rs) / 1048576:7.1f} {max(r["rss_max_kb"] for r in rs) / 1048576:7.1f}')

rows = collections.defaultdict(list)
for r in recs:
    if r['test'] == 'load' and 'error' not in r:
        rows[r['variant']].append(r)
if rows:
    print(f'\n== load: INSERT of 100 parquet files (mean over rounds), base = {base}')
    print(f'{"variant":22} {"n":>2} {"time s":>8} {"min":>8} {"ratio":>6} {"user s":>8} {"sys s":>8} {"faults M":>8} {"HWM GB":>7} {"parts":>5}')
    for v, rs in rows.items():
        t = [r['time'] for r in rs]
        b = rows.get(base)
        ratio = statistics.mean(t) / statistics.mean([r['time'] for r in b]) if b else None
        print(f'{v:22} {len(t):2} {statistics.mean(t):8.2f} {min(t):8.2f} {fmt(ratio, 6)} {statistics.mean(r["utime"] for r in rs):8.0f} {statistics.mean(r["stime"] for r in rs):8.0f} '
              f'{statistics.mean(r["minflt"] for r in rs) / 1e6:8.1f} {max(r["hwm_kb"] for r in rs) / 1048576:7.1f} {statistics.mean(r["parts"] for r in rs):5.0f}')
