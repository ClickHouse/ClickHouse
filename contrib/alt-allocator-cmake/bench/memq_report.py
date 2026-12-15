#!/usr/bin/env python3
"""memq_report.py <run> [--base jemalloc] [--top N] : per-query peak RSS, page faults and time from memq.py, variants side by side.
For every (variant, query): the median over rounds and tries of the peak RSS (GiB), the growth of RSS over the baseline
before the try (peak - rss0), page faults (thousands) and time."""
import json, sys, statistics as st, collections
run = sys.argv[1]
base = 'jemalloc'
top = 0
a = sys.argv[2:]
while a:
    if a[0] == '--base': base = a[1]; a = a[2:]
    elif a[0] == '--top': top = int(a[1]); a = a[2:]
    else: a = a[1:]
G = 1048576.0
d = collections.defaultdict(lambda: collections.defaultdict(list))
srv = collections.defaultdict(list)
order = []
for l in open(run if '/' in run else f'/work/results/{run}.jsonl'):
    r = json.loads(l)
    if r.get('test') == 'memq':
        v = r['variant']
        if v not in order: order.append(v)
        d[v][r['q']].append(r)
    elif r.get('test') == 'memq_srv':
        srv[r['variant']].append(r)
others = [v for v in order if v != base]
med = lambda xs: st.median(xs) if xs else float('nan')
rows = []
for q in sorted(d[base]):
    row = [q]
    for v in [base] + others:
        rs = d[v].get(q, [])
        row.append((med([r['hwm_kb'] / G for r in rs]), med([(r['hwm_kb'] - r['rss0_kb']) / G for r in rs]),
                    med([r['minflt'] / 1e3 for r in rs]), med([r['time'] for r in rs if r['time'] is not None]),
                    max([r['hwm_kb'] / G for r in rs]) if rs else float('nan')))
    rows.append(row)
print('variants:', base, *others)
print('%3s | %s' % ('q', ' | '.join('%-44s' % (v + ': peak  max   grow  faults,k  time') for v in [base] + others)) + ' | d peak  d faults')
key = (lambda r: -(r[1][0] - r[2][0])) if (top and others) else (lambda r: r[0])
for row in sorted(rows, key=key)[:top or None]:
    s = '%3d | ' % row[0] + ' | '.join('%6.2f %6.2f %6.2f %8.0f %6.3f%10s' % (x[0], x[4], x[1], x[2], x[3], '') for x in row[1:])
    if others:
        s += ' | %+6.2f %+8.0f' % (row[2][0] - row[1][0], row[2][2] - row[1][2])
    print(s)
print()
for v in [base] + others:
    print('%-12s max of per-query median peaks %.2f GiB; max of all peaks %.2f GiB; sum of faults per pass %.2f M; sum of times %.3f s; server faults total: %s M' % (
        v, max(r[1 + ([base] + others).index(v)][0] for r in rows), max(r[1 + ([base] + others).index(v)][4] for r in rows),
        sum(r[1 + ([base] + others).index(v)][2] for r in rows) / 1e3, sum(r[1 + ([base] + others).index(v)][3] for r in rows),
        ', '.join('%.2f' % (x['minflt'] / 1e6) for x in srv[v])))
