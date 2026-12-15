#!/usr/bin/env python3
"""hotq.py <run> [<run> ...] : hot time of every query by variant (the minimum over the tries 2.. of all rounds of all the given
runs), in ms, and the ratio to the first variant; sorted by the absolute difference of the last variant to the first."""
import sys, json, collections
t = collections.defaultdict(lambda: collections.defaultdict(lambda: 1e9)); order = []
for run in sys.argv[1:]:
    for line in open(f'/work/results/{run}.jsonl'):
        r = json.loads(line)
        if r.get('test') != 'hot' or r.get('try', 0) < 1 or 'time' not in r: continue
        v = r['variant']
        if v not in order: order.append(v)
        t[r['q']][v] = min(t[r['q']][v], r['time'])
base, last = order[0], order[-1]
print('q    ' + ' '.join(f'{v[-14:]:>14}' for v in order) + '   ' + ' '.join(f'{v[-8:]:>8}' for v in order[1:]))
for q in sorted(t, key=lambda q: -(t[q][last] - t[q][base])):
    print(f'{q:<4} ' + ' '.join(f'{1000 * t[q][v]:14.0f}' for v in order) + '   ' + ' '.join(f'{t[q][v] / max(t[q][base], 1e-9):8.2f}' for v in order[1:]))
print('sum  ' + ' '.join(f'{1000 * sum(t[q][v] for q in t):14.0f}' for v in order))
