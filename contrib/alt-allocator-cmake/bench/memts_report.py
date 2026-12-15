#!/usr/bin/env python3
"""memts_report.py <run> [--step S] [--ext] | --summary : what the RSS consists of over time, from memts.py.
--summary: one line per record instead: the peak and the average RSS during the test, the page faults, and the allocator
statistics (allocated, small, large, active, dirty, metadata, thread caches) at the last sample (the settled state) and
averaged over the test.
Per record: the series at steps of S seconds (default 0.5): anonymous RSS (max inside the step), and from the nearest
allocator sample: allocated, active, dirty (pages * page size), metadata, resident, mapped, retained, tcache_bytes;
then the same at the moment of the peak RSS. --ext also prints the dirty extents by size class at the peak."""
import json, sys, bisect
run = sys.argv[1]
step = 0.5
show_ext = '--ext' in sys.argv
if '--step' in sys.argv: step = float(sys.argv[sys.argv.index('--step') + 1])
G = 1048576.0  # kB -> GiB
B = float(1 << 30)


def near(js, t):
    ts = [x[0] for x in js]
    i = bisect.bisect_left(ts, t)
    c = [j for j in (i - 1, i) if 0 <= j < len(js)]
    if not c: return None, None
    j = min(c, key=lambda k: abs(ts[k] - t))
    return js[j][0], js[j][1]


def chrow(chs, t):
    if not chs: return ''
    c = min(chs, key=lambda x: abs(x[0] - t))
    return ' | %7.2f %7.2f %7.2f %4d %5d' % (c[1] / B, c[2] / B, c[3] / B, c[4], c[5])


def row(t, anon, filekb, jt, j):
    if not j or 'error' in j:
        return '%7.2f %7.2f %6.2f  (no allocator sample)' % (t, anon / G, filekb / G)
    page = j.get('page', 4096)
    dirty = j.get('dirty_npages', 0) * page
    return '%7.2f %7.2f %6.2f | %7.2f %7.2f %7.2f %6.2f %7.2f %8.2f %8.2f %6.2f | %9d %9d %7d' % (
        t, anon / G, filekb / G, j.get('allocated', 0) / B, j.get('active', 0) / B, dirty / B, j.get('metadata', 0) / B,
        j.get('resident', 0) / B, j.get('mapped', 0) / B, j.get('retained', 0) / B, j.get('m_tcache_bytes', 0) / B,
        j.get('dirty_purged', 0), j.get('dirty_madvises', 0), j.get('bg_runs', 0))


def summary():
    import statistics as st
    names = ('allocated', 'small_allocated', 'large_allocated', 'active', 'dirty', 'metadata', 'm_tcache_bytes')
    head = ('alloc', 'small', 'large', 'active', 'dirty', 'meta', 'tcache')
    print('%-12s %-14s | %6s %6s %6s %6s | settled: %s | average over the test: %s' % (
        'variant', 'test', 'peak', 'avg', 'flt M', 'end', ' '.join('%6s' % h for h in head), ' '.join('%6s' % h for h in head)))
    for l in open(run if '/' in run else f'/work/results/{run}.jsonl'):
        r = json.loads(l)
        if r.get('test') != 'memts': continue
        js = [x for x in r['js'] if 'error' not in x[1]]
        rss = r['rss']
        mk = [m[0] for m in r['marks'] if m[1].endswith(' start') or m[1].endswith(' end')]
        t0, t1 = (mk[0], mk[-1]) if len(mk) >= 2 else (rss[0][0], rss[-1][0])
        inr = [x[1] for x in rss if t0 <= x[0] <= t1] or [x[1] for x in rss]
        jin = [x[1] for x in js if t0 <= x[0] <= t1]

        def val(j, k):
            return j.get('dirty_npages', 0) * j.get('page', 4096) if k == 'dirty' else j.get(k, 0)
        last = js[-1][1] if js else {}
        print('%-12s %-14s | %6.2f %6.2f %6.2f %6.2f |          %s |                        %s' % (
            r['variant'], r.get('label') or r['mode'], r['hwm_kb'] / G, st.mean(inr) / G, r['minflt'] / 1e6, rss[-1][1] / G,
            ' '.join('%6.2f' % (val(last, k) / B) for k in names),
            ' '.join('%6.2f' % (st.mean(val(j, k) for j in jin) / B if jin else 0) for k in names)))


if '--summary' in sys.argv:
    summary()
    sys.exit(0)

for l in open(run if '/' in run else f'/work/results/{run}.jsonl'):
    r = json.loads(l)
    if r.get('test') != 'memts': continue
    rss, js = r['rss'], [x for x in r['js'] if 'error' not in x[1]]
    chs = r.get('ch', [])
    print('== %s %s %s  %s  HWM %.2f GiB  faults %.2f M  utime %.0f stime %.0f  thp %s kB  settled RSS %.2f GiB' % (
        r['variant'], r['mode'], r.get('label', ''), r['res'], r['hwm_kb'] / G, r['minflt'] / 1e6, r['utime'], r['stime'], r.get('thp_kb'), r['rss_settled_kb'] / G))
    mk = r['marks']
    print('marks:', '  '.join('%.2f %s' % (t, s) for t, s in (mk if len(mk) <= 14 else mk[:3] + [[0, '...']] + mk[-3:])))
    pkt = max(rss, key=lambda x: x[1])[0]
    prev = [m for m in mk if m[0] <= pkt]; nxt = [m for m in mk if m[0] > pkt]
    print('the peak is at %.2f, after mark "%s" and before "%s"' % (pkt, prev[-1][1] if prev else '', nxt[0][1] if nxt else ''))
    print('%7s %7s %6s | %7s %7s %7s %6s %7s %8s %8s %6s | %9s %9s %7s' % ('t', 'anon', 'file', 'alloc', 'active', 'dirty', 'meta', 'resid', 'mapped', 'retained', 'tcache', 'purged,pg', 'madvises', 'bg runs') + (' | %7s %7s %7s %4s %5s' % ('tracker', 'queries', 'merges', 'nmrg', 'parts') if chs else ''))
    t = rss[0][0]; i = 0
    while i < len(rss):
        hi = t + step; best = None
        while i < len(rss) and rss[i][0] < hi:
            if best is None or rss[i][1] > best[1]: best = rss[i]
            i += 1
        if best:
            jt, j = near(js, best[0])
            print(row(best[0], best[1], best[2], jt, j) + chrow(chs, best[0]))
        t = hi
    pk = max(rss, key=lambda x: x[1])
    jt, j = near(js, pk[0])
    print('peak:'); print(row(pk[0], pk[1], pk[2], jt, j) + chrow(chs, pk[0]), ' (allocator sample at %.2f)' % (jt if jt is not None else -1))
    if j and 'error' not in j:
        page = j.get('page', 4096)
        print('  at the peak: anon RSS - active = %.2f GiB; active - allocated = %.2f GiB; dirty = %.2f GiB; small/large allocated = %.2f / %.2f GiB' % (
            pk[1] / G - j.get('active', 0) / B, (j.get('active', 0) - j.get('allocated', 0)) / B, j.get('dirty_npages', 0) * page / B,
            j.get('small_allocated', 0) / B, j.get('large_allocated', 0) / B))
        if j.get('arenas'):
            x = j['arenas']
            print('  arenas at the peak: %d; with threads %d (threads %d, max per arena %d); with >= 1 MiB active %d, >= 64 MiB active %d; with >= 1 MiB dirty %d, >= 64 MiB dirty %d; dirty in arenas without threads %.2f of %.2f GiB; active in arenas without threads %.2f GiB' % (
                x['n'], x['with_threads'], x['threads_total'], x['threads_max'], x['active_1m'], x['active_64m'], x['dirty_1m'], x['dirty_64m'],
                x['dirty_no_threads'] / B, x['dirty_total'] / B, x['active_no_threads'] / B))
            aj = [(t, s['arenas']) for t, s in js if s.get('arenas')]
            if aj:
                import statistics as st
                print('  over the whole series (median / max): arenas with >= 1 MiB dirty %d / %d; with >= 64 MiB active %d / %d; dirty in arenas without threads %.2f / %.2f GiB; dirty total %.2f / %.2f GiB' % (
                    st.median(a['dirty_1m'] for _, a in aj), max(a['dirty_1m'] for _, a in aj), st.median(a['active_64m'] for _, a in aj), max(a['active_64m'] for _, a in aj),
                    st.median(a['dirty_no_threads'] for _, a in aj) / B, max(a['dirty_no_threads'] for _, a in aj) / B,
                    st.median(a['dirty_total'] for _, a in aj) / B, max(a['dirty_total'] for _, a in aj) / B))
        if show_ext and j.get('ext'):
            ext = sorted(((int(s), v) for s, v in j['ext'].items()), key=lambda x: -x[1][1])[:14]
            print('  dirty extents by size class at the peak (size: count, GiB):', '; '.join('%s: %d, %.2f' % (
                ('%.0fK' % (s / 1024) if s < 1 << 20 else '%.1fM' % (s / 1048576)), v[0], v[1] / B) for s, v in ext if v[1]))
            lg = sorted(((int(s), v) for s, v in j.get('large', {}).items()), key=lambda x: -x[1][0])[:14]
            print('  large allocations by size at the peak (size: live count, GiB):', '; '.join('%s: %d, %.2f' % (
                ('%.0fK' % (s / 1024) if s < 1 << 20 else '%.1fM' % (s / 1048576)), v[4], v[0] / B) for s, v in lg if v[0]))
    print()
