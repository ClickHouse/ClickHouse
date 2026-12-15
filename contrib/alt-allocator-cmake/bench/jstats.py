#!/usr/bin/env python3
"""Snapshot of the allocator statistics of the running server: the text of `malloc_stats_print` from system.jemalloc_stats,
parsed up to the end of the "Merged arenas stats" section.

snapshot(full=True) -> dict:
  allocated, active, metadata, resident, mapped, retained      (bytes, the global line)
  bg_threads, bg_runs
  dirty_npages, dirty_sweeps, dirty_madvises, dirty_purged, muzzy_*   (pages, merged over the arenas)
  small_allocated, large_allocated, large_nmalloc, large_ndalloc, small_nmalloc, small_ndalloc
  m_<key>: the "key: value" lines of the merged section (active, mapped, retained, base, internal, tcache_bytes, resident, ...)
  page: page size of the allocator
  ext:   {size: [ndirty, dirty, nmuzzy, muzzy, nretained, retained]}  (full only; bytes)
  large: {size: [allocated, nmalloc, ndalloc, nrequests, curlextents]}  (full only)
python3 jstats.py [raw] prints a snapshot (or the raw text up to the per-arena sections).
"""
import http.client, json, re, sys, urllib.parse

_conn = None


def raw_text(timeout=120):
    global _conn
    for attempt in (0, 1):
        try:
            if _conn is None:
                _conn = http.client.HTTPConnection('127.0.0.1', 8123, timeout=timeout)
            _conn.request('POST', '/?' + urllib.parse.urlencode({'log_queries': 0}), body=b'SELECT stats FROM system.jemalloc_stats FORMAT TSVRaw')
            r = _conn.getresponse()
            body = r.read()
            if r.status != 200:
                raise RuntimeError(body[-500:].decode(errors='replace'))
            return body.decode(errors='replace')
        except (OSError, http.client.HTTPException):
            _conn = None
            if attempt:
                raise


def _ints(s):
    return [int(x) for x in re.findall(r'(?<![\w.])\d+(?![\w.])', s)]


def parse(text, full=True):
    cut = text.find('\narenas[')
    head = text if cut < 0 else text[:cut]
    d = {}
    m = re.search(r'Page size: (\d+)', head)
    if m: d['page'] = int(m.group(1))
    m = re.search(r'Allocated: (\d+), active: (\d+), metadata: (\d+) \(n_thp (\d+)[^)]*\), resident: (\d+), mapped: (\d+), retained: (\d+)', head)
    if m:
        for k, v in zip(('allocated', 'active', 'metadata', 'n_thp', 'resident', 'mapped', 'retained'), m.groups()):
            d[k] = int(v)
    m = re.search(r'Background threads: (\d+), num_runs: (\d+)', head)
    if m: d['bg_threads'], d['bg_runs'] = int(m.group(1)), int(m.group(2))
    mi = head.find('Merged arenas stats:')
    merged = head[mi:] if mi >= 0 else ''
    section = None
    ext, large = {}, {}
    for line in merged.split('\n'):
        s = line.strip()
        if not s:
            continue
        if s.startswith('bins:'): section = 'bins'; continue
        if s.startswith('large:') and 'size' in s and 'ind' in s: section = 'large'; continue
        if s.startswith('extents:'): section = 'ext'; continue
        if s.startswith('hpa') or s.startswith('HPA') or s.startswith('In hpa'): section = 'hpa'; continue
        if section is None:
            m = re.match(r'(dirty|muzzy):\s+(\S+)\s+(\d+)\s+(\d+)\s+(\d+)\s+(\d+)', s)
            if m:
                p = m.group(1)
                d[p + '_npages'], d[p + '_sweeps'], d[p + '_madvises'], d[p + '_purged'] = (int(m.group(i)) for i in (3, 4, 5, 6))
                continue
            m = re.match(r'(small|large|total):\s+(\d+)\s+(\d+)\s+\d+\s+(\d+)\s+\d+\s+(\d+)', s)
            if m:
                p = m.group(1)
                d[p + '_allocated'], d[p + '_nmalloc'], d[p + '_ndalloc'], d[p + '_nrequests'] = (int(m.group(i)) for i in (2, 3, 4, 5))
                continue
            m = re.match(r'([a-z_]+):\s+(\d+)$', s)
            if m:
                d['m_' + m.group(1)] = int(m.group(2))
                continue
        elif full and section == 'large':
            v = _ints(s)
            # size ind allocated nmalloc (#/sec) ndalloc (#/sec) nrequests (#/sec) curlextents
            if len(v) >= 9 and not s.startswith('-'):
                large[v[0]] = [v[2], v[3], v[5], v[7], v[9] if len(v) > 9 else v[-1]]
        elif full and section == 'ext':
            v = _ints(s)
            # size ind ndirty dirty nmuzzy muzzy nretained retained ntotal total
            if len(v) >= 10 and not s.startswith('-'):
                ext[v[0]] = v[2:8]
    if full:
        d['ext'] = ext
        d['large'] = large
    return d


def per_arena(text):
    """[(arena index, assigned threads, active bytes, dirty pages)] from the per-arena sections."""
    out = []
    for m in re.finditer(r'\narenas\[(\d+)\]:\n(.*?)(?=\narenas\[|\Z)', text, re.S):
        body = m.group(2)[:3000]
        t = re.search(r'assigned threads: (\d+)', body)
        d = re.search(r'\n\s*dirty:\s+\S+\s+(\d+)', body)
        a = re.search(r'\nactive:\s+(\d+)', body)
        out.append((int(m.group(1)), int(t.group(1)) if t else 0, int(a.group(1)) if a else 0, int(d.group(1)) if d else 0))
    return out


def arena_summary(text, page):
    """How the memory is spread over the arenas: counts of arenas with threads / active / dirty memory, and the totals."""
    pa = per_arena(text)
    mib = 1 << 20
    return {
        'n': len(pa),
        'with_threads': sum(1 for x in pa if x[1] > 0),
        'threads_total': sum(x[1] for x in pa),
        'threads_max': max([x[1] for x in pa] or [0]),
        'active_1m': sum(1 for x in pa if x[2] >= mib),
        'active_64m': sum(1 for x in pa if x[2] >= 64 * mib),
        'dirty_1m': sum(1 for x in pa if x[3] * page >= mib),
        'dirty_64m': sum(1 for x in pa if x[3] * page >= 64 * mib),
        'dirty_no_threads': sum(x[3] for x in pa if x[1] == 0) * page,
        'dirty_total': sum(x[3] for x in pa) * page,
        'active_no_threads': sum(x[2] for x in pa if x[1] == 0),
    }


def snapshot(full=True, arenas=False):
    t = raw_text()
    d = parse(t, full)
    if arenas:
        d['arenas'] = arena_summary(t, d.get('page', 4096))
    return d


if __name__ == '__main__':
    t = raw_text()
    if len(sys.argv) > 1 and sys.argv[1] == 'raw':
        cut = t.find('\narenas[')
        print(t if cut < 0 else t[:cut])
        print('total length', len(t), file=sys.stderr)
    else:
        print(json.dumps(parse(t), indent=1)[:6000])
