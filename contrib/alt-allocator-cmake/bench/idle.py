#!/usr/bin/env python3
"""idle.py <variant> <label> [load s=60] [idle s=300] : memory of an idle server after a concurrent load (10 connections).
KHUGE_FAST=1 makes khugepaged scan the whole address space every 100 ms for the idle phase, which emulates a long idle time:
with `thp:always` it may collapse purged ranges back into huge pages (zero-filled), so RSS can grow while the server does nothing.
KHUGE_FAST=2: the same from the start of the load (emulates a server that has been under this load for hours).
KHUGE_MAX_PTES_NONE=<n>: khugepaged/max_ptes_none for the time of the test (default 511: a range with one resident page is
collapsed into a huge page; 0: only fully resident ranges are)."""
import sys, os, json, time, threading, subprocess
sys.path.insert(0, '/work/bench')
import bench
variant, label = sys.argv[1], sys.argv[2]
load_s = int(sys.argv[3]) if len(sys.argv) > 3 else 60
idle_s = int(sys.argv[4]) if len(sys.argv) > 4 else 300
bench.variants = bench.load_variants()
bench.out_file = open(f'/work/results/idle_{label}.jsonl', 'w')
K = '/sys/kernel/mm/transparent_hugepage/khugepaged'
FAST = {'scan_sleep_millisecs': '100', 'alloc_sleep_millisecs': '100', 'pages_to_scan': '100000000'}

def sysfs_set(name, value):
    subprocess.run(['sudo', 'tee', f'{K}/{name}'], input=value.encode(), stdout=subprocess.DEVNULL, check=True)

def khuge():
    return {n: open(f'{K}/{n}').read().strip() for n in ('scan_sleep_millisecs', 'alloc_sleep_millisecs', 'pages_to_scan', 'max_ptes_none', 'pages_collapsed', 'full_scans')}

saved = None
k0 = khuge()
mode = os.environ.get('KHUGE_FAST', '0')
ptes = os.environ.get('KHUGE_MAX_PTES_NONE')

def apply_khuge():
    global saved
    saved = {n: k0[n] for n in list(FAST) + ['max_ptes_none']}
    for n, v in FAST.items(): sysfs_set(n, v)
    if ptes is not None: sysfs_set('max_ptes_none', ptes)

def restore_khuge():
    if saved:
        for n, v in saved.items(): sysfs_set(n, v)

import atexit
atexit.register(restore_khuge)
if ptes is not None and mode == '0':
    saved = {'max_ptes_none': k0['max_ptes_none']}; sysfs_set('max_ptes_none', ptes)
if mode == '2':
    apply_khuge()
qs = bench.queries()
srv = bench.Server(variant, 'main')
deadline = time.time() + load_s
done = [0] * 11
def worker(c):
    perm = bench.permutation(c, len(qs)); i = 0
    while time.time() < deadline:
        if bench.run_client(qs[perm[i]], f'ab:idle:{variant}:{c}') is not None:
            done[c] += 1
        i = (i + 1) % len(qs)
ts = [threading.Thread(target=worker, args=(c,)) for c in range(1, 11)]
for t in ts: t.start()
peak = 0; load_rss = []
while any(t.is_alive() for t in ts):
    time.sleep(1); r = srv.stats(rollup=False).get('VmRSS', 0); peak = max(peak, r); load_rss.append(r)
for t in ts: t.join()
if mode == '1':
    apply_khuge()
series = []
t0 = time.time()
try:
    while time.time() - t0 < idle_s:
        s = srv.stats()
        series.append((round(time.time() - t0), s.get('VmRSS', 0), s.get('RssAnon', 0), s.get('AnonHugePages', 0)))
        time.sleep(5)
finally:
    if saved:
        for n, v in saved.items(): sysfs_set(n, v)
k1 = khuge()
srv.stop()
rec = {'test': 'idle', 'variant': variant, 'label': label, 'qps': sum(done) / load_s, 'peak_rss_kb': peak, 'fast': mode, 'max_ptes_none': ptes or k0['max_ptes_none'],
       'load_rss_avg_kb': sum(load_rss) // max(len(load_rss), 1),
       'collapsed': int(k1['pages_collapsed']) - int(k0['pages_collapsed']), 'full_scans': int(k1['full_scans']) - int(k0['full_scans']), 'series': series}
bench.emit(rec)
g = lambda kb: f'{kb / 1048576:.1f}'
pick = sorted({min(series, key=lambda x: abs(x[0] - t)) for t in (0, 5, 10, 30, 60, 120, 180, 240, 100000)})
print(f"== {label}: {variant}, QPS {rec['qps']:.1f}, RSS under load avg {g(rec['load_rss_avg_kb'])} peak {g(peak)} GB, khugepaged mode {mode}, max_ptes_none {rec['max_ptes_none']}: collapsed {rec['collapsed']} huge pages, {rec['full_scans']} full scans")
print('   t s      : ' + ' '.join(f'{x[0]:>6}' for x in pick))
print('   RSS GB   : ' + ' '.join(f'{g(x[1]):>6}' for x in pick))
print('   anon GB  : ' + ' '.join(f'{g(x[2]):>6}' for x in pick))
print('   THP GB   : ' + ' '.join(f'{g(x[3]):>6}' for x in pick))
