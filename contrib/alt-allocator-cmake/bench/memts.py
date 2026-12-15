#!/usr/bin/env python3
"""memts.py --run NAME --variant V --mode q:<n>[:<tries>] | hot[:<tries>] | load | qps:<seconds> [--period 0.02] [--jperiod 0.25] [--settle 8]

Time series of the memory of the server during one activity:
  q:<n>[:<tries>]  one ClickBench query, <tries> times in a row (default 5), after all the queries were run once (--warm)
  load             INSERT of the 100 parquet files into a fresh store (as the `load` test: page cache dropped first)
  qps:<seconds>    10 connections, a client per query, warm
Samples: RSS (anonymous and file) from /proc/<pid>/statm every --period seconds; the allocator statistics (jstats.py)
every --jperiod seconds. After the activity the sampling goes on for --settle seconds (what decays).
Output: /work/results/<run>.jsonl, one line: {'rss': [[t, anon_kb, file_kb]...], 'js': [[t, {...}]...], 'marks': [[t, label]...]}
"""
import argparse, json, os, shutil, sys, threading, time
sys.path.insert(0, '/work/bench')
import bench
import jstats

PAGE = os.sysconf('SC_PAGE_SIZE')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--run', required=True)
    ap.add_argument('--variant', required=True)
    ap.add_argument('--mode', required=True)
    ap.add_argument('--period', type=float, default=0.02)
    ap.add_argument('--jperiod', type=float, default=0.25)
    ap.add_argument('--settle', type=float, default=8)
    ap.add_argument('--chperiod', type=float, default=0.5)
    ap.add_argument('--warm', action='store_true', help='run every query once before a q: mode')
    ap.add_argument('--nofull', action='store_true', help='no size class tables in the allocator samples')
    ap.add_argument('--label', default='')
    ap.add_argument('--store', default='main')
    args = ap.parse_args()
    bench.variants = bench.load_variants()
    bench.out_file = open(f'/work/results/{args.run}.jsonl', 'a')
    v = args.variant
    mode = args.mode.split(':')
    qs = bench.queries()
    if mode[0] == 'load':
        store = f'load_{v}'
        shutil.rmtree(f'/work/db/{store}', ignore_errors=True)
        bench.drop_caches()
    else:
        store = args.store
    srv = bench.Server(v, store)
    rss, js, marks, ch = [], [], [], []
    stop = threading.Event()
    t00 = time.time()

    def mark(label):
        marks.append([round(time.time() - t00, 3), label])

    def rss_sampler():
        f = open(f'/proc/{srv.pid}/statm')
        while not stop.is_set():
            f.seek(0)
            p = f.read().split()
            res, shared = int(p[1]), int(p[2])
            rss.append([round(time.time() - t00, 3), (res - shared) * PAGE // 1024, shared * PAGE // 1024])
            time.sleep(args.period)

    def js_sampler():
        while not stop.is_set():
            t = time.time()
            try:
                js.append([round(t - t00, 3), jstats.snapshot(full=not args.nofull, arenas=True)])
            except Exception as e:  # noqa
                js.append([round(t - t00, 3), {'error': str(e)[-200:]}])
            dt = args.jperiod - (time.time() - t)
            if dt > 0:
                time.sleep(dt)

    def ch_sampler():
        # The server's own view: the memory tracker, the memory of the queries and of the merges.
        import http.client, urllib.parse
        q = ("SELECT (SELECT value FROM system.metrics WHERE metric = 'MemoryTracking'), "
             "(SELECT sum(memory_usage) FROM system.processes WHERE query NOT LIKE '%system.processes%'), "
             "(SELECT sum(memory_usage) FROM system.merges), (SELECT count() FROM system.merges), "
             "(SELECT count() FROM system.parts WHERE active AND table = 'hits') FORMAT TSV")
        conn = None
        while not stop.is_set():
            t = time.time()
            try:
                if conn is None:
                    conn = http.client.HTTPConnection('127.0.0.1', 8123, timeout=30)
                conn.request('POST', '/?' + urllib.parse.urlencode({'log_queries': 0}), body=q.encode())
                r = conn.getresponse(); body = r.read().decode().strip()
                if r.status == 200:
                    ch.append([round(t - t00, 3)] + [int(x) if x.lstrip('-').isdigit() else 0 for x in body.split('\t')])
            except Exception:  # noqa
                conn = None
            dt = args.chperiod - (time.time() - t)
            if dt > 0:
                time.sleep(dt)

    try:
        if mode[0] == 'q' and args.warm:
            for q in qs:
                bench.run_client(q, 'ab:memts:warm')
            time.sleep(7)  # let the dirty pages of the warm-up decay
        st0 = srv.stats()
        th = [threading.Thread(target=rss_sampler), threading.Thread(target=js_sampler), threading.Thread(target=ch_sampler)]
        for t in th: t.start()
        time.sleep(1)
        res = {}
        if mode[0] == 'q':
            q = int(mode[1]); tries = int(mode[2]) if len(mode) > 2 else 5
            times = []
            for i in range(tries):
                mark(f'q{q} try {i} start')
                times.append(bench.run_client(qs[q], f'ab:memts:{v}:{q}:{i}'))
                mark(f'q{q} try {i} end')
            res['times'] = times
        elif mode[0] == 'hot':
            # Like the `hot` test: every query <tries> times in a row, all the queries on one server.
            tries = int(mode[1]) if len(mode) > 1 else 5
            mark('hot start')
            tot = 0.0
            for q in range(len(qs)):
                best = None
                for i in range(tries):
                    tm = bench.run_client(qs[q], f'ab:memts:{v}:{q}:{i}')
                    if i and tm is not None and (best is None or tm < best): best = tm
                tot += best or 0
                mark(f'q{q}')
            mark('hot end')
            res['hot_sum'] = round(tot, 3)
        elif mode[0] == 'load':
            mark('load start')
            res['time'] = round(bench.load_data(srv), 3)
            mark('load end')
        elif mode[0] == 'qps':
            duration = float(mode[1])
            deadline = time.time() + duration
            done = [0] * 11

            def worker(c):
                perm = bench.permutation(c, len(qs)); i = 0
                while time.time() < deadline:
                    if bench.run_client(qs[perm[i]], f'ab:memts:{v}:{c}') is not None:
                        done[c] += 1
                    i = (i + 1) % len(qs)
            ws = [threading.Thread(target=worker, args=(c,)) for c in range(1, 11)]
            mark('qps start')
            for w in ws: w.start()
            for w in ws: w.join()
            mark('qps end')
            res['qps'] = sum(done) / duration
        st1 = srv.stats()
        time.sleep(args.settle)
        mark('settled')
        stop.set()
        for t in th: t.join()
        st2 = srv.stats()
        bench.emit({'test': 'memts', 'variant': v, 'mode': args.mode, 'label': args.label, 'res': res,
                    'hwm_kb': st1.get('VmHWM'), 'minflt': st1.get('minflt', 0) - st0.get('minflt', 0),
                    'utime': round(st1.get('utime', 0) - st0.get('utime', 0), 2), 'stime': round(st1.get('stime', 0) - st0.get('stime', 0), 2),
                    'thp_kb': st2.get('AnonHugePages'), 'rss_settled_kb': st2.get('VmRSS'),
                    'rss': rss, 'js': js, 'ch': ch, 'marks': marks})
    finally:
        stop.set()
        srv.stop()
        if mode[0] == 'load':
            shutil.rmtree(f'/work/db/{store}', ignore_errors=True)
    print(f'{time.strftime("%H:%M:%S")} memts {v} {args.mode} {res}', flush=True)


if __name__ == '__main__':
    main()
