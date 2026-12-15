#!/usr/bin/env python3
"""memq.py --run NAME --variants a,b [--rounds N] [--tries T] [--only q,q] [--store main] [--jstats]

Memory of every query on a long-lived server, per variant: the peak RSS is reset before every try
(`echo 5 > /proc/<pid>/clear_refs`), so every try has its own peak; also page faults, CPU time and RSS before/after.
With --jstats a snapshot of the allocator statistics (system.jemalloc_stats) is taken before the first and after the
last try of every query (see jstats.py), which costs two extra queries per query.
One JSON line per try goes to /work/results/<run>.jsonl.
"""
import argparse, json, os, sys, time
sys.path.insert(0, '/work/bench')
import bench
import jstats


def reset_peak(pid):
    with open(f'/proc/{pid}/clear_refs', 'w') as f:
        f.write('5')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--run', required=True)
    ap.add_argument('--variants', required=True)
    ap.add_argument('--rounds', type=int, default=1)
    ap.add_argument('--tries', type=int, default=3)
    ap.add_argument('--only')
    ap.add_argument('--store', default='main')
    ap.add_argument('--jstats', action='store_true')
    ap.add_argument('--extra', action='append', default=[], help='extra argument for clickhouse-client, e.g. --extra=--max_threads=96')
    args = ap.parse_args()
    bench.variants = bench.load_variants()
    bench.out_file = open(f'/work/results/{args.run}.jsonl', 'a')
    names = args.variants.split(',')
    qs = bench.queries()
    only = [int(x) for x in args.only.split(',')] if args.only else range(len(qs))
    for rnd in range(args.rounds):
        order = names[rnd % len(names):] + names[:rnd % len(names)]
        for v in order:
            srv = bench.Server(v, args.store)
            try:
                st_start = srv.stats()
                for q in only:
                    j0 = jstats.snapshot() if args.jstats else None
                    for t in range(args.tries):
                        reset_peak(srv.pid)
                        st0 = srv.stats()
                        tm = bench.run_client(qs[q], f'ab:memq:{v}:{rnd}:{q}:{t}', extra=args.extra)
                        st1 = srv.stats()
                        bench.emit({'test': 'memq', 'variant': v, 'round': rnd, 'q': q, 'try': t, 'time': tm,
                                    'rss0_kb': st0.get('VmRSS'), 'hwm_kb': st1.get('VmHWM'), 'rss1_kb': st1.get('VmRSS'),
                                    'minflt': st1.get('minflt', 0) - st0.get('minflt', 0),
                                    'utime': round(st1.get('utime', 0) - st0.get('utime', 0), 2),
                                    'stime': round(st1.get('stime', 0) - st0.get('stime', 0), 2)})
                    if args.jstats:
                        j1 = jstats.snapshot()
                        bench.emit({'test': 'memq_j', 'variant': v, 'round': rnd, 'q': q, 'before': j0, 'after': j1})
                st_end = srv.stats()
                bench.emit({'test': 'memq_srv', 'variant': v, 'round': rnd,
                            'minflt': st_end.get('minflt', 0) - st_start.get('minflt', 0), 'rss_end_kb': st_end.get('VmRSS'),
                            'utime': round(st_end.get('utime', 0) - st_start.get('utime', 0), 2),
                            'stime': round(st_end.get('stime', 0) - st_start.get('stime', 0), 2)})
            finally:
                srv.stop()
            print(f'{time.strftime("%H:%M:%S")} round {rnd} memq {v}', flush=True)


if __name__ == '__main__':
    main()
