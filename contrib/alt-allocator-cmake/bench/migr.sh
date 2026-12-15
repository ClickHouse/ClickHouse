#!/bin/bash
# [MIGR_EXTRA=--max_threads=N] migr.sh <variant> [passes=2] : how often the scheduler moves the server's threads between CPUs during the hot queries.
# Counts sched:sched_migrate_task for the whole machine (the server is the only load) over <passes> passes of the 43 queries.
V=${1:?variant}; P=${2:-2}
cd /work
python3 - "$V" "$P" <<'PY'
import sys, subprocess, time, json, re, os
sys.path.insert(0, '/work/bench')
import bench
v, passes = sys.argv[1], int(sys.argv[2])
extra = os.environ.get('MIGR_EXTRA', '').split()   # extra arguments for clickhouse-client, e.g. --max_threads=96
bench.variants = bench.load_variants()
bench.out_file = open('/work/results/migr.jsonl', 'a')
qs = bench.queries()
srv = bench.Server(v, 'main')
try:
    for q in qs: bench.run_client(q, 'ab:migr:warm', extra=extra)
    thr = ' '.join(extra) + ' / ' + bench.client_query("SELECT getSetting('max_threads'), value FROM system.server_settings WHERE name = 'max_thread_pool_size'").strip()
    st0 = srv.stats()
    perf = subprocess.Popen(['sudo', 'perf', 'stat', '-a', '-e', 'sched:sched_migrate_task,sched:sched_switch,context-switches,cpu-migrations', '-x', ','],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    time.sleep(0.5)
    t0 = time.time(); n = 0
    for _ in range(passes):
        for q in qs:
            bench.run_client(q, 'ab:migr', extra=extra); n += 1
    dt = time.time() - t0
    subprocess.run(['sudo', 'pkill', '-INT', '-x', 'perf'])
    out, err = perf.communicate(timeout=60)
    st1 = srv.stats()
    ev = {}
    for line in err.decode().splitlines():
        f = line.split(',')
        if len(f) > 2 and f[0].replace('.', '').isdigit():
            ev[f[2]] = float(f[0])
    rec = {'test': 'migr', 'variant': v, 'queries': n, 'seconds': round(dt, 2), 'max_threads': thr, 'events': ev,
           'utime': round(st1['utime'] - st0['utime'], 1), 'minflt': st1['minflt'] - st0['minflt'], 'threads': st1.get('Threads')}
    bench.emit(rec); print(json.dumps(rec))
finally:
    srv.stop()
PY
