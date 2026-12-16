#!/usr/bin/env python3
"""ClickBench-style allocator benchmark harness (runs on the benchmark machine).

Tests (one JSON line per measurement is appended to /work/results/<run>.jsonl):
  seq    The official ClickBench procedure for every query: restart the server, drop the page cache, run the query
         3 times with clickhouse-client --time (first cold, two hot). Per server instance: peak RSS, CPU time, page faults.
  hot    Every query N times in a row on one server instance, no restart (more samples of the hot time).
  qps    The official concurrent QPS test: C connections (default 10), each runs clickhouse-client per query over its own
         seeded permutation of the queries for D seconds.
  qpsh   The same permutations over persistent HTTP connections (no client start per query), any number of connections.
  load   INSERT INTO hits SELECT * FROM file('hits_*.parquet') into a fresh store, as in ClickBench.

A variant is a name from variants.json or variants.d/*.json: {"bin": "<suffix of /work/bin/clickhouse-*>", "env": {...},
"wrap": ["numactl", ...]}; "wrap" is a command to start the server with.

The first warm QPS test of a run is 3 to 4% faster than the same variant later in the run, so a discarded QPS test is
run before it (see --no-warmup), and report.py leaves the first test out in results recorded without that.
"""
import argparse
import hashlib
import http.client
import glob, json
import os
import random
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.parse

WORK = '/work'
BIN = f'{WORK}/bin'
CB = f'{WORK}/ClickBench/clickhouse'
RESULTS = f'{WORK}/results'
NPROC = os.cpu_count()

variants = {}
out_file = None
out_lock = threading.Lock()
warmup = False


def emit(rec):
    rec['ts'] = round(time.time(), 3)
    if warmup:
        rec['test'] = 'warmup_' + rec['test']  # recorded, but no report reads it
    with out_lock:
        out_file.write(json.dumps(rec) + '\n')
        out_file.flush()


def queries():
    with open(f'{CB}/queries.sql') as f:
        return [l.rstrip('\n') for l in f if l.strip()]


def binary(variant):
    return f"{BIN}/clickhouse-{variants[variant]['bin']}"


def client_binary():
    # The client is always the same binary, so that only the server differs between the variants.
    return f'{BIN}/chfixed'


def make_store(store):
    """A data directory with its own copy of the stock config, the ClickBench overrides, and private paths."""
    d = f'{WORK}/db/{store}'
    if os.path.exists(f'{d}/conf/config.xml'):
        return d
    os.makedirs(f'{d}/conf/config.d', exist_ok=True)
    os.makedirs(f'{d}/data/user_files', exist_ok=True)
    os.makedirs(f'{d}/log', exist_ok=True)
    for name in ('config.xml', 'users.xml'):
        text = open(f'{WORK}/ch/programs/server/{name}').read()
        text = text.replace('/var/lib/clickhouse/', f'{d}/data/').replace('/var/log/clickhouse-server/', f'{d}/log/')
        open(f'{d}/conf/{name}', 'w').write(text)
    # As in ClickBench/clickhouse/install.
    open(f'{d}/conf/config.d/eager_load.yaml', 'w').write(
        'async_load_databases: false\nmerge_tree:\n  primary_key_lazy_load: 0\n  columns_and_secondary_indices_sizes_lazy_calculation: 0\n')
    open(f'{d}/conf/config.d/quick_startup.yaml', 'w').write('quick_startup: true\n')
    return d


class Server:
    def __init__(self, variant, store, extra_env=None):
        self.variant = variant
        self.store = store
        self.dir = make_store(store)
        env = dict(os.environ)
        env['CLICKHOUSE_WATCHDOG_ENABLE'] = '0'
        env.update(variants[variant].get('env', {}))
        env.update(extra_env or {})
        log = open(f'{self.dir}/server.out', 'ab')
        self.proc = subprocess.Popen(variants[variant].get('wrap', []) + [binary(variant), 'server', '--config-file', f'{self.dir}/conf/config.xml'],
                                     cwd=self.dir, env=env, stdout=log, stderr=log, stdin=subprocess.DEVNULL, start_new_session=True)
        self.pid = self.proc.pid
        t0 = time.time()
        while True:
            if self.proc.poll() is not None:
                raise RuntimeError(f'server {variant} exited with {self.proc.returncode}, see {self.dir}/server.out and log/')
            r = subprocess.run([client_binary(), 'client', '--query', 'SELECT 1'], capture_output=True)
            if r.returncode == 0:
                break
            if time.time() - t0 > 600:
                self.kill()
                raise RuntimeError('server did not start in 600 s')
            time.sleep(0.05)
        self.startup = time.time() - t0

    def stats(self, rollup=True):
        """Peak RSS, CPU time and page faults of the server process so far; with `rollup`, also its transparent huge pages."""
        s = {}
        try:
            for line in open(f'/proc/{self.pid}/status'):
                k, _, v = line.partition(':')
                if k in ('VmHWM', 'VmRSS', 'RssAnon', 'RssFile', 'VmSize', 'Threads'):
                    s[k] = int(v.split()[0])
                if k in ('voluntary_ctxt_switches', 'nonvoluntary_ctxt_switches'):
                    s[k] = int(v.split()[0])
            f = open(f'/proc/{self.pid}/stat').read().rsplit(')', 1)[1].split()
            tck = os.sysconf('SC_CLK_TCK')
            s['minflt'] = int(f[7])
            s['majflt'] = int(f[9])
            s['utime'] = int(f[11]) / tck
            s['stime'] = int(f[12]) / tck
            # The walk of `smaps_rollup` takes the address-space lock of the server for reading, for 0.3 to 3 s under a load,
            # and changes the QPS by up to 20% (see "The memory sampler" in the README). So it is read before and after a
            # test, and not by the sampler during it (`sample_rollup`). BENCH_NO_ROLLUP=1, or "no_rollup": true in a variant,
            # leaves out every read.
            if rollup and not (os.environ.get('BENCH_NO_ROLLUP') or variants[self.variant].get('no_rollup')):
                thp = 0
                for line in open(f'/proc/{self.pid}/smaps_rollup'):
                    if line.startswith('AnonHugePages:'):
                        thp = int(line.split()[1])
                s['AnonHugePages'] = thp
        except OSError:
            pass
        return s

    def stop(self):
        if self.proc.poll() is None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.proc.wait(timeout=120)
            except subprocess.TimeoutExpired:
                self.kill()
        return self.proc.returncode

    def kill(self):
        try:
            os.killpg(self.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        self.proc.wait()


def drop_caches():
    subprocess.run('sync; echo 3 | sudo tee /proc/sys/vm/drop_caches > /dev/null', shell=True, check=True)


def run_client(query, comment=None, extra=()):
    """Like ClickBench/clickhouse/query: the time from --time on the last line of stderr; None on error."""
    cmd = [client_binary(), 'client', '--time', '--format=Pretty']
    if comment:
        cmd += ['--log_comment', comment]
    cmd += list(extra)
    r = subprocess.run(cmd, input=query.encode(), stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    if r.returncode != 0:
        return None
    try:
        return float(r.stderr.decode().strip().splitlines()[-1])
    except (ValueError, IndexError):
        return None


def client_query(query):
    r = subprocess.run([client_binary(), 'client', '--query', query], capture_output=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.decode()[-2000:])
    return r.stdout.decode()


def clean_system_logs(variant, store):
    """Drop the system log tables. Every server restart adds parts to them, and the official sequential test restarts the
    server for every query: without this the server startup time and the cold runs drift upwards along a run."""
    srv = Server(variant, store)
    try:
        for name in client_query("SELECT name FROM system.tables WHERE database = 'system' AND engine = 'MergeTree'").split():
            client_query(f'DROP TABLE IF EXISTS system.`{name}` SYNC')
    finally:
        srv.stop()


def test_seq(variant, rnd, store, tries=3, only=None):
    qs = queries()
    for qi, q in enumerate(qs):
        if only and qi not in only:
            continue
        drop_caches()
        srv = Server(variant, store)
        try:
            for t in range(tries):
                tm = run_client(q, f'ab:seq:{variant}:{rnd}:{qi}:{t}')
                emit({'test': 'seq', 'variant': variant, 'round': rnd, 'q': qi, 'try': t, 'time': tm})
            st = srv.stats()
        finally:
            srv.stop()
        emit({'test': 'seq_srv', 'variant': variant, 'round': rnd, 'q': qi, 'startup': round(srv.startup, 3), **st})


def test_hot(variant, rnd, store, tries=5, only=None):
    qs = queries()
    srv = Server(variant, store)
    try:
        for qi, q in enumerate(qs):
            if only and qi not in only:
                continue
            for t in range(tries):
                tm = run_client(q, f'ab:hot:{variant}:{rnd}:{qi}:{t}')
                emit({'test': 'hot', 'variant': variant, 'round': rnd, 'q': qi, 'try': t, 'time': tm})
        st = srv.stats()
    finally:
        srv.stop()
    emit({'test': 'hot_srv', 'variant': variant, 'round': rnd, **st})


def permutation(conn, nq, seed='clickbench'):
    # The same as in ClickBench lib/benchmark-common.sh (bench_concurrent_qps).
    seed_int = int.from_bytes(hashlib.sha256(f'{seed}-{conn}'.encode()).digest()[:8], 'big')
    r = random.Random(seed_int)
    xs = list(range(nq))
    r.shuffle(xs)
    return xs


def sample_rollup(variant):
    """Whether the sampler of a QPS test reads `smaps_rollup` too, as it always did until 2026-12-16: only on request
    (BENCH_SAMPLE_ROLLUP=1, or "sample_rollup": true in a variant), to measure what such a reader costs the server."""
    return bool(os.environ.get('BENCH_SAMPLE_ROLLUP') or variants[variant].get('sample_rollup'))


def sample_server(srv, stop_event, samples, period=1.0):
    rollup = sample_rollup(srv.variant)
    while not stop_event.wait(period):
        st = srv.stats(rollup=rollup)
        samples.append((time.time(), st.get('VmRSS', 0), st.get('utime', 0), st.get('stime', 0)))


def test_qps(variant, rnd, store, conns=10, duration=600, cold=True, use_http=False):
    qs = queries()
    nq = len(qs)
    if cold:
        drop_caches()
    srv = Server(variant, store)
    name = 'qpsh' if use_http else 'qps'
    ok = [0] * (conns + 1)
    err = [0] * (conns + 1)
    per_q = [[0, 0.0] for _ in range(nq)]
    plock = threading.Lock()
    st0 = srv.stats()
    t_start = time.time()
    deadline = t_start + duration

    def worker(c):
        perm = permutation(c, nq)
        idx = 0
        conn = None
        while time.time() < deadline:
            qi = perm[idx]
            t0 = time.time()
            good = False
            if use_http:
                try:
                    if conn is None:
                        conn = http.client.HTTPConnection('127.0.0.1', 8123, timeout=3600)
                    params = urllib.parse.urlencode({'default_format': 'Pretty', 'log_comment': f'ab:{name}:{variant}:{rnd}:{qi}:{c}'})
                    conn.request('POST', '/?' + params, body=qs[qi].encode())
                    resp = conn.getresponse()
                    resp.read()
                    good = resp.status == 200
                except (OSError, http.client.HTTPException):
                    conn = None
            else:
                good = run_client(qs[qi], f'ab:{name}:{variant}:{rnd}:{qi}:{c}') is not None
            dt = time.time() - t0
            if good:
                ok[c] += 1
                with plock:
                    per_q[qi][0] += 1
                    per_q[qi][1] += dt
            else:
                err[c] += 1
                time.sleep(0.01)
            idx = (idx + 1) % nq

    stop_event = threading.Event()
    samples = []
    sampler = threading.Thread(target=sample_server, args=(srv, stop_event, samples))
    sampler.start()
    threads = [threading.Thread(target=worker, args=(c,)) for c in range(1, conns + 1)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - t_start
    stop_event.set()
    sampler.join()
    st1 = srv.stats()
    srv.stop()
    total_ok, total_err = sum(ok), sum(err)
    rss = [s[1] for s in samples] or [0]
    emit({'test': name, 'variant': variant, 'round': rnd, 'conns': conns, 'duration': duration, 'cold': cold,
          'qps': total_ok / duration, 'ok': total_ok, 'err': total_err, 'elapsed': round(elapsed, 2),
          'rss_avg_kb': sum(rss) // len(rss), 'rss_max_kb': max(rss), 'hwm_kb': st1.get('VmHWM'),
          'utime': round(st1.get('utime', 0) - st0.get('utime', 0), 2), 'stime': round(st1.get('stime', 0) - st0.get('stime', 0), 2),
          'minflt': st1.get('minflt', 0) - st0.get('minflt', 0), 'thp_kb': st1.get('AnonHugePages'),
          'sampled_rollup': sample_rollup(variant) and st1.get('AnonHugePages') is not None,
          'per_q': [[n, round(s, 3)] for n, s in per_q]})


def load_data(srv):
    d = srv.dir
    client_query(open(f'{CB}/create.sql').read())
    for i in range(100):
        dst = f'{d}/data/user_files/hits_{i}.parquet'
        if not os.path.lexists(dst):
            os.symlink(f'{WORK}/data/hits_{i}.parquet', dst)
    t0 = time.time()
    r = subprocess.run([client_binary(), 'client', '--time', '--query', "INSERT INTO hits SELECT * FROM file('hits_*.parquet')",
                        '--max-insert-threads', str(NPROC // 4)], capture_output=True)
    if r.returncode != 0:
        raise RuntimeError(r.stderr.decode()[-2000:])
    return time.time() - t0


def test_load(variant, rnd):
    store = f'load_{variant}'
    shutil.rmtree(f'{WORK}/db/{store}', ignore_errors=True)
    drop_caches()
    srv = Server(variant, store)
    try:
        st0 = srv.stats()
        t = load_data(srv)
        st1 = srv.stats()
        size = int(client_query("SELECT total_bytes FROM system.tables WHERE name = 'hits' AND database = 'default'"))
        parts = int(client_query("SELECT count() FROM system.parts WHERE table = 'hits' AND active"))
    finally:
        srv.stop()
    shutil.rmtree(f'{WORK}/db/{store}', ignore_errors=True)
    emit({'test': 'load', 'variant': variant, 'round': rnd, 'time': round(t, 3), 'size': size, 'parts': parts,
          'hwm_kb': st1.get('VmHWM'), 'utime': round(st1.get('utime', 0) - st0.get('utime', 0), 2),
          'stime': round(st1.get('stime', 0) - st0.get('stime', 0), 2), 'minflt': st1.get('minflt', 0) - st0.get('minflt', 0)})


def prepare(variant, store):
    """Load the data once into the store that all the variants then query, and wait until the merges stop."""
    if os.path.exists(f'{WORK}/db/{store}/prepared'):
        return
    shutil.rmtree(f'{WORK}/db/{store}', ignore_errors=True)
    srv = Server(variant, store)
    try:
        t = load_data(srv)
        quiet = 0
        while quiet < 60:
            n = int(client_query('SELECT count() FROM system.merges'))
            quiet = 0 if n else quiet + 5
            time.sleep(5)
        parts = client_query("SELECT count(), sum(rows), sum(bytes_on_disk) FROM system.parts WHERE table = 'hits' AND active").strip()
    finally:
        srv.stop()
    subprocess.run('sync', shell=True)
    open(f'{WORK}/db/{store}/prepared', 'w').write(f'load {t:.1f} s; parts, rows, bytes: {parts}\n')
    print('prepared:', open(f'{WORK}/db/{store}/prepared').read())


def collect_query_log(variant, store, run):
    """Server-side metrics of the tagged queries, from system.query_log of the shared store."""
    srv = Server(variant, store)
    try:
        client_query('SYSTEM FLUSH LOGS query_log')
        out = client_query(
            "SELECT log_comment AS c, query_duration_ms AS ms, memory_usage AS mem, "
            "ProfileEvents['OSCPUVirtualTimeMicroseconds'] AS cpu, ProfileEvents['UserTimeMicroseconds'] AS user, "
            "ProfileEvents['SystemTimeMicroseconds'] AS sys, ProfileEvents['SoftPageFaults'] AS faults, "
            "ProfileEvents['OSCPUWaitMicroseconds'] AS wait "
            "FROM system.query_log WHERE type = 'QueryFinish' AND startsWith(log_comment, 'ab:') AND event_time >= now() - INTERVAL 2 DAY "
            "FORMAT JSONEachRow")
        open(f'{RESULTS}/{run}.query_log.jsonl', 'w').write(out)
        client_query('TRUNCATE TABLE IF EXISTS system.query_log')
    finally:
        srv.stop()


def load_variants():
    """variants.json plus every variants.d/*.json (one file per experiment series, so that parallel work does not collide)."""
    variants = json.load(open(f'{WORK}/bench/variants.json'))
    for path in sorted(glob.glob(f'{WORK}/bench/variants.d/*.json')):
        variants.update(json.load(open(path)))
    return variants


def main():
    global variants, out_file, warmup
    ap = argparse.ArgumentParser()
    ap.add_argument('--run', required=True, help='name of the run (output file)')
    ap.add_argument('--variants', required=True, help='comma-separated variant names')
    ap.add_argument('--tests', required=True, help='comma-separated: seq,hot,qps,qpsh,load,prepare')
    ap.add_argument('--rounds', type=int, default=1)
    ap.add_argument('--store', default='main')
    ap.add_argument('--conns', type=int, default=10)
    ap.add_argument('--duration', type=int, default=600)
    ap.add_argument('--warm', action='store_true', help='do not drop the page cache before the QPS test')
    ap.add_argument('--hot-tries', type=int, default=5)
    ap.add_argument('--only', default='', help='comma-separated query indexes (0-based) for seq and hot')
    ap.add_argument('--no-query-log', action='store_true')
    ap.add_argument('--no-warmup', action='store_true', help='do not run a discarded QPS test before the first QPS test of the run')
    ap.add_argument('--clean-logs', action='store_true', help='drop the system log tables before every test of every variant')
    args = ap.parse_args()

    variants = load_variants()
    names = args.variants.split(',')
    for v in names:
        if v not in variants:
            sys.exit(f'unknown variant {v}')
        if not os.path.exists(binary(v)):
            sys.exit(f'no binary for {v}: {binary(v)}')
    only = [int(x) for x in args.only.split(',') if x]
    os.makedirs(RESULTS, exist_ok=True)
    out_file = open(f'{RESULTS}/{args.run}.jsonl', 'a')
    tests = args.tests.split(',')
    emit({'test': 'start', 'args': sys.argv[1:]})

    if 'prepare' in tests:
        prepare(names[0], args.store)
        tests.remove('prepare')

    for rnd in range(args.rounds):
        # Rotate the order of the variants between the rounds, so that the position in the round does not favor anyone.
        order = names[rnd % len(names):] + names[:rnd % len(names)]
        for test in tests:
            if rnd == 0 and test in ('qps', 'qpsh') and not args.no_warmup:
                # The first QPS test of a run is 3 to 4% faster than the same variant later in the run (measured in 25 runs
                # on three machines; the later positions do not differ). A discarded test takes that position.
                warmup = True
                try:
                    test_qps(order[0], rnd, args.store, conns=args.conns, duration=args.duration, cold=not args.warm, use_http=(test == 'qpsh'))
                finally:
                    warmup = False
                print(f'{time.strftime("%H:%M:%S")} warm-up {test} {order[0]}', flush=True)
            for v in order:
                t0 = time.time()
                try:
                    if args.clean_logs:
                        clean_system_logs(v, args.store)
                    if test == 'seq':
                        test_seq(v, rnd, args.store, only=only)
                    elif test == 'hot':
                        test_hot(v, rnd, args.store, tries=args.hot_tries, only=only)
                    elif test == 'qps':
                        test_qps(v, rnd, args.store, conns=args.conns, duration=args.duration, cold=not args.warm)
                    elif test == 'qpsh':
                        test_qps(v, rnd, args.store, conns=args.conns, duration=args.duration, cold=not args.warm, use_http=True)
                    elif test == 'load':
                        test_load(v, rnd)
                    else:
                        sys.exit(f'unknown test {test}')
                except Exception as e:  # noqa: keep going with the other variants, but record the failure
                    emit({'test': test, 'variant': v, 'round': rnd, 'error': str(e)[-1500:]})
                    subprocess.run(['pkill', '-KILL', '-x', f"clickhouse-{variants[v]['bin']}"[:15]])
                    time.sleep(2)
                print(f'{time.strftime("%H:%M:%S")} round {rnd} {test} {v}: {time.time() - t0:.0f} s', flush=True)

    if not args.no_query_log and any(t in tests for t in ('seq', 'hot', 'qps', 'qpsh')):
        collect_query_log(names[0], args.store, args.run)


if __name__ == '__main__':
    main()
