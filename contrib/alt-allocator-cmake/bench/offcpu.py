#!/usr/bin/env python3
"""offcpu.py <seconds of the recording> < `perf script -F pid,tid,time,event,trace,ip,sym` of sched:sched_switch with call chains.
Blocked time of the threads of the busiest process by the reason they went off CPU (the call chain at the switch-out);
the time is from the switch-out to the next switch-in of the same thread, so it includes the time waiting for a CPU after the wake-up."""
import sys, re, collections, os
DEPTH = int(os.environ.get('OFFCPU_DEPTH', 2))
secs = float(sys.argv[1]); topn = int(sys.argv[2]) if len(sys.argv) > 2 else 28
hdr = re.compile(r'^\s*(-?\d+)/(-?\d+)\s+([\d.]+):\s+sched:sched_switch:\s+.*:(\d+) \[\d+\] (\S+) ==> .*:(\d+) \[\d+\]')
TC = [('TransferCache', 'InsertRange'), ('TransferCache', 'RemoveRange'), ('CentralFreeList', 'InsertRange'), ('CentralFreeList', 'RemoveRange'),
      ('HugePageAwareAllocator', ''), ('PageHeap', ''), ('do_malloc_pages', ''), ('do_free_pages', ''), ('InvokeHooksAndFreePages', ''), ('CpuCache', '')]

def simp(s):
    s = re.sub(r'<[^<>]*>', '', s); s = re.sub(r'<[^<>]*>', '', s); s = re.sub(r'<[^<>]*>', '', s); s = re.sub(r'\([^()]*\)', '', s)
    return s.replace('tcmalloc::tcmalloc_internal::', '').replace('DB::', '')[:70]

def classify(state, fr):
    j = ' | '.join(fr)
    if 'SlowLock' in j or 'SpinLockDelay' in j:
        # the lock is named by the two tcmalloc frames that take it
        i = max(k for k, f in enumerate(fr) if 'SlowLock' in f or 'SpinLockDelay' in f)
        return 'tcmalloc lock wait: ' + ' < '.join(simp(f)[:34 if DEPTH == 2 else 44] for f in fr[i + 1:i + 1 + DEPTH])
    if 'SystemAllocator' in j or 'HugePageAwareAllocator' in j or 'HugeCache' in j:
        why = 'preempted' if state.startswith('R') else 'kernel mmap_lock' if 'rwsem_down' in j else 'other'
        what = 'madvise (release)' if 'madvise' in j else 'mmap' if 'mmap' in j else 'page fault' if 'mem_abort' in j or 'page_fault' in j else 'other'
        return f'tcmalloc page heap lock HOLDER off CPU: in {what}, {why}'
    if 'malloc_mutex_lock_slow' in j or 'je_malloc_mutex' in j: return 'jemalloc lock'
    if state.startswith('R'): return 'preempted (runnable)'
    if 'rwsem_down' in j: return 'kernel mmap_lock (' + ('page fault' if 'page_fault' in j or 'mem_abort' in j else 'mmap/munmap/madvise') + ')'
    if 'futex' in j:
        if 'ExecutionThreadContext::wait' in j: return 'futex: pipeline executor: thread waits for a task'
        if 'PullingAsyncPipelineExecutor' in j or 'CompletedPipelineExecutor' in j: return 'futex: query thread waits for the pipeline'
        if 'ThreadPoolImpl' in j and 'worker' in j:
            u = [f for f in fr if 'futex' not in f and not f.startswith('__') and 'pthread' not in f and 'syscall' not in f and 'schedule' not in f and 'el0' not in f and 'invoke_syscall' not in f and 'do_el0' not in f and 'perf_trace' not in f and 'condition_variable' not in f and 'mutex' not in f.lower()]
            return 'futex: in a pool thread: ' + simp(u[0] if u else '?')
        u = [f for f in fr if 'futex' not in f and not f.startswith('__') and 'pthread' not in f and 'syscall' not in f and 'schedule' not in f and 'el0' not in f and 'invoke_syscall' not in f and 'perf_trace' not in f and 'condition_variable' not in f and 'mutex' not in f.lower()]
        return 'futex: ' + simp(u[0] if u else '?')
    for k in ('epoll', 'poll', 'nanosleep', 'read', 'recv', 'accept', 'wait4', 'pipe'):
        if k in j: return 'syscall wait: ' + k
    return 'other: ' + simp(fr[0] if fr else '?')

events = []; cur = None
for line in sys.stdin:
    m = hdr.match(line)
    if m:
        cur = [int(m.group(1)), float(m.group(3)), int(m.group(4)), m.group(5), int(m.group(6)), []]
        events.append(cur)
    elif cur is not None and line.strip():
        cur[5].append(line.strip().split(' ', 1)[-1])
byp = collections.Counter(e[0] for e in events)
tid2pid = {}
for pid, t, prev, state, nxt, fr in events: tid2pid[prev] = pid
srv = max((p for p in byp if p), key=lambda p: byp[p])
out = {}; tot = collections.Counter(); cnt = collections.Counter()
for pid, t, prev, state, nxt, fr in events:
    if nxt in out:
        t0, cat = out.pop(nxt); tot[cat] += t - t0; cnt[cat] += 1
    if pid == srv and prev: out[prev] = (t, classify(state, fr))
print(f'server pid {srv}: {byp[srv]} of {len(events)} switch-outs; blocked thread-seconds per second of wall time, by reason')
print(f'{"reason":80}{"s/s":>8}{"sleeps/s":>10}{"avg us":>9}')
for cat, x in tot.most_common(topn):
    W = 80 if DEPTH == 2 else 400
    print(f'{cat[:W]:{W}}{x / secs:8.2f}{cnt[cat] / secs:10.0f}{1e6 * x / cnt[cat]:9.0f}')
g = collections.Counter()
for cat, x in tot.items(): g[cat.split(':')[0]] += x
print('-- groups: ' + '; '.join(f'{k} {v / secs:.2f}' for k, v in g.most_common(8)))
