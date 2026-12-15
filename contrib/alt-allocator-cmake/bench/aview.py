#!/usr/bin/env python3
"""aview.py <label> [percent limit] : compact inclusive view of allocator and kernel memory-management symbols of /work/prof/<label>.data"""
import sys, subprocess, re
label = sys.argv[1]; lim = sys.argv[2] if len(sys.argv) > 2 else '0.5'
out = subprocess.run(['sudo', 'perf', 'report', '-f', '-i', f'/work/prof/{label}.data', '--children', '-g', 'none', '--percent-limit', lim, '--stdio'],
                     capture_output=True, text=True).stdout
user = re.compile(r'^(tcmalloc::|absl::|mi_|_mi_|snmalloc::|sn_|abc::|micron::|fib_alt_|je_|jemalloc::|Allocator<|operator new|operator delete|malloc|free|realloc|calloc|posix_memalign|aligned_alloc|syscall|mem(cpy|move|set)|__mem|TcmallocSlab|TCMallocInternal|Memory::|CurrentMemoryTracker|MemoryTracker|AllocatorWithMemoryTracking|pthread_mutex|__pthread_mutex|__lock|__unlock|__futex|__wait|__wake|madvise|mmap|munmap|mremap|sched_yield|rp|_rp|nallocx|sdallocx|__libc_|a_cas|alloc_|__malloc|__bin|expand_heap)')
kern = re.compile(r'(futex|spin_lock|mmap|madvise|fault|clear_page|clear_huge|folio_zero|zap_|unmap|tlb|mremap|sched_yield|^schedule$|compact|rwsem|mmap_lock|rmqueue|free_unref|free_pages|alloc_pages|mm_cid|rseq|do_anonymous|huge_pmd|lru_|move_page|move_vma|copy_page)')
seen = {}
for line in out.splitlines():
    m = re.match(r'\s*([\d.]+)%\s+([\d.]+)%\s+\S+\s+(.+?)\s+\[([.k])\]\s+(.*)$', line)
    if not m: continue
    ch, self_, dso, kind, sym = float(m[1]), float(m[2]), m[3], m[4], m[5].strip()
    if (kind == '.' and user.match(sym)) or (kind == 'k' and kern.search(sym)):
        key = (kind, sym)
        a = seen.setdefault(key, [0.0, 0.0]); a[0] += ch; a[1] += self_
rows = sorted(seen.items(), key=lambda kv: -kv[1][0])
for (kind, sym), (ch, self_) in rows[:int(sys.argv[3]) if len(sys.argv) > 3 else 45]:
    print(f'{ch:6.2f}% {self_:6.2f}%  [{kind}] {sym[:105]}')
