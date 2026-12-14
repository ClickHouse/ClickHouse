#!/usr/bin/env python3
"""musl_rseq_shared_abi.py <contrib/musl dir> : let musl register the TLS symbol `__rseq_abi` (defined by tcmalloc, 32 bytes,
the original rseq ABI) as the rseq area of every thread, when musl is compiled with -DMUSL_RSEQ_AREA_IS_RSEQ_ABI.

Why: tcmalloc keeps the pointer to the per-CPU slabs in the 8 bytes around the start of its own `__rseq_abi`, and registers
that area itself. ClickHouse's musl registers an area inside `struct pthread` at thread start (the glibc 2.35+ ABI), so the
registration of tcmalloc fails with EINVAL and tcmalloc silently runs with per-thread caches. With this patch there is one
registration, of tcmalloc's area, and `__rseq_offset` / `__rseq_size` describe it for the other users (ClickHouse's PerCPU).
"""
import sys, pathlib, subprocess
root = pathlib.Path(sys.argv[1])
subprocess.check_call(['git', '-C', str(root), 'checkout', '--', 'src/internal/rseq.h', 'src/sched/rseq.c'])

p = root / 'src/internal/rseq.h'
t = p.read_text()
old = "static inline volatile struct k_rseq *__rseq_area(pthread_t self)\n{"
new = """#ifdef MUSL_RSEQ_AREA_IS_RSEQ_ABI
extern __thread volatile struct k_rseq __rseq_abi;
static inline volatile struct k_rseq *__rseq_area(pthread_t self)
{
	(void)self; /* always the calling thread */
	return &__rseq_abi;
}
#define __rseq_area_unused __rseq_area_in_pthread
#else
#define __rseq_area_unused __rseq_area
#endif
static inline volatile struct k_rseq *__rseq_area_unused(pthread_t self)
{"""
if 'MUSL_RSEQ_AREA_IS_RSEQ_ABI' not in t:
    assert old in t
    t = t.replace(old, new, 1)
    # keep the original function under another name in the patched configuration
    t = t.replace("#define __rseq_area_unused __rseq_area\n#endif", "#define __rseq_area_unused __rseq_area\n#endif", 1)
    p.write_text(t)

p = root / 'src/sched/rseq.c'
t = p.read_text()
old = "\trseq_feature_size = feature;\n"
new = """#ifdef MUSL_RSEQ_AREA_IS_RSEQ_ABI
	/* The shared `__rseq_abi` has the size of the original ABI. */
	__rseq_alloc_len = RSEQ_ORIG_SIZE;
	if (feature > RSEQ_ORIG_SIZE) feature = RSEQ_ORIG_SIZE;
#endif
	rseq_feature_size = feature;
"""
if 'MUSL_RSEQ_AREA_IS_RSEQ_ABI' not in t:
    assert old in t
    t = t.replace(old, new, 1)
    # Programs linked without tcmalloc (build tools such as llvm-tblgen) still need the symbol: tcmalloc's definition is strong.
    old = "void __rseq_init(pthread_t self)\n"
    assert old in t
    t = t.replace(old, """#ifdef MUSL_RSEQ_AREA_IS_RSEQ_ABI
__attribute__((__weak__, __aligned__(32))) __thread volatile struct k_rseq __rseq_abi;
#endif

""" + old, 1)
    p.write_text(t)
print('patched', root)
