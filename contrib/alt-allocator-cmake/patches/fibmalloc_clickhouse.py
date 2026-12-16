#!/usr/bin/env python3
"""fibmalloc_clickhouse.py <fibmalloc checkout (a7d1b6729e15)> <output directory> : the include tree of fibmalloc for ClickHouse.

Runs `scripts/standalone.py --headers-only --prefix <output directory>` of the checkout (it puts the `micron` library at the
commit that fibmalloc pins and fibmalloc itself into one include tree; a checkout of `micron` next to the fibmalloc checkout
is used when it has that commit, otherwise the commit is fetched) and patches the result. The script starts from the files
of the checkout every time. The output directory is the `ALT_ALLOCATOR_SOURCE_DIR` of the ClickHouse build.

Build fix, always applied:
  - `micron/simd/__bits/__neon_aes.hpp`: with clang on AArch64 and AES enabled (`-march=...+crypto`, as in ClickHouse) the header
    calls `__builtin_neon_vaeseq_v` and three more builtins that clang does not have. The allocator does not use these functions.

Everything else is behind compile definitions (`-DALT_ALLOCATOR_DEFINES="A=1;B=2"`); without them the object file of
`fibmalloc_shim.cpp` is the same, byte for byte, as with the unpatched headers.

A request above 256 KiB is a mapping of its own in fibmalloc ("direct"), in a slice of one address space reservation: made
accessible with `mprotect`, given back by mapping the slice inaccessible again. A thread keeps one freed mapping per power of
two; a mapping freed by another thread waits in the inbox of the thread that made it.

FIB_CH_DIRECT_CACHE_SLOTS=N [FIB_CH_DIRECT_CACHE_BYTES=<bytes>, default 1 GiB]
  - a thread keeps up to N freed mappings per power of two, within the byte limit, and reuses the most recently freed one
    that is large enough; the oldest one leaves when a bin or the limit is full.
FIB_CH_DIRECT_SHARED=1 [FIB_CH_DIRECT_SHARED_BYTES=<bytes>, default 8 GiB] (needs FIB_CH_DIRECT_CACHE_SLOTS)
  - a pool of freed mappings for all threads: a stack per capacity class (16 classes per power of two, 256 KiB to 4 GiB)
    under a lock that sleeps in the kernel (a futex), limited by the bytes it holds. It receives the mappings freed by a
    thread that did not make them (instead of the inbox of the owner), the ones that the cache of a thread has no room for,
    those above 128 MiB, and the cache of a thread that exits. The thread that takes a mapping becomes its owner.
    The pool never shrinks by itself: an idle server keeps what the pool holds.
FIB_CH_NUMA=1 (needs FIB_CH_DIRECT_SHARED)
  - a mapping remembers the NUMA node of the thread that made it (`getcpu`); there is a pool per node, a thread takes
    mappings only from the pool of the node it runs on and does not reuse a cached mapping of another node.
FIB_CH_NUMA_ARENAS=1 [FIB_CH_NUMA_ARENAS_POLL=N, default 256] (needs FIB_CH_NUMA)
  - an arena (the state of a thread: its windows of blocks up to 256 KiB, its caches) belongs to the NUMA node of the
    thread that made it. Once in N calls a thread asks where it runs (`getcpu`); when the scheduler has moved it to
    another node, it gives the arena back as an exiting thread does and claims an arena of the new node. Stock: a
    thread keeps its arena for life, with the memory that it first touched on the node where it ran then.
FIB_CH_NO_EXTERNAL=1
  - `abc::query_size` (the usable size of a block, also used by `abc::realloc`) does not look into the list of external
    ranges, which is under one global spin lock. ClickHouse registers no external ranges, and it asks for the size of a block
    on every `delete` without a size.
FIB_CH_INBOX_SLOTS=N (a power of two; stock: 64)
  - the size of the lock-free inbox of an arena, where the other threads put the blocks of the arena that they free. When
    it is full, a free goes to a list under a spin lock of the arena, and the owner empties the inbox only by one or two
    entries per call of its own. ClickHouse frees the closures of the jobs of a pipeline in the threads that ran them, all
    at once, and they were all allocated by the thread that scheduled them.
FIB_CH_MADVISE_RELEASE=1
  - a slice of the reservation is given back with `madvise(MADV_DONTNEED)` and stays accessible, and a slice that is
    accessible already is used again without a system call (stock: `mmap(PROT_NONE)` over the slice, and `mprotect` at the
    next use; both take the lock of the address space for writing). The inaccessible guard after a block is not
    guaranteed any more: a slice can be accessible further than the block that is in it now.
FIB_CH_STATS=1
  - counters by size bin (`fib_ch_stats`): mappings taken from a cache or a pool, mapped, freed by the owner and by other
    threads, unmapped, mapped outside the reservation, windows mapped and unmapped; with those of the shim (`realloc`,
    `calloc`) they are printed when the process exits and are read from a running server by `bench/fibstats.py`.

Options of fibmalloc itself that matter for ClickHouse:
MICRON_ABC_VA_RESERVE_SIZE=<bytes> (stock: 256 GiB)
  - the address space reservation. A direct mapping takes at least 2 MiB of it, however small, so 256 GiB are used up by
    the blocks of a few concurrent queries; the mappings after that are made outside the reservation, with three system
    calls each and a global spin lock for the index of such mappings.
FIBMALLOC_RETAIN_BYTES_PER_WORKER=<bytes> (stock: 24 MiB on x86-64, 0 elsewhere)
  - how many empty 2 MiB windows (the regions for blocks of 4 KiB to 256 KiB) a thread keeps above the first nine.

`FIB_CH_REALLOC_IN_PLACE=1` is in `fibmalloc_shim.cpp`: `realloc` keeps the block when the new size fits into it (the
`realloc` that fibmalloc exports for C always takes a new block and copies).
"""
import pathlib
import subprocess
import sys

checkout = pathlib.Path(sys.argv[1]).resolve()
root = pathlib.Path(sys.argv[2]).resolve()
subprocess.check_call([sys.executable, '-I', str(checkout / 'scripts/standalone.py'), '--headers-only', '--prefix', str(root)])

MICRON = root / 'include/micron'
FIB = MICRON / 'memory/allocation/abcmalloc'


def edit(path, old, new, count=1):
    text = path.read_text()
    assert text.count(old) == count, (str(path), old, text.count(old))
    path.write_text(text.replace(old, new))


# Build fix: the names and the argument types of the clang builtins.
for name, args in (('vaeseq', 'd, k'), ('vaesdq', 'd, k'), ('vaesmcq', 'd'), ('vaesimcq', 'd')):
    casted = ', '.join(f'(int8x16_t){a}' for a in args.split(', '))
    edit(MICRON / 'simd/__bits/__neon_aes.hpp',
         f"  return __builtin_neon_{name}_v({args}, 48);\n",
         f"  return (uint8x16_t)__builtin_neon_{name}_u8({casted}, 48);\n")

# FIB_CH_DIRECT_CACHE_SLOTS: several cached mappings per bin.
edit(FIB / 'arena.hpp',
     "  __fib_direct *large{}, *idle_direct{}, *retired_direct{}, *direct_cache[sizeof(usize) * 8]{};\n",
     "  __fib_direct *large{}, *idle_direct{}, *retired_direct{}, *direct_cache[sizeof(usize) * 8]{};\n"
     "#if defined(FIB_CH_DIRECT_CACHE_SLOTS)\n"
     "  static constexpr unsigned ch_direct_slots = FIB_CH_DIRECT_CACHE_SLOTS;\n"
     "#if defined(FIB_CH_DIRECT_CACHE_BYTES)\n"
     "  static constexpr usize ch_direct_budget = FIB_CH_DIRECT_CACHE_BYTES;\n"
     "#else\n"
     "  static constexpr usize ch_direct_budget = usize{ 1 } << 30;\n"
     "#endif\n"
     "  __fib_direct *ch_direct[sizeof(usize) * 8][ch_direct_slots]{};\n"
     "  unsigned ch_direct_count[sizeof(usize) * 8]{};\n"
     "  usize ch_direct_bytes{};\n"
     "#endif\n")

edit(FIB / 'arena.hpp',
     "  chunk\n"
     "  dedicated(usize size) noexcept\n"
     "  {\n"
     "    const auto index = bin(size);\n"
     "    auto *d = direct_cache[index];\n"
     "    if ( d ) {\n"
     "      direct_cache[index] = nullptr;\n"
     "      if ( d->capacity >= size ) {\n"
     "        micron::atom::store(&d->live, true, micron::atomic_release);\n"
     "        return { d->base, d->capacity };\n"
     "      }\n"
     "      drop_direct(*d);\n"
     "    }\n",
     "#if defined(FIB_CH_DIRECT_CACHE_SLOTS)\n"
     "  // ClickHouse: take the cached mapping at `at` out of its bin, keeping the order of the others (oldest first)\n"
     "  __fib_direct *\n"
     "  ch_direct_take(unsigned b, unsigned at) noexcept\n"
     "  {\n"
     "    auto *d = ch_direct[b][at];\n"
     "    for ( unsigned j = at + 1; j < ch_direct_count[b]; ++j ) ch_direct[b][j - 1] = ch_direct[b][j];\n"
     "    --ch_direct_count[b];\n"
     "    ch_direct_bytes -= d->bytes;\n"
     "    return d;\n"
     "  }\n"
     "\n"
     "  void\n"
     "  ch_direct_forget(__fib_direct &d) noexcept\n"
     "  {\n"
     "    const unsigned b = d.cache_bin;\n"
     "    for ( unsigned j = 0; j < ch_direct_count[b]; ++j )\n"
     "      if ( ch_direct[b][j] == &d ) {\n"
     "        ch_direct_take(b, j);\n"
     "        return;\n"
     "      }\n"
     "  }\n"
     "\n"
     "  // a mapping that the cache of this thread has no room for: to the pool of all threads, or back to the system\n"
     "  void\n"
     "  ch_direct_spill(__fib_direct &d) noexcept\n"
     "  {\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "    if ( __ch_shared_put(d) ) return;\n"
     "#endif\n"
     "    drop_direct(d);\n"
     "  }\n"
     "\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "public:\n"
     "  // a mapping freed by a thread that does not own it; `me` is the arena of that thread, if it has one\n"
     "  static bool\n"
     "  ch_release_foreign(__arena *me, __fib_direct &d, byte *p) noexcept\n"
     "  {\n"
     "    if ( p != d.base || !__atomic_exchange_n(&d.live, false, __ATOMIC_ACQ_REL) ) return false;\n"
     "    FIB_CH_COUNT(3, d.cache_bin);\n"
     "    if ( !d.frozen && __ch_shared_put(d) ) return true;\n"
     "    if ( me ) {\n"
     "      me->drop_direct(d);\n"
     "      return true;\n"
     "    }\n"
     "    FIB_CH_COUNT(4, d.cache_bin);\n"
     "    __fib_publish(d, false);\n"
     "    __fib_unback(d);\n"
     "    __fib_unmap(&d, sizeof(d));\n"
     "    return true;\n"
     "  }\n"
     "\n"
     "private:\n"
     "  // a thread that exits leaves nothing in its cache\n"
     "  void\n"
     "  ch_direct_flush() noexcept\n"
     "  {\n"
     "    for ( unsigned b = 0; b < sizeof(usize) * 8; ++b )\n"
     "      while ( ch_direct_count[b] ) ch_direct_spill(*ch_direct_take(b, ch_direct_count[b] - 1));\n"
     "  }\n"
     "#endif\n"
     "\n"
     "  // the freed mapping becomes the newest of its bin; the oldest ones leave when the bin or the budget is full\n"
     "  void\n"
     "  ch_direct_keep(__fib_direct &d) noexcept\n"
     "  {\n"
     "    const unsigned b = d.cache_bin;\n"
     "#if defined(FIB_CH_NUMA)\n"
     "    // the memory of the mapping is on another node: the thread has moved, or it frees a mapping of another thread\n"
     "    if ( d.ch_node != __ch_node() ) {\n"
     "      ch_direct_spill(d);\n"
     "      return;\n"
     "    }\n"
     "#endif\n"
     "    if ( d.bytes > ch_direct_budget ) {\n"
     "      ch_direct_spill(d);\n"
     "      return;\n"
     "    }\n"
     "    while ( ch_direct_count[b] && (ch_direct_count[b] == ch_direct_slots || ch_direct_bytes + d.bytes > ch_direct_budget) )\n"
     "      ch_direct_spill(*ch_direct_take(b, 0));\n"
     "    for ( unsigned other = sizeof(usize) * 8; ch_direct_bytes + d.bytes > ch_direct_budget && other-- > 0; )\n"
     "      while ( ch_direct_count[other] && ch_direct_bytes + d.bytes > ch_direct_budget ) ch_direct_spill(*ch_direct_take(other, 0));\n"
     "    ch_direct[b][ch_direct_count[b]++] = &d;\n"
     "    ch_direct_bytes += d.bytes;\n"
     "  }\n"
     "#endif\n"
     "\n"
     "  chunk\n"
     "  dedicated(usize size) noexcept\n"
     "  {\n"
     "    const auto index = bin(size);\n"
     "#if defined(FIB_CH_DIRECT_CACHE_SLOTS)\n"
     "#if defined(FIB_CH_NUMA)\n"
     "    const u8 node = __ch_node();\n"
     "#endif\n"
     "    // the most recently freed mapping of the bin that is large enough\n"
     "    for ( unsigned at = ch_direct_count[index]; at-- > 0; ) {\n"
     "#if defined(FIB_CH_NUMA)\n"
     "      if ( ch_direct[index][at]->ch_node != node ) continue;\n"
     "#endif\n"
     "      if ( ch_direct[index][at]->capacity >= size ) {\n"
     "        auto *cached = ch_direct_take(index, at);\n"
     "        micron::atom::store(&cached->live, true, micron::atomic_release);\n"
     "        return { cached->base, cached->capacity };\n"
     "      }\n"
     "    }\n"
     "    __fib_direct *d = nullptr;\n"
     "#else\n"
     "    auto *d = direct_cache[index];\n"
     "    if ( d ) {\n"
     "      direct_cache[index] = nullptr;\n"
     "      if ( d->capacity >= size ) {\n"
     "        micron::atom::store(&d->live, true, micron::atomic_release);\n"
     "        return { d->base, d->capacity };\n"
     "      }\n"
     "      drop_direct(*d);\n"
     "    }\n"
     "#endif\n")

edit(FIB / 'arena.hpp',
     "      const auto i = d.cache_bin;\n"
     "      if ( direct_cache[i] ) drop_direct(*direct_cache[i]);\n"
     "      direct_cache[i] = &d;\n"
     "      return true;\n",
     "#if defined(FIB_CH_DIRECT_CACHE_SLOTS)\n"
     "      ch_direct_keep(d);\n"
     "      return true;\n"
     "#else\n"
     "      const auto i = d.cache_bin;\n"
     "      if ( direct_cache[i] ) drop_direct(*direct_cache[i]);\n"
     "      direct_cache[i] = &d;\n"
     "      return true;\n"
     "#endif\n")

edit(FIB / 'arena.hpp',
     "      for ( auto &entry : direct_cache )\n"
     "        if ( entry == &d ) entry = nullptr;\n",
     "      for ( auto &entry : direct_cache )\n"
     "        if ( entry == &d ) entry = nullptr;\n"
     "#if defined(FIB_CH_DIRECT_CACHE_SLOTS)\n"
     "      ch_direct_forget(d);\n"
     "#endif\n")

# FIB_CH_DIRECT_SHARED: a pool of freed mappings shared by all threads.
edit(FIB / 'arena.hpp',
     "namespace abc\n{\n\ninline constexpr usize __remote_tombstone_size = ~usize{};\n",
     "namespace abc\n{\n\n"
     "#if defined(FIB_CH_NUMA) && !defined(FIB_CH_DIRECT_SHARED)\n"
     "#error \"FIB_CH_NUMA needs FIB_CH_DIRECT_SHARED\"\n"
     "#endif\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "#if !defined(FIB_CH_DIRECT_CACHE_SLOTS)\n"
     "#error \"FIB_CH_DIRECT_SHARED needs FIB_CH_DIRECT_CACHE_SLOTS\"\n"
     "#endif\n"
     "// ClickHouse: a pool of freed mappings shared by all threads. A mapping freed by a thread that does not own it goes here\n"
     "// instead of the inbox of its owner, and so does one that the cache of its owner has no room for. The thread that takes\n"
     "// it becomes its owner. A class holds the mappings of one capacity, the most recently freed first; the pool is limited\n"
     "// only by the bytes it holds, because a query frees thousands of mappings of one capacity at once.\n"
     "inline constexpr unsigned __ch_shared_first_bin = 18, __ch_shared_bins = 14;      // capacities from 256 KiB to 4 GiB\n"
     "inline constexpr unsigned __ch_shared_classes = __ch_shared_bins * 16 + 1;\n"
     "#if defined(FIB_CH_NUMA)\n"
     "// a pool per NUMA node: a mapping is kept for the node where it was mapped, which is where its memory is\n"
     "inline constexpr unsigned __ch_nodes = 8;\n"
     "\n"
     "inline u8\n"
     "__ch_node() noexcept\n"
     "{\n"
     "  u32 cpu = 0, node = 0;\n"
     "  if ( micron::syscall(SYS_getcpu, &cpu, &node, nullptr) != 0 ) return 0;\n"
     "  return u8(node % __ch_nodes);\n"
     "}\n"
     "#else\n"
     "inline constexpr unsigned __ch_nodes = 1;\n"
     "#endif\n"
     "#if defined(FIB_CH_DIRECT_SHARED_BYTES)\n"
     "inline constexpr usize __ch_shared_budget = FIB_CH_DIRECT_SHARED_BYTES;\n"
     "#else\n"
     "inline constexpr usize __ch_shared_budget = usize{ 8 } << 30;\n"
     "#endif\n"
     "\n"
     "// a lock that sleeps in the kernel instead of spinning: 0 is free, 1 is taken, 2 is taken and a thread may sleep on it\n"
     "struct __ch_lock {\n"
     "  u32 state{};\n"
     "\n"
     "  void\n"
     "  lock() noexcept\n"
     "  {\n"
     "    u32 seen = 0;\n"
     "    if ( __atomic_compare_exchange_n(&state, &seen, 1, false, __ATOMIC_ACQUIRE, __ATOMIC_RELAXED) ) [[likely]]\n"
     "      return;\n"
     "    if ( seen != 2 ) seen = __atomic_exchange_n(&state, 2, __ATOMIC_ACQUIRE);\n"
     "    while ( seen ) {\n"
     "      micron::__futex(&state, micron::futex_wait | micron::futex_private_flag, 2, nullptr, nullptr, 0);\n"
     "      seen = __atomic_exchange_n(&state, 2, __ATOMIC_ACQUIRE);\n"
     "    }\n"
     "  }\n"
     "\n"
     "  void\n"
     "  unlock() noexcept\n"
     "  {\n"
     "    if ( __atomic_exchange_n(&state, 0, __ATOMIC_RELEASE) == 2 )\n"
     "      micron::__futex(&state, micron::futex_wake | micron::futex_private_flag, 1, nullptr, nullptr, 0);\n"
     "  }\n"
     "};\n"
     "\n"
     "struct alignas(64) __ch_shared_class {\n"
     "  __ch_lock lock;\n"
     "  u32 count;              // changes under the lock; read without it only to skip an empty class\n"
     "  __fib_direct *top;      // linked by `next`\n"
     "};\n"
     "inline __ch_shared_class __ch_shared[__ch_nodes][__ch_shared_classes]{};\n"
     "inline usize __ch_shared_bytes{};\n"
     "\n"
     "// a class is 1/16 of a power of two wide: the top five bits of a capacity name it. A mapping is filed by its capacity\n"
     "// rounded down, and a request looks from its capacity rounded up, so every mapping of the class that is looked into fits\n"
     "[[gnu::always_inline]] inline unsigned\n"
     "__ch_shared_class_of(usize capacity, bool up) noexcept\n"
     "{\n"
     "  const unsigned b = micron::log2_floor(capacity);\n"
     "  if ( b < __ch_shared_first_bin || b > __ch_shared_first_bin + __ch_shared_bins ) return ~0u;\n"
     "  unsigned cls = (b - __ch_shared_first_bin) * 16 + unsigned((capacity >> (b - 4)) & 15);\n"
     "  if ( up && (capacity & ((usize{ 1 } << (b - 4)) - 1)) ) ++cls;\n"
     "  return cls < __ch_shared_classes ? cls : ~0u;\n"
     "}\n"
     "\n"
     "// after a successful call the mapping belongs to the pool: the caller does not touch it again\n"
     "inline bool\n"
     "__ch_shared_put(__fib_direct &d) noexcept\n"
     "{\n"
     "  const unsigned cls = __ch_shared_class_of(d.capacity, false);\n"
     "  if ( cls >= __ch_shared_classes ) return false;\n"
     "  const usize bytes = d.bytes;\n"
     "  if ( __atomic_add_fetch(&__ch_shared_bytes, bytes, __ATOMIC_RELAXED) > __ch_shared_budget ) {\n"
     "    __atomic_sub_fetch(&__ch_shared_bytes, bytes, __ATOMIC_RELAXED);\n"
     "    return false;\n"
     "  }\n"
     "#if defined(FIB_CH_NUMA)\n"
     "  auto &c = __ch_shared[d.ch_node][cls];\n"
     "#else\n"
     "  auto &c = __ch_shared[0][cls];\n"
     "#endif\n"
     "  c.lock.lock();\n"
     "  d.next = c.top;\n"
     "  c.top = &d;\n"
     "  __atomic_store_n(&c.count, c.count + 1, __ATOMIC_RELAXED);\n"
     "  c.lock.unlock();\n"
     "  return true;\n"
     "}\n"
     "\n"
     "// a mapping of the class of the capacity that a new one would have, or of one of the next three classes\n"
     "inline __fib_direct *\n"
     "__ch_shared_take(usize capacity, unsigned node) noexcept\n"
     "{\n"
     "  unsigned cls = __ch_shared_class_of(capacity, true);\n"
     "  if ( cls >= __ch_shared_classes ) return nullptr;\n"
     "  for ( const unsigned end = micron::min(cls + 4, __ch_shared_classes); cls < end; ++cls ) {\n"
     "    auto &c = __ch_shared[node][cls];\n"
     "    if ( !__atomic_load_n(&c.count, __ATOMIC_RELAXED) ) continue;\n"
     "    c.lock.lock();\n"
     "    __fib_direct *d = c.top;\n"
     "    if ( d ) {\n"
     "      c.top = d->next;\n"
     "      __atomic_store_n(&c.count, c.count - 1, __ATOMIC_RELAXED);\n"
     "    }\n"
     "    c.lock.unlock();\n"
     "    if ( d ) {\n"
     "      __atomic_sub_fetch(&__ch_shared_bytes, d->bytes, __ATOMIC_RELAXED);\n"
     "      return d;\n"
     "    }\n"
     "  }\n"
     "  return nullptr;\n"
     "}\n"
     "#endif\n\n"
     "inline constexpr usize __remote_tombstone_size = ~usize{};\n")

# a mapping above 128 MiB freed by its owner goes to the pool too
edit(FIB / 'arena.hpp',
     "      if ( d.frozen || size > (128u << 20) ) {\n"
     "        drop_direct(d);\n"
     "        return true;\n"
     "      }\n",
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "      if ( !d.frozen && size > (128u << 20) ) {\n"
     "        ch_direct_spill(d);\n"
     "        return true;\n"
     "      }\n"
     "#endif\n"
     "      if ( d.frozen || size > (128u << 20) ) {\n"
     "        drop_direct(d);\n"
     "        return true;\n"
     "      }\n")

# the list of the mappings of an arena and its byte counts are not kept: a mapping changes its owner
edit(FIB / 'arena.hpp',
     "    __fib_publish(d, false);\n"
     "    if ( d.prev )\n"
     "      d.prev->next = d.next;\n"
     "    else\n"
     "      large = d.next;\n"
     "    if ( d.next ) d.next->prev = d.prev;\n"
     "    account(mapped_bytes, mapped_bytes - d.bytes);\n"
     "    account(tier_bytes[4], tier_bytes[4] - d.bytes);\n",
     "    __fib_publish(d, false);\n"
     "#if !defined(FIB_CH_DIRECT_SHARED)\n"
     "    if ( d.prev )\n"
     "      d.prev->next = d.next;\n"
     "    else\n"
     "      large = d.next;\n"
     "    if ( d.next ) d.next->prev = d.prev;\n"
     "    account(mapped_bytes, mapped_bytes - d.bytes);\n"
     "    account(tier_bytes[4], tier_bytes[4] - d.bytes);\n"
     "#endif\n")
edit(FIB / 'arena.hpp',
     "    d->next = large;\n"
     "    if ( large ) large->prev = d;\n"
     "    large = d;\n"
     "    account(mapped_bytes, mapped_bytes + bytes);\n"
     "    account(tier_bytes[4], tier_bytes[4] + bytes);\n",
     "#if !defined(FIB_CH_DIRECT_SHARED)\n"
     "    d->next = large;\n"
     "    if ( large ) large->prev = d;\n"
     "    large = d;\n"
     "    account(mapped_bytes, mapped_bytes + bytes);\n"
     "    account(tier_bytes[4], tier_bytes[4] + bytes);\n"
     "#endif\n")
edit(FIB / 'arena.hpp',
     "    const usize bytes = padded.value & ~(step - 1);\n"
     "    if ( idle_direct ) {\n",
     "    const usize bytes = padded.value & ~(step - 1);\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "#if defined(FIB_CH_NUMA)\n"
     "    auto *shared = __ch_shared_take(bytes - __fib_diagnostic, node);\n"
     "#else\n"
     "    auto *shared = __ch_shared_take(bytes - __fib_diagnostic, 0);\n"
     "#endif\n"
     "    if ( shared ) {\n"
     "      shared->owner = this;\n"
     "      shared->cache_bin = index;\n"
     "      FIB_CH_COUNT(0, index);\n"
     "      micron::atom::store(&shared->live, true, micron::atomic_release);\n"
     "      return { shared->base, shared->capacity };\n"
     "    }\n"
     "#endif\n"
     "    if ( idle_direct ) {\n")
edit(FIB / 'arena.hpp',
     "  __release_worker_cache() noexcept\n"
     "  {\n"
     "    __fib_gate::owner access{ __gate };\n"
     "    sync_remote();\n",
     "  __release_worker_cache() noexcept\n"
     "  {\n"
     "    __fib_gate::owner access{ __gate };\n"
     "    sync_remote();\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "    ch_direct_flush();\n"
     "#endif\n")
edit(FIB / 'tapi.hpp',
     "  if constexpr ( !__default_multithread_safe ) return false;\n"
     "  // spill into the run bitmap if the owner ring is full\n",
     "  if constexpr ( !__default_multithread_safe ) return false;\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "  if ( range->direct ) return __arena::ch_release_foreign(me, *static_cast<__fib_direct *>(range), p);\n"
     "#endif\n"
     "  // spill into the run bitmap if the owner ring is full\n")

# FIB_CH_MADVISE_RELEASE: a slice of the reservation is given back with `madvise` and stays accessible.
edit(FIB / 'va_reserve.hpp',
     "inline micron::atomic_flag __va_free_lock{};\n",
     "inline micron::atomic_flag __va_free_lock{};\n"
     "\n"
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "// ClickHouse: stock fibmalloc gives a slice of the reservation back by mapping it inaccessible again and makes it\n"
     "// accessible with `mprotect` at the next use: two system calls that take the lock of the address space for writing,\n"
     "// so the page faults and the mapping calls of all the other threads wait. Here a slice is given back with\n"
     "// `madvise(MADV_DONTNEED)`, which takes the lock for reading, and stays accessible. `__ch_rw` is how many bytes at\n"
     "// the start of every 2 MiB granule of the reservation are accessible: the next user of the slice makes a system\n"
     "// call only when it needs more than that. A slice starts at a granule, and only its holder reads and writes the\n"
     "// entries of its granules. The inaccessible guard after a block is no longer guaranteed.\n"
     "inline u32 __ch_rw[__va_free_granules]{};\n"
     "\n"
     "[[gnu::always_inline]] inline usize\n"
     "__ch_rw_first(const void *slot) noexcept\n"
     "{\n"
     "  return (reinterpret_cast<uintptr_t>(slot) - reinterpret_cast<uintptr_t>(__va_base.get(micron::memory_order_relaxed)))\n"
     "         >> __sheet_align_log2;\n"
     "}\n"
     "\n"
     "inline bool\n"
     "__ch_rw_covers(const void *slot, usize bytes) noexcept\n"
     "{\n"
     "  const usize first = __ch_rw_first(slot), full = bytes >> __sheet_align_log2;\n"
     "  const u32 tail = static_cast<u32>(bytes & __sheet_align_mask);\n"
     "  if ( tail && __ch_rw[first + full] < tail ) return false;\n"
     "  for ( usize i = 0; i < full; ++i )\n"
     "    if ( __ch_rw[first + i] != __sheet_align ) return false;\n"
     "  return true;\n"
     "}\n"
     "\n"
     "inline void\n"
     "__ch_rw_set(const void *slot, usize bytes) noexcept\n"
     "{\n"
     "  const usize first = __ch_rw_first(slot), full = bytes >> __sheet_align_log2;\n"
     "  const u32 tail = static_cast<u32>(bytes & __sheet_align_mask);\n"
     "  for ( usize i = 0; i < full; ++i ) __ch_rw[first + i] = static_cast<u32>(__sheet_align);\n"
     "  if ( tail > __ch_rw[first + full] ) __ch_rw[first + full] = tail;\n"
     "}\n"
     "\n"
     "// the slice was made read-only (`freeze`): nothing is known to be writable\n"
     "inline void\n"
     "__ch_rw_clear(const void *slot, usize bytes) noexcept\n"
     "{\n"
     "  const usize first = __ch_rw_first(slot), count = (bytes + __sheet_align_mask) >> __sheet_align_log2;\n"
     "  for ( usize i = 0; i < count; ++i ) __ch_rw[first + i] = 0;\n"
     "}\n"
     "#endif\n")
edit(FIB / 'va_reserve.hpp',
     "__va_commit(addr_t *slot, usize rounded) noexcept\n"
     "{\n",
     "__va_commit(addr_t *slot, usize rounded) noexcept\n"
     "{\n"
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "  // accessible already, and zero after MADV_DONTNEED\n"
     "  if ( __ch_rw_covers(slot, rounded) ) return slot;\n"
     "#endif\n")
edit(FIB / 'va_reserve.hpp',
     "  if ( micron::mmap_failed(got) || got != slot ) [[unlikely]]\n"
     "    return nullptr;\n"
     "  return slot;\n",
     "  if ( micron::mmap_failed(got) || got != slot ) [[unlikely]]\n"
     "    return nullptr;\n"
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "  __ch_rw_set(slot, rounded);\n"
     "#endif\n"
     "  return slot;\n")
edit(FIB / 'va_reserve.hpp',
     "  if ( micron::mmap(slot, rounded, micron::prot_none,\n"
     "                    micron::map_private | micron::map_anonymous | micron::map_fixed | __map_noreserve_flag, -1, 0)\n"
     "       != slot )\n"
     "    return;\n",
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "  if ( micron::madvise(slot, rounded, micron::madv_dontneed) != 0 ) return;\n"
     "#else\n"
     "  if ( micron::mmap(slot, rounded, micron::prot_none,\n"
     "                    micron::map_private | micron::map_anonymous | micron::map_fixed | __map_noreserve_flag, -1, 0)\n"
     "       != slot )\n"
     "    return;\n"
     "#endif\n")
edit(FIB / 'fib_region.hpp',
     "  if ( micron::mprotect(base, bytes, micron::prot_read | micron::prot_write) != 0 ) [[unlikely]] {\n",
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "  if ( !outside && __ch_rw_covers(base, bytes) ) {\n"
     "    // accessible since an earlier use of the slice\n"
     "  } else\n"
     "#endif\n"
     "  if ( micron::mprotect(base, bytes, micron::prot_read | micron::prot_write) != 0 ) [[unlikely]] {\n")
edit(FIB / 'fib_region.hpp',
     "  region = { owner, base, bytes, len, direct, false, outside };\n",
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "  if ( !outside ) __ch_rw_set(base, bytes);\n"
     "#endif\n"
     "  region = { owner, base, bytes, len, direct, false, outside };\n")
edit(FIB / 'fib_region.hpp',
     "  if ( r.outside )\n"
     "    __fib_unmap(r.base, r.reservation);\n"
     "  else\n",
     "#if defined(FIB_CH_MADVISE_RELEASE)\n"
     "  if ( !r.outside && r.frozen ) __ch_rw_clear(r.base, r.reservation);\n"
     "#endif\n"
     "  if ( r.outside )\n"
     "    __fib_unmap(r.base, r.reservation);\n"
     "  else\n")

# FIB_CH_NUMA: a mapping remembers the NUMA node where it was made.
edit(FIB / 'fib_runs.hpp',
     "  bool live{}, temporal{};\n"
     "  __fib_deferred deferred{};\n",
     "  bool live{}, temporal{};\n"
     "#if defined(FIB_CH_NUMA)\n"
     "  u8 ch_node{};      // ClickHouse: the NUMA node where the mapping was made\n"
     "#endif\n"
     "  __fib_deferred deferred{};\n")
edit(FIB / 'arena.hpp',
     "    d->capacity = bytes - __fib_diagnostic;\n",
     "    d->capacity = bytes - __fib_diagnostic;\n"
     "#if defined(FIB_CH_NUMA)\n"
     "    d->ch_node = node;\n"
     "#endif\n"
)

# FIB_CH_NUMA_ARENAS: an arena belongs to a NUMA node; a thread uses an arena of the node it runs on.
edit(FIB / 'arena.hpp',
     "public:\n"
     "  void\n"
     "  __poll_remote() noexcept\n",
     "public:\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "  u8 ch_arena_node{};      // ClickHouse: the NUMA node of the threads that use this arena; set once, before it is shared\n"
     "#endif\n"
     "  void\n"
     "  __poll_remote() noexcept\n")
edit(FIB / 'tapi.hpp',
     "  const i32 tid = __this_tid();\n"
     "\n"
     "  {\n"
     "    const u32 n = __arena_pool_next.get(micron::memory_order_acquire);\n"
     "    const u32 lim = n > __max_arenas ? __max_arenas : n;\n"
     "    for ( u32 i = 0; i < lim; ++i ) {\n"
     "      if ( __reclaim_owner(__arena_owner[i], __arena_slot_free, tid) ) {\n",
     "  const i32 tid = __this_tid();\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "  // ClickHouse: a thread claims only the arenas of the NUMA node it runs on: the memory that an arena keeps (its\n"
     "  // windows of blocks up to 256 KiB) was first touched, so allocated by the kernel, on that node\n"
     "  const u8 ch_node_now = __ch_node();\n"
     "#endif\n"
     "\n"
     "  {\n"
     "    const u32 n = __arena_pool_next.get(micron::memory_order_acquire);\n"
     "    const u32 lim = n > __max_arenas ? __max_arenas : n;\n"
     "    for ( u32 i = 0; i < lim; ++i ) {\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "      if ( auto *candidate = micron::atom::load(&__arena_pool[i], micron::atomic_acquire);\n"
     "           !candidate || candidate->ch_arena_node != ch_node_now )\n"
     "        continue;\n"
     "#endif\n"
     "      if ( __reclaim_owner(__arena_owner[i], __arena_slot_free, tid) ) {\n")
edit(FIB / 'tapi.hpp',
     "      __arena *a = micron::atom::load(&__arena_pool[i], micron::atomic_acquire);\n"
     "      if ( !a ) continue;\n"
     "      i32 owner = __arena_owner[i].get(micron::memory_order_acquire);\n",
     "      __arena *a = micron::atom::load(&__arena_pool[i], micron::atomic_acquire);\n"
     "      if ( !a ) continue;\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "      if ( a->ch_arena_node != ch_node_now ) continue;\n"
     "#endif\n"
     "      i32 owner = __arena_owner[i].get(micron::memory_order_acquire);\n")
edit(FIB / 'tapi.hpp',
     "      __arena *a = new (&__arena_pool_storage[cur * sizeof(__arena)]) __arena();\n",
     "      __arena *a = new (&__arena_pool_storage[cur * sizeof(__arena)]) __arena();\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "      a->ch_arena_node = ch_node_now;\n"
     "#endif\n")
edit(FIB / 'tapi.hpp',
     "  for ( __arena_node *nd = __overflow_head.get(micron::memory_order_acquire); nd != nullptr; nd = nd->next ) {\n"
     "    i32 owner = nd->owner.get(micron::memory_order_acquire);\n",
     "  for ( __arena_node *nd = __overflow_head.get(micron::memory_order_acquire); nd != nullptr; nd = nd->next ) {\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "    if ( nd->arena.ch_arena_node != ch_node_now ) continue;\n"
     "#endif\n"
     "    i32 owner = nd->owner.get(micron::memory_order_acquire);\n")
edit(FIB / 'tapi.hpp',
     "  __arena_node *node = new (mem) __arena_node();\n",
     "  __arena_node *node = new (mem) __arena_node();\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "  node->arena.ch_arena_node = ch_node_now;\n"
     "#endif\n")
edit(FIB / 'tapi.hpp',
     "[[gnu::always_inline]] static inline __arena *\n"
     "__current_arena(void) noexcept\n"
     "{\n"
     "  __arena *a = __tls_arena;\n"
     "  if ( a ) [[likely]] {\n",
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "#if !defined(FIB_CH_NUMA)\n"
     "#error \"FIB_CH_NUMA_ARENAS needs FIB_CH_NUMA\"\n"
     "#endif\n"
     "#if !defined(FIB_CH_NUMA_ARENAS_POLL)\n"
     "#define FIB_CH_NUMA_ARENAS_POLL 256\n"
     "#endif\n"
     "inline thread_local u32 __ch_follow_countdown = FIB_CH_NUMA_ARENAS_POLL;\n"
     "\n"
     "// ClickHouse: once in FIB_CH_NUMA_ARENAS_POLL calls a thread asks the kernel where it runs. If the scheduler has moved\n"
     "// it to another NUMA node, it gives its arena back, as an exiting thread does, and claims an arena of the new node,\n"
     "// as a new thread does. The arena that it left keeps its memory for the next thread of the old node. The thread\n"
     "// that started the process keeps its arena, as in fibmalloc.\n"
     "[[gnu::cold, gnu::noinline]] inline __arena *\n"
     "__ch_follow_node(__arena *a) noexcept\n"
     "{\n"
     "  __ch_follow_countdown = FIB_CH_NUMA_ARENAS_POLL;\n"
     "  if ( a->ch_arena_node == __ch_node() || __is_initial_thread() ) return a;\n"
     "  __release_tls_arena();\n"
     "  return __claim_arena_slow();\n"
     "}\n"
     "#endif\n"
     "\n"
     "[[gnu::always_inline]] static inline __arena *\n"
     "__current_arena(void) noexcept\n"
     "{\n"
     "  __arena *a = __tls_arena;\n"
     "  if ( a ) [[likely]] {\n"
     "#if defined(FIB_CH_NUMA_ARENAS)\n"
     "    if ( !--__ch_follow_countdown ) [[unlikely]] {\n"
     "      a = __ch_follow_node(a);\n"
     "      if ( !a ) return nullptr;\n"
     "    }\n"
     "#endif\n")

# FIB_CH_INBOX_SLOTS: the size of the inbox for the frees from other threads.
edit(FIB / 'arena.hpp',
     "  __mpsc_free_queue<64> inbox{};\n",
     "#if defined(FIB_CH_INBOX_SLOTS)\n"
     "  __mpsc_free_queue<FIB_CH_INBOX_SLOTS> inbox{};      // ClickHouse: room for a burst of frees from other threads\n"
     "#else\n"
     "  __mpsc_free_queue<64> inbox{};\n"
     "#endif\n")

# FIB_CH_NO_EXTERNAL: the size query does not look into the list of external ranges.
edit(MICRON / 'memory/allocation/abcmalloc/malloc.hpp',
     "  const usize external = external_query_size(reinterpret_cast<const byte *>(ptr));\n"
     "  if ( external ) return external;\n",
     "#if !defined(FIB_CH_NO_EXTERNAL)\n"
     "  const usize external = external_query_size(reinterpret_cast<const byte *>(ptr));\n"
     "  if ( external ) return external;\n"
     "#endif\n")

# FIB_CH_STATS: counters of the large allocations.
edit(FIB / 'arena.hpp',
     "#include <micron/memory/placement_new.hpp>\n\nnamespace abc\n{\n",
     "#include <micron/memory/placement_new.hpp>\n\n"
     "#if defined(FIB_CH_STATS)\n"
     "// ClickHouse: counters by the binary logarithm of the size, read from outside the process (`bench/fibstats.py`)\n"
     "extern \"C\" unsigned long fib_ch_stats[12][48];\n"
     "#define FIB_CH_COUNT(row, bin) __atomic_fetch_add(&fib_ch_stats[row][(bin) < 48 ? (bin) : 47], 1, __ATOMIC_RELAXED)\n"
     "#else\n"
     "#define FIB_CH_COUNT(row, bin) ((void)0)\n"
     "#endif\n\n"
     "namespace abc\n{\n")
edit(FIB / 'arena.hpp',
     "        auto *cached = ch_direct_take(index, at);\n",
     "        auto *cached = ch_direct_take(index, at);\n"
     "        FIB_CH_COUNT(0, index);\n")
edit(FIB / 'arena.hpp',
     "      direct_cache[index] = nullptr;\n"
     "      if ( d->capacity >= size ) {\n",
     "      direct_cache[index] = nullptr;\n"
     "      if ( d->capacity >= size ) {\n"
     "        FIB_CH_COUNT(0, index);\n")
edit(FIB / 'arena.hpp',
     "    d->cache_bin = index;\n",
     "    d->cache_bin = index;\n"
     "    FIB_CH_COUNT(1, index);\n")
edit(FIB / 'arena.hpp',
     "      micron::atom::store(&d.live, false, micron::atomic_release);\n",
     "      micron::atom::store(&d.live, false, micron::atomic_release);\n"
     "      FIB_CH_COUNT(2, d.cache_bin);\n")
edit(FIB / 'arena.hpp',
     "  drop_direct(__fib_direct &d) noexcept\n  {\n",
     "  drop_direct(__fib_direct &d) noexcept\n  {\n"
     "    FIB_CH_COUNT(4, d.cache_bin);\n")
edit(FIB / 'arena.hpp',
     "      d->next = idle_direct;\n"
     "      idle_direct = d;\n"
     "      return {};\n"
     "    }\n",
     "      d->next = idle_direct;\n"
     "      idle_direct = d;\n"
     "      return {};\n"
     "    }\n"
     "    if ( d->outside ) FIB_CH_COUNT(8, index);\n")
edit(FIB / 'arena.hpp',
     "      } else if ( !__fib_back(*w, this, bytes, false) ) [[unlikely]] {\n"
     "        w->next = idle_window;\n"
     "        idle_window = w;\n"
     "        return false;\n"
     "      }\n",
     "      } else if ( !__fib_back(*w, this, bytes, false) ) [[unlikely]] {\n"
     "        w->next = idle_window;\n"
     "        idle_window = w;\n"
     "        return false;\n"
     "      } else\n"
     "        FIB_CH_COUNT(9, 21);\n")
edit(FIB / 'arena.hpp',
     "      spare = w;\n"
     "    else\n"
     "      __fib_unback(w);\n",
     "      spare = w;\n"
     "    else {\n"
     "      FIB_CH_COUNT(10, 21);\n"
     "      __fib_unback(w);\n"
     "    }\n")
edit(FIB / 'tapi.hpp',
     "  ABC_DOCTOR(doctor::record_remote_free(p, sz);)\n"
     "  return owner->__remote_push(p, sz);\n",
     "  ABC_DOCTOR(doctor::record_remote_free(p, sz);)\n"
     "  if ( range->direct ) FIB_CH_COUNT(3, static_cast<__fib_direct *>(range)->cache_bin);\n"
     "  return owner->__remote_push(p, sz);\n")

edit(FIB / 'arena.hpp',
     "#include <micron/memory/placement_new.hpp>\n",
     "#include <micron/memory/placement_new.hpp>\n"
     "#if defined(FIB_CH_DIRECT_SHARED)\n"
     "#include <micron/sync/futex.hpp>\n"
     "#endif\n")

print(f'patched fibmalloc in {root}')
