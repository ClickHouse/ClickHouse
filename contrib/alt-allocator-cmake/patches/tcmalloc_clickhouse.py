#!/usr/bin/env python3
"""tcmalloc_clickhouse.py <tcmalloc checkout (0c30c0f90303)> : patches for the ClickHouse benchmark, each gated by a compile definition
(pass them with -DALT_ALLOCATOR_DEFINES=...), so the unpatched behavior remains available from the same sources. Idempotent: it starts
from `git checkout` of the files it touches.

Best measured configuration (binary `tcmalloc_big11`, variant `tc_big11` in remote/variants.d/tcmalloc.json):
  -DALT_ALLOCATOR_DEFINES=TCMALLOC_INTERNAL_NUMA_AWARE=1;TCMALLOC_INTERNAL_CH_LARGE_CLASSES=1;TCMALLOC_INTERNAL_CH_TRANSFER_BYTES=34359738368;
                          TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES=131072;TCMALLOC_INTERNAL_CH_STATIC_SLABS=1
  env: TCMALLOC_NUMA_AWARE=no-binding TCM_MAX_PER_CPU_CACHE_SIZE=67108864 TCM_PROFILE_SAMPLING_INTERVAL=0
(TCMALLOC_INTERNAL_NUMA_AWARE is a stock tcmalloc definition, not a patch.)

Gates that help:
TCMALLOC_INTERNAL_CH_LARGE_CLASSES=1   (only with 8 KiB logical pages)
  - size classes up to 4 MiB instead of 256 KiB (16 more classes, four per doubling, one object per span), so that allocations of
    256 KiB .. 4 MiB are served by the per-CPU caches and the transfer caches instead of the page heap under its global lock.
    Raise the per-CPU cache limit at run time (`TCM_MAX_PER_CPU_CACHE_SIZE`): the default 1.5 MiB cannot hold these objects; and
    turn the sampling off (`TCM_PROFILE_SAMPLING_INTERVAL=0`): a sampled allocation goes to the page heap and to memory that is not
    NUMA-partitioned.
TCMALLOC_INTERNAL_CH_TRANSFER_BYTES=<bytes> [TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES=<n>, default 16384]
  - the transfer cache (the process-wide cache between the per-CPU caches and the central free lists) of a size class of 4 KiB
    and more may hold up to <bytes> and up to <n> batches, all of it available from the start (stock: 1 MiB and 64 batches, i.e.
    4 objects of 256 KiB, 16 batches initially; a batch of a class >= 64 KiB is 2 objects). Everything that does not fit goes to
    the page heap under its global lock. 4 GiB is enough for one query at a time; ten concurrent connections overflow the
    256 KiB class at 4 GiB (16384 batches), hence 32 GiB and 131072 batches. It is a limit, not a reservation: the cache holds what
    was freed, and the background thread returns what stayed unused for 5 seconds.

Gates without a measurable effect:
TCMALLOC_INTERNAL_CH_STATIC_SLABS=1
  - the per-CPU slabs (arrays of pointers to cached objects) have the maximum size from the start. Stock: they start 16 times
    smaller and are grown by the background thread step by step while the miss rate is high.
TCMALLOC_INTERNAL_CH_TRANSFER_SMALL_BATCHES=<n>   (needs TCMALLOC_INTERNAL_CH_TRANSFER_BYTES)
  - the transfer cache of a class below 4 KiB holds <n> batches (stock: 64, 16 initially); what does not fit there goes to the
    central free list of the class (one lock per class).

Gates that make it slower (kept so that the measurements can be repeated; do not use):
TCMALLOC_INTERNAL_CH_MIN_BATCH_BYTES=<bytes>, TCMALLOC_INTERNAL_CH_SMALL_BATCH=<n>
  - a batch (what a per-CPU cache moves to or from the transfer cache at once) of a class of 4 KiB and more is at least <bytes>
    (stock: 64 KiB, i.e. 2 objects for every class >= 64 KiB), and a batch of a smaller class is at least <n> objects (stock: 32);
    at most 96 objects (128 aborts in `CalculateMaxCapacityForAllClasses`).
TCMALLOC_INTERNAL_CH_SHARD_CPUS=<n> [TCMALLOC_INTERNAL_CH_SHARD_BYTES=<bytes>]
  - the sharded transfer cache (stock: disabled; one shard per L3 cache domain when enabled, and only with 3 or more domains)
    is enabled for all size classes with one shard per <n> consecutive CPUs: a per-CPU cache then exchanges batches with the
    transfer cache of its shard (a lock per class and shard) instead of the process-wide one (a lock per class).
    A shard gets the capacity of the process-wide cache unless TCMALLOC_INTERNAL_CH_SHARD_BYTES=<bytes> is defined:
    then a class of 4 KiB and more holds up to <bytes> per shard, and what does not fit goes to the process-wide cache.
    Memory is freed on other CPUs than it was allocated on, so it piles up in the shards that free it.
"""
import sys, pathlib, subprocess, glob, os
root = pathlib.Path(sys.argv[1])
tc = root / 'tcmalloc'
asserted = [os.path.basename(p) for p in glob.glob(str(tc / '*size_class*.cc')) if 'test' not in p]
files = ['tcmalloc/common.h', 'tcmalloc/parameters.cc', 'tcmalloc/sizemap.h', 'tcmalloc/sizemap.cc', 'tcmalloc/transfer_cache_internals.h',
         'tcmalloc/transfer_cache.h', 'tcmalloc/static_forwarder.h'] + ['tcmalloc/' + f for f in asserted]
subprocess.check_call(['git', '-C', str(root), 'checkout', '--'] + files)

def edit(path, old, new, count=1, all=False):
    p = root / path; t = p.read_text()
    assert t.count(old) >= count, (path, old, t.count(old))
    p.write_text(t.replace(old, new) if all else t.replace(old, new, count))

G = 'TCMALLOC_INTERNAL_CH_LARGE_CLASSES'

# kMaxSize for 8 KiB pages
edit('tcmalloc/common.h',
     "inline constexpr size_t kPageShift = 13;\ninline constexpr size_t kNumBaseClasses = 85;\ninline constexpr bool kHasColdClasses = true;\ninline constexpr size_t kMaxSize = 256 * 1024;\n",
     "inline constexpr size_t kPageShift = 13;\ninline constexpr size_t kNumBaseClasses = 85;\ninline constexpr bool kHasColdClasses = true;\n"
     f"#ifdef {G}\ninline constexpr size_t kMaxSize = 4 * 1024 * 1024;\n#else\ninline constexpr size_t kMaxSize = 256 * 1024;\n#endif\n")

# pages per span: 512 do not fit into a byte, and the validation allows 32
edit('tcmalloc/sizemap.h', "  unsigned char class_to_pages_[kNumClasses] = {0};\n",
     f"#ifdef {G}\n  uint16_t class_to_pages_[kNumClasses] = {{0}};\n#else\n  unsigned char class_to_pages_[kNumClasses] = {{0}};\n#endif\n")
edit('tcmalloc/sizemap.cc', "  if (pages > Length(32)) {\n",
     f"#ifdef {G}\n  if (pages > Length(kMaxSize >> kPageShift)) {{\n#else\n  if (pages > Length(32)) {{\n#endif\n")

# size class tables
for f in asserted:
    edit('tcmalloc/' + f, 'static_assert(kMaxSize == 262144, "kMaxSize mismatch");\n',
         f'#ifndef {G}\nstatic_assert(kMaxSize == 262144, "kMaxSize mismatch");\n#endif\n', all=True)
rows = ''.join(f"  {{{kib * 1024:7d}, {kib * 1024:10d},    2}},  // {kib} KiB\n"
               for kib in (320, 384, 448, 512, 640, 768, 896, 1024, 1280, 1536, 1792, 2048, 2560, 3072, 3584, 4096))
p = tc / 'size_classes.cc'; t = p.read_text(); pos = 0; n = 0
while True:
    i = t.find('#if TCMALLOC_PAGE_SHIFT == 13\n', pos)
    if i < 0: break
    j = t.index('  {262144,     262144,    2},', i); j = t.index('\n', j) + 1
    assert t[j:j + 3] == '};\n'
    t = t[:j] + f'#ifdef {G}\n' + rows + '#endif\n' + t[j:]
    pos = j; n += 1
assert n == 2
p.write_text(t)

# batch size (objects moved at once between a per-CPU cache and the transfer cache, under the lock of the transfer cache of the class)
edit('tcmalloc/sizemap.cc', "    num_objects_to_move_[curr] = size_classes[c].num_to_move;\n",
     "    num_objects_to_move_[curr] = size_classes[c].num_to_move;\n"
     "#ifdef TCMALLOC_INTERNAL_CH_MIN_BATCH_BYTES\n"
     "    if (size_classes[c].size >= 4096) {\n"
     "      const size_t want = std::min<size_t>(96 /* the smallest per-CPU slab has room for 7 * 16 */, TCMALLOC_INTERNAL_CH_MIN_BATCH_BYTES / size_classes[c].size);\n"
     "      if (want > num_objects_to_move_[curr]) num_objects_to_move_[curr] = want;\n"
     "    }\n"
     "#endif\n"
     "#ifdef TCMALLOC_INTERNAL_CH_SMALL_BATCH\n"
     "    if (size_classes[c].size < 4096 && num_objects_to_move_[curr] < TCMALLOC_INTERNAL_CH_SMALL_BATCH) {\n"
     "      num_objects_to_move_[curr] = std::min<size_t>(96 /* the smallest per-CPU slab has room for 7 * 16 */, TCMALLOC_INTERNAL_CH_SMALL_BATCH);\n"
     "    }\n"
     "#endif\n")

# per-CPU slab size
edit('tcmalloc/parameters.cc', "ABSL_CONST_INIT std::atomic<bool> Parameters::per_cpu_caches_dynamic_slab_(\n    true);\n",
     "#ifdef TCMALLOC_INTERNAL_CH_STATIC_SLABS\n"
     "ABSL_CONST_INIT std::atomic<bool> Parameters::per_cpu_caches_dynamic_slab_(\n    false);\n"
     "#else\n"
     "ABSL_CONST_INIT std::atomic<bool> Parameters::per_cpu_caches_dynamic_slab_(\n    true);\n"
     "#endif\n")

# transfer cache capacity
edit('tcmalloc/transfer_cache_internals.h',
     "    capacity = std::min(capacity, max_capacity);\n\n    return {capacity, max_capacity};\n",
     "#ifdef TCMALLOC_INTERNAL_CH_TRANSFER_BYTES\n"
     "#ifndef TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES\n#define TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES 16384\n#endif\n"
     "    if (bytes >= 4096) {\n"
     "      max_capacity = std::max<size_t>(\n"
     "          objs_to_move,\n"
     "          std::min<size_t>(TCMALLOC_INTERNAL_CH_TRANSFER_BATCHES,\n"
     "                           static_cast<size_t>(TCMALLOC_INTERNAL_CH_TRANSFER_BYTES) / (bytes * objs_to_move)) * objs_to_move);\n"
     "      // The capacities are only redistributed between the classes afterwards, never grown in total.\n"
     "      capacity = max_capacity;\n"
     "    }\n"
     "#ifdef TCMALLOC_INTERNAL_CH_TRANSFER_SMALL_BATCHES\n"
     "    else {\n"
     "      max_capacity = TCMALLOC_INTERNAL_CH_TRANSFER_SMALL_BATCHES * objs_to_move;\n"
     "      capacity = max_capacity;\n"
     "    }\n"
     "#endif\n"
     "#endif\n"
     "    capacity = std::min(capacity, max_capacity);\n\n    return {capacity, max_capacity};\n")

# sharded transfer cache: one shard per N consecutive CPUs, for all size classes
S = 'TCMALLOC_INTERNAL_CH_SHARD_CPUS'
edit('tcmalloc/transfer_cache.h',
     "  [[nodiscard]] static unsigned NumShards() {\n    return CacheTopology::Instance().l3_count();\n  }\n",
     "  [[nodiscard]] static unsigned NumShards() {\n"
     f"#ifdef {S}\n    return (NumCPUs() + {S} - 1) / {S};\n#else\n"
     "    return CacheTopology::Instance().l3_count();\n#endif\n  }\n")
edit('tcmalloc/transfer_cache.h',
     "  [[nodiscard]] static unsigned CpuShard(int cpu) {\n    return CacheTopology::Instance().GetL3FromCpuId(cpu);\n  }\n",
     "  [[nodiscard]] static unsigned CpuShard(int cpu) {\n"
     f"#ifdef {S}\n    return cpu / {S};\n#else\n"
     "    return CacheTopology::Instance().GetL3FromCpuId(cpu);\n#endif\n  }\n")
edit('tcmalloc/transfer_cache.h', '#include "tcmalloc/internal/percpu.h"\n',
     '#include "tcmalloc/internal/percpu.h"\n#include "tcmalloc/internal/sysinfo.h"\n')
edit('tcmalloc/static_forwarder.h',
     "  [[nodiscard]] static bool UseGenericShardedCache() { return false; }\n",
     f"#ifdef {S}\n  [[nodiscard]] static bool UseGenericShardedCache() {{ return true; }}\n#else\n"
     "  [[nodiscard]] static bool UseGenericShardedCache() { return false; }\n#endif\n")
edit('tcmalloc/transfer_cache.h',
     "    auto [capacity, max_capacity] = TransferCache::CapacityNeeded(size_class);\n",
     "    auto [capacity, max_capacity] = TransferCache::CapacityNeeded(size_class);\n"
     "#ifdef TCMALLOC_INTERNAL_CH_SHARD_BYTES\n"
     "    {\n"
     "      const size_t bytes = forwarder_.class_to_size(size_class);\n"
     "      const size_t n = forwarder_.num_objects_to_move(size_class);\n"
     "      if (bytes >= 4096) {\n"
     "        size_t objs = std::max<size_t>(n, TCMALLOC_INTERNAL_CH_SHARD_BYTES / bytes / n * n);\n"
     "        objs = std::min<size_t>(objs, max_capacity);\n"
     "        return {static_cast<int>(objs), static_cast<int>(objs)};\n"
     "      }\n"
     "    }\n"
     "#endif\n")
print('patched', root)
