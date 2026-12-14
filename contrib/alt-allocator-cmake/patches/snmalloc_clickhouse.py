#!/usr/bin/env python3
"""snmalloc_clickhouse.py <snmalloc checkout (0.7.6)> : patches for the ClickHouse benchmark. Each is gated by a compile definition,
so the unpatched behavior remains available from the same sources.

SNMALLOC_CH_NUMA=1
  - one global range (buddy allocator + lock) per NUMA node instead of a single one. A block comes from the range of the node
    the thread runs on now, and returns to the range it came from: every node reserves its address space from an own region,
    so the owner of a block is known from its address. Without it, memory freed on one socket is handed to threads on the other
    one (the kernel then migrates the pages: 13% of the CPU time of four ClickBench queries in `try_to_unmap_flush`).
SNMALLOC_CH_SHARD_CPUS=N (with SNMALLOC_CH_NUMA=1)
  - a global range per N consecutive CPUs instead of per NUMA node (1 = a range per CPU, like the per-CPU arenas of jemalloc).
SNMALLOC_CH_LOCAL_CACHE_BITS=N
  - the thread-local buddy allocator keeps blocks below 2^N bytes (21 = 2 MiB by default). Larger blocks are taken from and
    returned to the global range on every allocation, with a `madvise` on every return.
SNMALLOC_CH_DECOMMIT_MIN_BITS=N
  - only blocks of at least 2^N bytes are released to the OS (`madvise`) when they return to the global range; smaller
    ones stay resident in the global range for reuse (a retention policy: snmalloc has no time-based decay).
SNMALLOC_CH_DECOMMIT_DONTNEED=1
  - memory returned to the global range is released with MADV_DONTNEED instead of MADV_FREE (experiment).
SNMALLOC_CH_NO_DECOMMIT=1
  - memory returned to the global range is not released at all (experiment: the cost of the `madvise` calls).
"""
import sys, pathlib, subprocess
root = pathlib.Path(sys.argv[1])
files = ['src/snmalloc/backend/base_constants.h', 'src/snmalloc/backend/standard_range.h', 'src/snmalloc/backend/globalconfig.h',
         'src/snmalloc/backend_helpers/backend_helpers.h', 'src/snmalloc/backend_helpers/commitrange.h', 'src/snmalloc/pal/pal_linux.h']
subprocess.check_call(['git', '-C', str(root), 'checkout', '--'] + files)

def edit(path, old, new):
    p = root / path; raw = p.read_bytes().decode()
    crlf = '\r\n' in raw   # some files of snmalloc have CRLF line endings: keep them
    t = raw.replace('\r\n', '\n')
    assert t.count(old) == 1, (path, old)
    t = t.replace(old, new, 1)
    p.write_bytes((t.replace('\n', '\r\n') if crlf else t).encode())

# thread-local cache of large blocks
edit('src/snmalloc/backend/base_constants.h',
     "    static constexpr size_t LocalCacheSizeBits = 21;\n",
     "#ifdef SNMALLOC_CH_LOCAL_CACHE_BITS\n"
     "    static constexpr size_t LocalCacheSizeBits = SNMALLOC_CH_LOCAL_CACHE_BITS;\n"
     "#else\n"
     "    static constexpr size_t LocalCacheSizeBits = 21;\n"
     "#endif\n")

# release of memory to the OS
edit('src/snmalloc/pal/pal_linux.h',
     "    static constexpr int madvise_free_flags =\n#  if defined(MADV_FREE)\n",
     "    static constexpr int madvise_free_flags =\n#  if defined(MADV_FREE) && !defined(SNMALLOC_CH_DECOMMIT_DONTNEED)\n")
edit('src/snmalloc/pal/pal_linux.h',
     "      madvise(p, size, madvise_free_flags);\n\n      if constexpr (mitigations(pal_enforce_access))\n",
     "#  ifndef SNMALLOC_CH_NO_DECOMMIT\n"
     "      madvise(p, size, madvise_free_flags);\n"
     "#  endif\n\n      if constexpr (mitigations(pal_enforce_access))\n")

edit('src/snmalloc/backend_helpers/commitrange.h',
     "        PAL::notify_not_using(base.unsafe_ptr(), size);\n",
     "#ifdef SNMALLOC_CH_DECOMMIT_MIN_BITS\n"
     "        if (size >= bits::one_at_bit(SNMALLOC_CH_DECOMMIT_MIN_BITS))\n"
     "#endif\n"
     "          PAL::notify_not_using(base.unsafe_ptr(), size);\n")

# NUMA
(root / 'src/snmalloc/backend_helpers/chnumarange.h').write_text(r'''#pragma once

/// ClickHouse benchmark patch (SNMALLOC_CH_NUMA): a global range per NUMA node.

#include "../ds/ds.h"
#include "empty_range.h"
#include "lockrange.h"
#include "range_helpers.h"

#ifdef SNMALLOC_CH_NUMA
#  include <atomic>
#  include <stdlib.h>
#  include <sys/mman.h>
#  include <sys/syscall.h>
#  include <unistd.h>

namespace snmalloc
{
  struct ChNuma
  {
#  ifdef SNMALLOC_CH_SHARD_CPUS
    /// A range per group of SNMALLOC_CH_SHARD_CPUS consecutive CPUs instead of a range per NUMA node
    /// (CPUs of a node are numbered consecutively): less contention on the lock of a range.
    static constexpr size_t MAX_NODES = 256;

    /// Address space of one range: 256 GiB. It is only reserved; the buddy allocators never return it.
    static constexpr size_t REGION_BITS = 38;
#  else
    static constexpr size_t MAX_NODES = 8;

    /// Address space of one node: 4 TiB. It is only reserved; the buddy allocators never return it.
    static constexpr size_t REGION_BITS = 42;
#  endif
    static constexpr size_t REGION_SIZE = size_t(1) << REGION_BITS;

    /// The node whose global range the current thread is refilling from the OS.
    static inline thread_local size_t refill_node = 0;

    static inline std::atomic<uintptr_t> region_base{0};
    static inline std::atomic<uintptr_t> bump[MAX_NODES]{};

    static size_t current_node()
    {
      unsigned cpu = 0;
      unsigned node = 0;
      if (syscall(SYS_getcpu, &cpu, &node, nullptr) != 0)
        return 0;
#  ifdef SNMALLOC_CH_SHARD_CPUS
      node = cpu / SNMALLOC_CH_SHARD_CPUS;
#  endif
      return node < MAX_NODES ? node : MAX_NODES - 1;
    }

    static uintptr_t base()
    {
      uintptr_t b = region_base.load(std::memory_order_acquire);
      if (SNMALLOC_LIKELY(b != 0))
        return b;
      void* p = mmap(
        nullptr,
        MAX_NODES * REGION_SIZE,
        PROT_READ | PROT_WRITE,
        MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE,
        -1,
        0);
      if (p == MAP_FAILED)
        abort();
      uintptr_t expected = 0;
      if (!region_base.compare_exchange_strong(
            expected, reinterpret_cast<uintptr_t>(p)))
      {
        munmap(p, MAX_NODES * REGION_SIZE);
        return expected;
      }
      return reinterpret_cast<uintptr_t>(p);
    }

    static size_t node_of(uintptr_t addr)
    {
      uintptr_t off = addr - region_base.load(std::memory_order_relaxed);
      return off < MAX_NODES * REGION_SIZE ? off >> REGION_BITS : 0;
    }
  };

  /**
   * Source of address space: naturally aligned blocks from the region of the node `ChNuma::refill_node`.
   */
  template<typename PAL>
  class ChNumaPalRange
  {
  public:
    static constexpr bool Aligned = true;

    static constexpr bool ConcurrencySafe = true;

    using ChunkBounds = capptr::bounds::Arena;

    constexpr ChNumaPalRange() = default;

    capptr::Arena<void> alloc_range(size_t size)
    {
      if (bits::next_pow2_bits(size) >= ChNuma::REGION_BITS)
        return nullptr;

      size_t node = ChNuma::refill_node;
      uintptr_t start = ChNuma::base() + node * ChNuma::REGION_SIZE;
      uintptr_t end = start + ChNuma::REGION_SIZE;
      size_t align = bits::next_pow2(size);
      auto& b = ChNuma::bump[node];
      uintptr_t cur = b.load(std::memory_order_relaxed);
      while (true)
      {
        uintptr_t p = bits::align_up(cur == 0 ? start : cur, align);
        if (p + size > end)
          return nullptr;
        if (b.compare_exchange_weak(cur, p + size, std::memory_order_relaxed))
          return capptr::Arena<void>::unsafe_from(reinterpret_cast<void*>(p));
      }
    }
  };

  /**
   * Makes the supplied ParentRange into one global variable per NUMA node, each protected with a lock.
   */
  struct ChNumaGlobalRange
  {
    template<typename ParentRange = EmptyRange<>>
    class Type
    {
      using Locked = Pipe<ParentRange, LockRange>;

      inline static Locked per_node[ChNuma::MAX_NODES]{};

    public:
      static constexpr bool Aligned = ParentRange::Aligned;

      static constexpr bool ConcurrencySafe = true;

      using ChunkBounds = typename ParentRange::ChunkBounds;

      constexpr Type() = default;

      CapPtr<void, ChunkBounds> alloc_range(size_t size)
      {
        size_t node = ChNuma::current_node();
        ChNuma::refill_node = node;
        return per_node[node].alloc_range(size);
      }

      void dealloc_range(CapPtr<void, ChunkBounds> base, size_t size)
      {
        per_node[ChNuma::node_of(base.unsafe_uintptr())].dealloc_range(
          base, size);
      }
    };
  };
} // namespace snmalloc
#endif
''')
edit('src/snmalloc/backend_helpers/backend_helpers.h',
     '#include "buddy.h"\n',
     '#include "buddy.h"\n#include "chnumarange.h"\n')
edit('src/snmalloc/backend/standard_range.h',
     "      LogRange<2>,\n      GlobalRange>;\n",
     "      LogRange<2>,\n"
     "#ifdef SNMALLOC_CH_NUMA\n"
     "      ChNumaGlobalRange>;\n"
     "#else\n"
     "      GlobalRange>;\n"
     "#endif\n")
edit('src/snmalloc/backend/globalconfig.h',
     "    using Base = Pipe<\n      PalRange<Pal>,\n",
     "    using Base = Pipe<\n"
     "#ifdef SNMALLOC_CH_NUMA\n"
     "      ChNumaPalRange<Pal>,\n"
     "#else\n"
     "      PalRange<Pal>,\n"
     "#endif\n")
print('patched', root)
