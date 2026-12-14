#!/usr/bin/env python3
"""rpmalloc_clickhouse.py <rpmalloc checkout (2.0.1)> : patches for the ClickHouse benchmark. Each is gated by a compile definition,
so the unpatched behavior remains available from the same sources (no definition = stock rpmalloc).

RPMALLOC_CH_NUMA=1
  - a thread gets one heap per NUMA node instead of a single heap; every allocation above 1 KiB is served by the heap of the
    node the thread runs on now (`getcpu`). A stock heap follows its thread: the pages it retains (free and partially used
    pages) were first touched on the node where the thread ran earlier, and are used from the other node after a migration.
    Released heaps are queued per node and reused for the same node. Smaller allocations stay in the first heap (fast path).
  - the cache of huge blocks (above 2 MiB) is per node: a mapping is cached for the node it was mapped on.
RPMALLOC_CH_NUMA_HEAP=0 / RPMALLOC_CH_NUMA_HUGE=0 (with RPMALLOC_CH_NUMA=1)
  - switch off one of the two parts (experiments).
RPMALLOC_CH_PAGE_FREE_MULT=N
  - a heap decommits its free pages when N times more of them have accumulated, and retains N times more (stock: decommit
    at 16 / 8 / 4 / 2 free pages of 64 KiB / 1 MiB / 4 MiB / 16 MiB, retain 4 / 2 / 1 / 1).
RPMALLOC_CH_PAGE_FREE_SHIFT=N
  - the opposite: the thresholds above are divided by 2^N (a heap retains fewer free pages).
RPMALLOC_CH_PAGE_POOL=<MiB> (with RPMALLOC_CH_NUMA=1)
  - a pool of free committed pages per NUMA node and page type, shared by the heaps of the node (a mutex per pool, up to
    <MiB> per pool). A heap with too many free pages hands them to the pool of its node instead of decommitting them
    (`madvise`), and a heap without free committed pages takes one from the pool before it commits new memory. The pages
    are decommitted only when the pool is full. Stock rpmalloc retains free pages per thread heap only, so the amount of
    retained memory grows with the number of threads, and every page above the threshold costs a `madvise` and page faults.
RPMALLOC_CH_COLLECT=1
  - before a heap takes a page that is not one of its own free committed pages (a page of the pool, a decommitted page or
    a new one), it takes the blocks freed by other threads from all its non-full pages of that page type (1 MiB, 4 MiB and
    16 MiB pages). Stock rpmalloc takes them only from the page it allocates from, so a page whose blocks were all
    freed by other threads stays in use until its owner allocates the same size class again.
RPMALLOC_CH_DEBUG=1
  - adds `rpmalloc_ch_debug_dump`: where the memory of the heaps is (free pages, used pages, blocks freed by other threads
    that wait for the owner thread). Call it from a debugger: `gdb -p <pid> -batch -ex 'call (void)rpmalloc_ch_debug_dump()'`;
    the output goes to /tmp/rpmalloc_ch_debug.txt.
RPMALLOC_CH_DECOMMIT_FREE=1
  - free pages are released with MADV_FREE instead of MADV_DONTNEED (experiment; the pages are not zero after that,
    so the "zero after recommit" shortcut of `calloc` is switched off).
RPMALLOC_CH_HUGE_REALLOC=1
  - `realloc` of a huge block (above 2 MiB) to a larger size first tries to extend the mapping in place (`mremap` without
    MREMAP_MAYMOVE: huge blocks must stay aligned to 256 MiB) instead of map + copy + unmap.

Existing definitions of rpmalloc used in the experiments: ENABLE_DECOMMIT=0, HUGE_CACHE_SLOT_COUNT, HUGE_CACHE_COMMITTED_LIMIT,
HUGE_CACHE_ENTRY_LIMIT, HUGE_CACHE_EPOCH_MS.
"""
import sys, pathlib, subprocess
root = pathlib.Path(sys.argv[1])
path = 'rpmalloc/rpmalloc.c'
subprocess.check_call(['git', '-C', str(root), 'checkout', '--', path])
text = (root / path).read_text()

def edit(old, new):
    global text
    assert text.count(old) == 1, (text.count(old), old)
    text = text.replace(old, new, 1)

# defaults of the gates
edit("#ifndef ENABLE_UNMAP\n",
     "#ifndef RPMALLOC_CH_NUMA\n"
     "#define RPMALLOC_CH_NUMA 0\n"
     "#endif\n"
     "#ifndef RPMALLOC_CH_NUMA_HEAP\n"
     "#define RPMALLOC_CH_NUMA_HEAP RPMALLOC_CH_NUMA\n"
     "#endif\n"
     "#ifndef RPMALLOC_CH_NUMA_HUGE\n"
     "#define RPMALLOC_CH_NUMA_HUGE RPMALLOC_CH_NUMA\n"
     "#endif\n"
     "#ifndef RPMALLOC_CH_PAGE_POOL\n"
     "#define RPMALLOC_CH_PAGE_POOL 0\n"
     "#endif\n"
     "#if RPMALLOC_CH_PAGE_POOL && !RPMALLOC_CH_NUMA_HEAP\n"
     "#error RPMALLOC_CH_PAGE_POOL requires RPMALLOC_CH_NUMA=1\n"
     "#endif\n"
     "#ifndef RPMALLOC_CH_COLLECT\n"
     "#define RPMALLOC_CH_COLLECT 0\n"
     "#endif\n"
     "#ifndef RPMALLOC_CH_DECOMMIT_FREE\n"
     "#define RPMALLOC_CH_DECOMMIT_FREE 0\n"
     "#endif\n"
     "#ifndef RPMALLOC_CH_HUGE_REALLOC\n"
     "#define RPMALLOC_CH_HUGE_REALLOC 0\n"
     "#endif\n"
     "#if RPMALLOC_CH_NUMA\n"
     "#include <sys/syscall.h>\n"
     "#define RPMALLOC_CH_MAX_NODES 8\n"
     "#endif\n"
     "#ifndef ENABLE_UNMAP\n")

# the node of a huge block: fills the padding of the span header, its size does not change
edit("\t//! Offset to start of mapped memory region\n\tuint32_t offset;\n",
     "\t//! Offset to start of mapped memory region\n\tuint32_t offset;\n"
     "#if RPMALLOC_CH_NUMA\n"
     "\t//! NUMA node a huge block was mapped on\n"
     "\tuint32_t ch_node;\n"
     "#endif\n")
edit("\t//! Memory map size\n\tsize_t mapped_size;\n",
     "\t//! Memory map size\n\tsize_t mapped_size;\n"
     "#if RPMALLOC_CH_NUMA\n"
     "\t//! 1 + NUMA node the heap serves (0: not assigned to a node)\n"
     "\tuint32_t ch_node;\n"
     "#endif\n")

edit("static _Thread_local heap_t* global_thread_heap TLS_MODEL = &global_heap_fallback;\n",
     "static _Thread_local heap_t* global_thread_heap TLS_MODEL = &global_heap_fallback;\n"
     "#if RPMALLOC_CH_NUMA\n"
     "//! Heaps of this thread per NUMA node, valid while the thread heap is ch_primary_heap\n"
     "static _Thread_local heap_t* ch_node_heap[RPMALLOC_CH_MAX_NODES] TLS_MODEL;\n"
     "static _Thread_local heap_t* ch_primary_heap TLS_MODEL;\n"
     "//! NUMA node of the current allocation\n"
     "static _Thread_local uint32_t ch_alloc_node TLS_MODEL;\n"
     "//! Released heaps for reuse on the same NUMA node (under the heap lock)\n"
     "static heap_t* ch_heap_queue[RPMALLOC_CH_MAX_NODES];\n"
     "#endif\n")

# release of free pages
edit("#if defined(MADV_DONTNEED)\n\tif (madvise(address, size, MADV_DONTNEED)) {\n",
     "#if RPMALLOC_CH_DECOMMIT_FREE\n\tif (madvise(address, size, MADV_FREE)) {\n"
     "#elif defined(MADV_DONTNEED)\n\tif (madvise(address, size, MADV_DONTNEED)) {\n")
edit("#if !defined(__APPLE__)\n\t// When page is recommitted,",
     "#if !defined(__APPLE__) && !RPMALLOC_CH_DECOMMIT_FREE\n\t// When page is recommitted,")
edit("\t\tglobal_page_free_overflow[itype] = page_can_decommit ? page_free_overflow_default[itype] : 0xFFFFFFFFU;\n",
     "\t\tglobal_page_free_overflow[itype] = page_can_decommit ? page_free_overflow_default[itype] : 0xFFFFFFFFU;\n"
     "#ifdef RPMALLOC_CH_PAGE_FREE_MULT\n"
     "\t\tconst uint32_t ch_page_free_retain_default[4] = {4, 2, 1, 1};\n"
     "\t\tif (page_can_decommit) {\n"
     "\t\t\tglobal_page_free_overflow[itype] = page_free_overflow_default[itype] * (RPMALLOC_CH_PAGE_FREE_MULT);\n"
     "\t\t\tglobal_page_free_retain[itype] = ch_page_free_retain_default[itype] * (RPMALLOC_CH_PAGE_FREE_MULT);\n"
     "\t\t}\n"
     "#endif\n"
     "#ifdef RPMALLOC_CH_PAGE_FREE_SHIFT\n"
     "\t\tconst uint32_t ch_page_free_retain_base[4] = {4, 2, 1, 1};\n"
     "\t\tif (page_can_decommit) {\n"
     "\t\t\tglobal_page_free_overflow[itype] = page_free_overflow_default[itype] >> (RPMALLOC_CH_PAGE_FREE_SHIFT);\n"
     "\t\t\tif (!global_page_free_overflow[itype])\n"
     "\t\t\t\tglobal_page_free_overflow[itype] = 1;\n"
     "\t\t\tglobal_page_free_retain[itype] = ch_page_free_retain_base[itype] >> (RPMALLOC_CH_PAGE_FREE_SHIFT);\n"
     "\t\t}\n"
     "#endif\n")

# pool of free pages per node
edit("static void\nheap_page_free_decommit(heap_t* heap, uint32_t page_type, uint32_t page_retain_count) {\n"
     "\tpage_t* page = heap->page_free[page_type];\n",
     "#if RPMALLOC_CH_PAGE_POOL\n"
     "//! Free committed pages shared by the heaps of a NUMA node. A free page has no live blocks, so no other thread\n"
     "//! refers to it and it can change its heap (heap_make_free_page_available sets the new one)\n"
     "typedef struct ch_page_pool_t {\n"
     "\tpthread_mutex_t lock;\n"
     "\tpage_t* head;\n"
     "\tatomic_size_t count;\n"
     "} __attribute__((aligned(128))) ch_page_pool_t;\n"
     "static ch_page_pool_t ch_page_pool[RPMALLOC_CH_MAX_NODES][4] = {\n"
     "    [0 ... RPMALLOC_CH_MAX_NODES - 1] = {[0 ... 3] = {PTHREAD_MUTEX_INITIALIZER, 0, 0}}};\n"
     "static const size_t ch_page_pool_limit[4] = {\n"
     "    ((size_t)(RPMALLOC_CH_PAGE_POOL) << 20) / SMALL_PAGE_SIZE, ((size_t)(RPMALLOC_CH_PAGE_POOL) << 20) / MEDIUM_SMALL_PAGE_SIZE,\n"
     "    ((size_t)(RPMALLOC_CH_PAGE_POOL) << 20) / MEDIUM_LARGE_PAGE_SIZE, ((size_t)(RPMALLOC_CH_PAGE_POOL) << 20) / LARGE_PAGE_SIZE};\n"
     "\n"
     "static int\n"
     "ch_page_pool_push(uint32_t node, uint32_t page_type, page_t* page) {\n"
     "\tch_page_pool_t* pool = &ch_page_pool[node][page_type];\n"
     "\tif (atomic_load_explicit(&pool->count, memory_order_relaxed) >= ch_page_pool_limit[page_type])\n"
     "\t\treturn 0;\n"
     "\tint pushed = 0;\n"
     "\tpthread_mutex_lock(&pool->lock);\n"
     "\tsize_t count = atomic_load_explicit(&pool->count, memory_order_relaxed);\n"
     "\tif (count < ch_page_pool_limit[page_type]) {\n"
     "\t\tpage->next = pool->head;\n"
     "\t\tpool->head = page;\n"
     "\t\tatomic_store_explicit(&pool->count, count + 1, memory_order_relaxed);\n"
     "\t\tpushed = 1;\n"
     "\t}\n"
     "\tpthread_mutex_unlock(&pool->lock);\n"
     "\treturn pushed;\n"
     "}\n"
     "\n"
     "static page_t*\n"
     "ch_page_pool_pop(uint32_t node, uint32_t page_type) {\n"
     "\tch_page_pool_t* pool = &ch_page_pool[node][page_type];\n"
     "\tif (!atomic_load_explicit(&pool->count, memory_order_relaxed))\n"
     "\t\treturn 0;\n"
     "\tpthread_mutex_lock(&pool->lock);\n"
     "\tpage_t* page = pool->head;\n"
     "\tif (page) {\n"
     "\t\tpool->head = page->next;\n"
     "\t\tatomic_store_explicit(&pool->count, atomic_load_explicit(&pool->count, memory_order_relaxed) - 1, memory_order_relaxed);\n"
     "\t}\n"
     "\tpthread_mutex_unlock(&pool->lock);\n"
     "\treturn page;\n"
     "}\n"
     "#endif\n"
     "\n"
     "static void\nheap_page_free_decommit(heap_t* heap, uint32_t page_type, uint32_t page_retain_count) {\n"
     "\tpage_t* page = heap->page_free[page_type];\n"
     "#if RPMALLOC_CH_PAGE_POOL\n"
     "\tif (heap->ch_node) {\n"
     "\t\t// The pages beyond the retained ones go to the pool of the node; they are decommitted when the pool is full\n"
     "\t\tpage_t* prev = 0;\n"
     "\t\twhile (page && page_retain_count) {\n"
     "\t\t\tprev = page;\n"
     "\t\t\tpage = page->next;\n"
     "\t\t\t--page_retain_count;\n"
     "\t\t}\n"
     "\t\tint pool_full = 0;\n"
     "\t\twhile (page && (page->is_decommitted == 0)) {\n"
     "\t\t\tpage_t* next = page->next;\n"
     "\t\t\tif (!pool_full && ch_page_pool_push(heap->ch_node - 1, page_type, page)) {\n"
     "\t\t\t\t// The page belongs to the pool now (another heap can already use it): only unlink it\n"
     "\t\t\t\tif (prev)\n"
     "\t\t\t\t\tprev->next = next;\n"
     "\t\t\t\telse\n"
     "\t\t\t\t\theap->page_free[page_type] = next;\n"
     "\t\t\t\t--heap->page_free_commit_count[page_type];\n"
     "\t\t\t\tpage = next;\n"
     "\t\t\t\tcontinue;\n"
     "\t\t\t}\n"
     "\t\t\tpool_full = 1;\n"
     "\t\t\tpage_decommit_memory_pages(page);\n"
     "\t\t\tif (page->is_decommitted == 0)\n"
     "\t\t\t\tbreak;\n"
     "\t\t\t--heap->page_free_commit_count[page_type];\n"
     "\t\t\tprev = page;\n"
     "\t\t\tpage = next;\n"
     "\t\t}\n"
     "\t\treturn;\n"
     "\t}\n"
     "#endif\n")
edit("\t// Check if there is a free page\n\tpage_t* page = heap->page_free[page_type];\n",
     "\t// Check if there is a free page\n\tpage_t* page = heap->page_free[page_type];\n"
     "#if RPMALLOC_CH_PAGE_POOL\n"
     "\tif (heap->ch_node && (!page || page->is_decommitted)) {\n"
     "\t\t// No free committed page in the heap: take one from the pool of the node\n"
     "\t\tpage_t* pool_page = ch_page_pool_pop(heap->ch_node - 1, page_type);\n"
     "\t\tif (pool_page) {\n"
     "\t\t\tif (heap_make_free_page_available(heap, size_class, pool_page) != 0)\n"
     "\t\t\t\treturn 0;\n"
     "\t\t\treturn pool_page;\n"
     "\t\t}\n"
     "\t}\n"
     "#endif\n")

# blocks freed by other threads
edit("static page_t*\nheap_get_page_generic(heap_t* heap, uint32_t size_class) {\n",
     "#if RPMALLOC_CH_COLLECT\n"
     "//! Take the blocks freed by other threads from all non-full pages of the page type, so that the pages whose blocks\n"
     "//! were all freed elsewhere become free\n"
     "static NOINLINE void\n"
     "ch_heap_collect_thread_free(heap_t* heap, page_type_t page_type) {\n"
     "\tfor (uint32_t size_class = 0; size_class < SIZE_CLASS_COUNT; ++size_class) {\n"
     "\t\tif (get_page_type(size_class) != page_type)\n"
     "\t\t\tcontinue;\n"
     "\t\tpage_t* page = heap->page_available[size_class];\n"
     "\t\twhile (page) {\n"
     "\t\t\tpage_t* next = page->next;\n"
     "\t\t\tif (atomic_load_explicit(&page->thread_free, memory_order_relaxed) != 0) {\n"
     "\t\t\t\t// A concurrent free either lands in the list taken here, or starts a new list\n"
     "\t\t\t\tunsigned long long thread_free = atomic_exchange_explicit(&page->thread_free, 0, memory_order_acquire);\n"
     "\t\t\t\tblock_t* head = 0;\n"
     "\t\t\t\tuint32_t count = page_block_from_thread_free_list(page, thread_free, &head);\n"
     "\t\t\t\tif (count) {\n"
     "\t\t\t\t\tblock_t* tail = head;\n"
     "\t\t\t\t\tfor (uint32_t iblock = 1; iblock < count; ++iblock)\n"
     "\t\t\t\t\t\ttail = tail->next;\n"
     "\t\t\t\t\ttail->next = page->local_free;\n"
     "\t\t\t\t\tpage->local_free = head;\n"
     "\t\t\t\t\tpage->local_free_count += count;\n"
     "\t\t\t\t\tpage->block_used -= count;\n"
     "\t\t\t\t\t_rpmalloc_stat_add_free(page->heap, page->size_class, count);\n"
     "\t\t\t\t\tif (page->block_used == 0)\n"
     "\t\t\t\t\t\tpage_available_to_free(page);\n"
     "\t\t\t\t}\n"
     "\t\t\t}\n"
     "\t\t\tpage = next;\n"
     "\t\t}\n"
     "\t}\n"
     "}\n"
     "#endif\n"
     "\n"
     "static page_t*\nheap_get_page_generic(heap_t* heap, uint32_t size_class) {\n")
edit("\t// Check if there is a free page\n\tpage_t* page = heap->page_free[page_type];\n",
     "#if RPMALLOC_CH_COLLECT\n"
     "\tif ((page_type != PAGE_SMALL) && (!heap->page_free[page_type] || heap->page_free[page_type]->is_decommitted))\n"
     "\t\tch_heap_collect_thread_free(heap, page_type);\n"
     "#endif\n"
     "\t// Check if there is a free page\n\tpage_t* page = heap->page_free[page_type];\n")

# cache of huge blocks per node
edit("static huge_cache_t global_huge_cache;\n",
     "#if RPMALLOC_CH_NUMA_HUGE\n"
     "//! A cache per NUMA node: a mapping is cached for the node it was mapped on and is reused only from that node\n"
     "static huge_cache_t ch_huge_cache[RPMALLOC_CH_MAX_NODES];\n"
     "static _Thread_local uint32_t ch_huge_cache_node TLS_MODEL;\n"
     "#define global_huge_cache (ch_huge_cache[ch_huge_cache_node])\n"
     "#else\n"
     "static huge_cache_t global_huge_cache;\n"
     "#endif\n")
edit("\tif (committed_size > HUGE_CACHE_ENTRY_LIMIT)\n\t\treturn 0;\n",
     "\tif (committed_size > HUGE_CACHE_ENTRY_LIMIT)\n\t\treturn 0;\n"
     "#if RPMALLOC_CH_NUMA_HUGE\n"
     "\tch_huge_cache_node = span->ch_node % RPMALLOC_CH_MAX_NODES;\n"
     "#endif\n")
edit("\t// Racy emptiness peek is fine - a missed entry only costs a fresh mapping\n",
     "#if RPMALLOC_CH_NUMA_HUGE\n"
     "\tch_huge_cache_node = ch_alloc_node;\n"
     "#endif\n"
     "\t// Racy emptiness peek is fine - a missed entry only costs a fresh mapping\n")
edit("\t\t\tspan->offset = (uint32_t)offset;\n\t\t\tspan->mapped_size = mapped_size;\n\t\t}\n\t\tspan->page.heap = heap;\n",
     "\t\t\tspan->offset = (uint32_t)offset;\n\t\t\tspan->mapped_size = mapped_size;\n"
     "#if RPMALLOC_CH_NUMA\n"
     "\t\t\tspan->ch_node = ch_alloc_node;\n"
     "#endif\n"
     "\t\t}\n\t\tspan->page.heap = heap;\n")
edit("\thuge_cache_flush();\n#endif\n",
     "#if RPMALLOC_CH_NUMA_HUGE\n"
     "\tfor (uint32_t inode = 0; inode < RPMALLOC_CH_MAX_NODES; ++inode) {\n"
     "\t\tch_huge_cache_node = inode;\n"
     "\t\thuge_cache_flush();\n"
     "\t}\n"
     "#else\n"
     "\thuge_cache_flush();\n"
     "#endif\n"
     "#endif\n")

# heaps per node
edit("\theap->next = global_heap_queue;\n\tglobal_heap_queue = heap;\n\theap_lock_release();\n}\n",
     "#if RPMALLOC_CH_NUMA\n"
     "\t// A released heap is not owned by any thread: a new thread can get the thread pointer of the old one\n"
     "\theap->owner_thread = 1;\n"
     "\tif (heap->ch_node) {\n"
     "\t\theap->next = ch_heap_queue[heap->ch_node - 1];\n"
     "\t\tch_heap_queue[heap->ch_node - 1] = heap;\n"
     "\t\theap_lock_release();\n"
     "\t\treturn;\n"
     "\t}\n"
     "#endif\n"
     "\theap->next = global_heap_queue;\n\tglobal_heap_queue = heap;\n\theap_lock_release();\n}\n"
     "\n"
     "#if RPMALLOC_CH_NUMA\n"
     "static inline uint32_t\n"
     "ch_current_node(void) {\n"
     "\tunsigned int cpu = 0;\n"
     "\tunsigned int node = 0;\n"
     "\tif (syscall(SYS_getcpu, &cpu, &node, (void*)0) != 0)\n"
     "\t\treturn 0;\n"
     "\treturn (uint32_t)node % RPMALLOC_CH_MAX_NODES;\n"
     "}\n"
     "\n"
     "//! Assign a heap of the current thread to the given NUMA node. The heap takes and reuses memory only while its\n"
     "//! thread runs on that node, so the pages it retains are not carried to another node when the thread migrates\n"
     "static NOINLINE heap_t*\n"
     "ch_numa_heap_assign(heap_t* primary, uint32_t node) {\n"
     "\tif (ch_primary_heap != primary) {\n"
     "\t\tfor (uint32_t inode = 0; inode < RPMALLOC_CH_MAX_NODES; ++inode)\n"
     "\t\t\tch_node_heap[inode] = 0;\n"
     "\t\tch_primary_heap = primary;\n"
     "\t\tif (!primary->ch_node) {\n"
     "\t\t\t// The thread heap serves the node where the thread makes its first allocation routed by node\n"
     "\t\t\tprimary->ch_node = node + 1;\n"
     "\t\t\tch_node_heap[node] = primary;\n"
     "\t\t\treturn primary;\n"
     "\t\t}\n"
     "\t\tch_node_heap[primary->ch_node - 1] = primary;\n"
     "\t\tif (primary->ch_node == (node + 1))\n"
     "\t\t\treturn primary;\n"
     "\t}\n"
     "\theap_t* heap = 0;\n"
     "\theap_lock_acquire();\n"
     "\tif (ch_heap_queue[node]) {\n"
     "\t\theap = ch_heap_queue[node];\n"
     "\t\tch_heap_queue[node] = heap->next;\n"
     "\t\theap->next = global_heap_used;\n"
     "\t\theap->prev = 0;\n"
     "\t\tif (global_heap_used)\n"
     "\t\t\tglobal_heap_used->prev = heap;\n"
     "\t\tglobal_heap_used = heap;\n"
     "\t}\n"
     "\theap_lock_release();\n"
     "\tif (heap) {\n"
     "\t\theap->owner_thread = get_thread_id();\n"
     "#if ENABLE_STATISTICS\n"
     "\t\tatomic_fetch_add_explicit(&global_statistics.heap_count, 1, memory_order_relaxed);\n"
     "#endif\n"
     "\t} else {\n"
     "\t\theap = heap_allocate(0);\n"
     "\t\tif (!heap)\n"
     "\t\t\treturn primary;\n"
     "\t\theap->ch_node = node + 1;\n"
     "\t}\n"
     "\tch_node_heap[node] = heap;\n"
     "\treturn heap;\n"
     "}\n"
     "\n"
     "static inline heap_t*\n"
     "ch_numa_heap(heap_t* primary) {\n"
     "\tuint32_t node = ch_current_node();\n"
     "\tch_alloc_node = node;\n"
     "#if RPMALLOC_CH_NUMA_HEAP\n"
     "\tif (UNEXPECTED(primary->id == 0))\n"
     "\t\treturn primary;\n"
     "\theap_t* heap = (ch_primary_heap == primary) ? ch_node_heap[node] : 0;\n"
     "\tif (EXPECTED(heap != 0))\n"
     "\t\treturn heap;\n"
     "\treturn ch_numa_heap_assign(primary, node);\n"
     "#else\n"
     "\treturn primary;\n"
     "#endif\n"
     "}\n"
     "#endif\n")
edit("heap_allocate_block_generic(heap_t* heap, size_t size, unsigned int zero) {\n",
     "heap_allocate_block_generic(heap_t* heap, size_t size, unsigned int zero) {\n"
     "#if RPMALLOC_CH_NUMA\n"
     "\theap = ch_numa_heap(heap);\n"
     "#endif\n")
edit("\tif (heap != global_heap_default) {\n\t\theap_release(heap);\n\t\tset_thread_heap(global_heap_default);\n",
     "\tif (heap != global_heap_default) {\n"
     "#if RPMALLOC_CH_NUMA\n"
     "\t\tif (ch_primary_heap == heap) {\n"
     "\t\t\tfor (uint32_t inode = 0; inode < RPMALLOC_CH_MAX_NODES; ++inode) {\n"
     "\t\t\t\tif (ch_node_heap[inode] && (ch_node_heap[inode] != heap))\n"
     "\t\t\t\t\theap_release(ch_node_heap[inode]);\n"
     "\t\t\t\tch_node_heap[inode] = 0;\n"
     "\t\t\t}\n"
     "\t\t}\n"
     "\t\tch_primary_heap = 0;\n"
     "#endif\n"
     "\t\theap_release(heap);\n\t\tset_thread_heap(global_heap_default);\n")

# realloc of a huge block in place
edit("\t\t\tif (!old_size)\n"
     "\t\t\t\told_size = ((size_t)span->page_size * (size_t)span->page_count) - (size_t)pointer_diff(block, span);\n",
     "\t\t\tif (!old_size)\n"
     "\t\t\t\told_size = ((size_t)span->page_size * (size_t)span->page_count) - (size_t)pointer_diff(block, span);\n"
     "#if RPMALLOC_CH_HUGE_REALLOC && defined(__linux__)\n"
     "\t\t\tsize_t ch_committed = (size_t)span->page_size * (size_t)span->page_count;\n"
     "\t\t\tif ((size > (ch_committed - (size_t)pointer_diff(block, span))) && (block == block_start) && !span->offset &&\n"
     "\t\t\t    (span->mapped_size == ch_committed) && !(flags & RPMALLOC_NO_PRESERVE)) {\n"
     "\t\t\t\t// Extend the mapping in place: the block must stay aligned to the span size, so it cannot move.\n"
     "\t\t\t\t// Same overallocation as below to avoid one system call per small increase\n"
     "\t\t\t\tsize_t ch_usable = ch_committed - SPAN_HEADER_SIZE;\n"
     "\t\t\t\tsize_t ch_lower_bound = ch_usable + (ch_usable >> 2) + (ch_usable >> 3);\n"
     "\t\t\t\tsize_t ch_new_size = get_page_aligned_size(((size > ch_lower_bound) ? size : ch_lower_bound) + SPAN_HEADER_SIZE);\n"
     "\t\t\t\tif (((ch_new_size / span->page_size) <= 0xFFFFFFFFULL) &&\n"
     "\t\t\t\t    (mremap(span, ch_committed, ch_new_size, 0) == (void*)span)) {\n"
     "\t\t\t\t\tspan->page_count = (uint32_t)(ch_new_size / span->page_size);\n"
     "\t\t\t\t\tspan->mapped_size = ch_new_size;\n"
     "\t\t\t\t\treturn block;\n"
     "\t\t\t\t}\n"
     "\t\t\t}\n"
     "#endif\n")

text += r"""
#if defined(RPMALLOC_CH_DEBUG) && RPMALLOC_CH_DEBUG
#include <stdio.h>
#include <fcntl.h>
//! Where the memory of the heaps is. Call from a debugger while the process is stopped: takes no locks, allocates nothing
__attribute__((used, retain)) void
rpmalloc_ch_debug_dump(void) {
	static char buf[16384];
	static const char* type_name[4] = {"small 64K", "medium 1M", "medium 4M", "large 16M"};
	size_t free_committed[4] = {0}, free_decommitted[4] = {0}, used_pages[4] = {0}, used_touched[4] = {0}, used_blocks[4] = {0};
	size_t page_deferred[4] = {0}, heap_deferred[4] = {0}, span_count[4] = {0}, idle_owner_used[4] = {0};
	size_t heap_count[2] = {0, 0};
	heap_t* lists[2 + 8] = {global_heap_used, global_heap_queue};
	unsigned int list_count = 2;
#if RPMALLOC_CH_NUMA
	for (unsigned int inode = 0; inode < RPMALLOC_CH_MAX_NODES; ++inode)
		lists[list_count++] = ch_heap_queue[inode];
#endif
	for (unsigned int ilist = 0; ilist < list_count; ++ilist) {
		for (heap_t* heap = lists[ilist]; heap; heap = heap->next) {
			++heap_count[ilist ? 1 : 0];
			for (unsigned int itype = 0; itype < 4; ++itype) {
				for (block_t* block = (block_t*)atomic_load_explicit(&heap->thread_free[itype], memory_order_relaxed); block;
				     block = block->next) {
					span_t* block_span = block_get_span(block);
					heap_deferred[itype] += span_get_page_from_block(block_span, block)->block_size;
				}
				for (unsigned int ispan = 0; ispan < 2; ++ispan) {
					for (span_t* span = ispan ? heap->span_used[itype] : heap->span_partial[itype]; span; span = span->next) {
						++span_count[itype];
						for (uint32_t ipage = 0; ipage < span->page_initialized; ++ipage) {
							page_t* page = pointer_offset(span, (size_t)span->page_size * ipage);
							if (page->is_free) {
								if (page->is_decommitted)
									free_decommitted[itype] += span->page_size;
								else
									free_committed[itype] += span->page_size;
								continue;
							}
							size_t touched = PAGE_HEADER_SIZE + (size_t)page->block_initialized * page->block_size;
							size_t deferred =
							    (size_t)(atomic_load_explicit(&page->thread_free, memory_order_relaxed) >> 32) * page->block_size;
							used_pages[itype] += span->page_size;
							used_touched[itype] += (touched < span->page_size) ? touched : span->page_size;
							used_blocks[itype] += (size_t)page->block_used * page->block_size;
							page_deferred[itype] += deferred;
							if (ilist)
								idle_owner_used[itype] += span->page_size;
						}
					}
				}
			}
		}
	}
	int len = snprintf(buf, sizeof(buf), "heaps: %zu used by threads, %zu released\n", heap_count[0], heap_count[1]);
	for (unsigned int itype = 0; itype < 4; ++itype) {
		size_t pool = 0;
#if RPMALLOC_CH_PAGE_POOL
		for (unsigned int inode = 0; inode < RPMALLOC_CH_MAX_NODES; ++inode)
			pool += atomic_load_explicit(&ch_page_pool[inode][itype].count, memory_order_relaxed) * (size_t)((itype == 0) ? SMALL_PAGE_SIZE : (itype == 1) ? MEDIUM_SMALL_PAGE_SIZE : (itype == 2) ? MEDIUM_LARGE_PAGE_SIZE : LARGE_PAGE_SIZE);
#endif
		len += snprintf(buf + len, sizeof(buf) - (size_t)len,
		                "%s: spans %zu, MiB: free committed %zu (of them in pools %zu), free decommitted %zu, used pages %zu "
		                "(initialized blocks %zu, blocks not free %zu, of them freed by other threads and waiting for the owner: %zu in pages + %zu in heaps), "
		                "used pages of released heaps %zu\n",
		                type_name[itype], span_count[itype], free_committed[itype] >> 20, pool >> 20, free_decommitted[itype] >> 20,
		                used_pages[itype] >> 20, used_touched[itype] >> 20, used_blocks[itype] >> 20, page_deferred[itype] >> 20,
		                heap_deferred[itype] >> 20, idle_owner_used[itype] >> 20);
	}
	int fd = open("/tmp/rpmalloc_ch_debug.txt", O_WRONLY | O_CREAT | O_TRUNC, 0644);
	if (fd >= 0) {
		(void)!write(fd, buf, (size_t)len);
		close(fd);
	}
}
#endif
"""
(root / path).write_text(text)
print('patched', root / path)
