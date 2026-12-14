#!/usr/bin/env python3
"""mimalloc_clickhouse.py <mimalloc checkout (v3.7.2)> : patches for the ClickHouse benchmark. Each is gated by a compile definition,
so the unpatched behavior remains available from the same sources.

Always:
  - `_mi_prim_thread_yield` uses `sched_yield` instead of `sleep(0)` (ClickHouse traps `sleep`).
MI_CH_NO_REALLOC_TAIL_RESET=1
  - `realloc` that shrinks a huge block in place does not `madvise` the unused tail (in ClickHouse every filtered column is
    allocated for the worst case and then shrunk: 420 thousand `madvise` calls in 14 seconds of four ClickBench queries).
MI_CH_NUMA_STRICT=1
  - an arena belongs to the NUMA node of the thread that reserved it; memory for a page is taken from the arenas of the node
    the thread is running on now (not the node where the thread was started), and a new arena is reserved before memory is
    taken from an arena of another node.
MI_CH_LIFO_FREE=1 (experiment)
  - a block freed by the thread that owns the page goes to the head of the allocation list of the page (the next allocation
    returns it while it is still in the CPU cache) instead of the separate `local_free` list, which is reused only after
    the whole allocation list is exhausted.
"""
import sys, pathlib, subprocess
root = pathlib.Path(sys.argv[1])
files = ['src/alloc/free.c', 'src/prim/unix/prim.c', 'include/mimalloc/alloc/alloc.h', 'src/arena/arena-page-alloc.c', 'src/arena/arena-alloc.c', 'src/arena/arena.c']
subprocess.check_call(['git', '-C', str(root), 'checkout', '--'] + files)

def edit(path, old, new, count=1):
    p = root / path; t = p.read_text()
    assert t.count(old) >= count, (path, old)
    p.write_text(t.replace(old, new, count))

# sched_yield
p = root / 'src/prim/unix/prim.c'; t = p.read_text()
i = t.index('_mi_prim_thread_yield'); j = t.index('sleep(0);', i)
t = t[:j] + 'sched_yield();' + t[j + len('sleep(0);'):]
t = t.replace('#include <unistd.h>', '#include <unistd.h>\n#include <sched.h>', 1)
p.write_text(t)

# realloc
edit('include/mimalloc/alloc/alloc.h',
     "  return (newsize > MI_LARGE_MAX_OBJ_SIZE && newsize >= size/2 && _mi_page_can_reset_tail(page));  // huge singleton pages\n",
     "#if MI_CH_NO_REALLOC_TAIL_RESET\n"
     "  return (newsize > MI_LARGE_MAX_OBJ_SIZE && newsize >= size/2 && mi_page_is_singleton(page));  // huge singleton pages: keep in place, the tail is released with the block\n"
     "#else\n"
     "  return (newsize > MI_LARGE_MAX_OBJ_SIZE && newsize >= size/2 && _mi_page_can_reset_tail(page));  // huge singleton pages\n"
     "#endif\n")
edit('include/mimalloc/alloc/alloc.h',
     "  if mi_unlikely(size > MI_LARGE_MAX_OBJ_SIZE && newsize < size) { _mi_page_reset_tail(page, p, newsize, size); }\n",
     "#if MI_CH_NO_REALLOC_TAIL_RESET\n"
     "  MI_UNUSED(page); MI_UNUSED(p); MI_UNUSED(newsize); MI_UNUSED(size);\n"
     "#else\n"
     "  if mi_unlikely(size > MI_LARGE_MAX_OBJ_SIZE && newsize < size) { _mi_page_reset_tail(page, p, newsize, size); }\n"
     "#endif\n")

# NUMA
edit('src/arena/arena-page-alloc.c',
     "  const int numa_node = (heap->numa_node >= 0 ? heap->numa_node : tld->numa_node);\n",
     "#if MI_CH_NUMA_STRICT\n"
     "  const int numa_node = (heap->numa_node >= 0 ? heap->numa_node : _mi_os_numa_node());  // where the thread runs now\n"
     "#else\n"
     "  const int numa_node = (heap->numa_node >= 0 ? heap->numa_node : tld->numa_node);\n"
     "#endif\n")
edit('src/arena/arena.c',
     "  if (numa_node<0 && mi_option_is_enabled(mi_option_arena_is_numa_local)) {\n",
     "#if MI_CH_NUMA_STRICT\n"
     "  if (numa_node<0) {\n"
     "#else\n"
     "  if (numa_node<0 && mi_option_is_enabled(mi_option_arena_is_numa_local)) {\n"
     "#endif\n")
edit('src/arena/arena-alloc.c',
     "  bool commit, bool allow_large, mi_arena_t* req_arena, size_t tseq, int numa_node, mi_memid_t* memid)\n{\n  // mi_assert_internal(slice_count <= _mi_slice_count_of_size(MI_ARENA_MAX_CHUNK_OBJ_SIZE));\n",
     "  bool commit, bool allow_large, mi_arena_t* req_arena, size_t tseq, int numa_node, mi_memid_t* memid, bool other_numa_nodes)\n{\n  // mi_assert_internal(slice_count <= _mi_slice_count_of_size(MI_ARENA_MAX_CHUNK_OBJ_SIZE));\n")
edit('src/arena/arena-alloc.c',
     "  if (numa_node < 0) return NULL;\n\n  // search again but now regardless of preferred numa affinity\n",
     "  if (numa_node < 0 || !other_numa_nodes) return NULL;\n\n  // search again but now regardless of preferred numa affinity\n")
# first search: only the own node when strict; the search after the reservation of a new arena: any node
edit('src/arena/arena-alloc.c',
     "  p = mi_arenas_try_find_free(heap, slice_count, alignment, align_offset, commit, allow_large, req_arena, tseq, numa_node, memid);\n  if (p != NULL) return p;\n\n  // did we need a specific arena?\n",
     "#if MI_CH_NUMA_STRICT\n"
     "  p = mi_arenas_try_find_free(heap, slice_count, alignment, align_offset, commit, allow_large, req_arena, tseq, numa_node, memid, req_arena != NULL);\n"
     "#else\n"
     "  p = mi_arenas_try_find_free(heap, slice_count, alignment, align_offset, commit, allow_large, req_arena, tseq, numa_node, memid, true);\n"
     "#endif\n"
     "  if (p != NULL) return p;\n\n  // did we need a specific arena?\n")
edit('src/arena/arena-alloc.c',
     "  p = mi_arenas_try_find_free(heap, slice_count, alignment, align_offset, commit, allow_large, req_arena, tseq, numa_node, memid);\n  if (p != NULL) return p;\n\n  return NULL;\n",
     "  p = mi_arenas_try_find_free(heap, slice_count, alignment, align_offset, commit, allow_large, req_arena, tseq, numa_node, memid, true);\n  if (p != NULL) return p;\n\n  return NULL;\n")
print('patched', root)

# LIFO reuse of locally freed blocks
edit('src/alloc/free.c',
     "  mi_block_t* lfree = page->local_free;\n"
     "  xused.used_alloc--;\n"
     "  mi_block_set_next(page, block, lfree);\n"
     "  page->xused = xused;\n"
     "  page->local_free = block;\n",
     "#if MI_CH_LIFO_FREE\n"
     "  mi_block_t* lfree = page->free;\n"
     "  xused.used_alloc--;\n"
     "  mi_block_set_next(page, block, lfree);\n"
     "  page->xused = xused;\n"
     "  page->free = block;\n"
     "  page->free_is_zero = false;\n"
     "#else\n"
     "  mi_block_t* lfree = page->local_free;\n"
     "  xused.used_alloc--;\n"
     "  mi_block_set_next(page, block, lfree);\n"
     "  page->xused = xused;\n"
     "  page->local_free = block;\n"
     "#endif\n")
