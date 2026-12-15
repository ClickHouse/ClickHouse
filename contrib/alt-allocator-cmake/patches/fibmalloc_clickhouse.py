#!/usr/bin/env python3
"""fibmalloc_clickhouse.py <fibmalloc checkout (a7d1b6729e15)> <output directory> : the include tree of fibmalloc for ClickHouse.

Runs `scripts/standalone.py --headers-only --prefix <output directory>` of the checkout (it puts the `micron` library at the
commit that fibmalloc pins and fibmalloc itself into one include tree; a checkout of `micron` next to the fibmalloc checkout
is used when it has that commit, otherwise the commit is fetched) and patches the result. The script starts from the files
of the checkout every time. The output directory is the `ALT_ALLOCATOR_SOURCE_DIR` of the ClickHouse build.

Build fix, always applied:
  - `micron/simd/__bits/__neon_aes.hpp`: with clang on AArch64 and AES enabled (`-march=...+crypto`, as in ClickHouse) the header
    calls `__builtin_neon_vaeseq_v` and three more builtins that clang does not have. The allocator does not use these functions.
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
     "  // the freed mapping becomes the newest of its bin; the oldest ones leave when the bin or the budget is full\n"
     "  void\n"
     "  ch_direct_keep(__fib_direct &d) noexcept\n"
     "  {\n"
     "    const unsigned b = d.cache_bin;\n"
     "    if ( d.bytes > ch_direct_budget ) {\n"
     "      drop_direct(d);\n"
     "      return;\n"
     "    }\n"
     "    while ( ch_direct_count[b] && (ch_direct_count[b] == ch_direct_slots || ch_direct_bytes + d.bytes > ch_direct_budget) )\n"
     "      drop_direct(*ch_direct_take(b, 0));\n"
     "    for ( unsigned other = sizeof(usize) * 8; ch_direct_bytes + d.bytes > ch_direct_budget && other-- > 0; )\n"
     "      while ( ch_direct_count[other] && ch_direct_bytes + d.bytes > ch_direct_budget ) drop_direct(*ch_direct_take(other, 0));\n"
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
     "    // the most recently freed mapping of the bin that is large enough\n"
     "    for ( unsigned at = ch_direct_count[index]; at-- > 0; )\n"
     "      if ( ch_direct[index][at]->capacity >= size ) {\n"
     "        auto *cached = ch_direct_take(index, at);\n"
     "        micron::atom::store(&cached->live, true, micron::atomic_release);\n"
     "        return { cached->base, cached->capacity };\n"
     "      }\n"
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

print(f'patched fibmalloc in {root}')
