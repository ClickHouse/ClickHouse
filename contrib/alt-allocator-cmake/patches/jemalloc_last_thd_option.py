#!/usr/bin/env python3
"""jemalloc_last_thd_option.py <contrib/jemalloc> : EXPERIMENT. Restores the "last thread" shortcut of the per-CPU arena
selection (removed upstream by "Remove last-thread shortcut from per-CPU arena selection") behind a run-time option,
`percpu_arena_last_thd:true` (default false = the current behavior of the fork), so that one binary can be measured
both ways. Idempotent."""
import sys
root = sys.argv[1]


def patch(path, old, new, marker):
    p = f'{root}/{path}'
    s = open(p).read()
    if marker in s:
        return
    assert s.count(old) == 1, (path, s.count(old))
    open(p, 'w').write(s.replace(old, new))


patch('include/jemalloc/internal/arena.h',
      "\tatomic_u_t binshard_next;\n",
      "\tatomic_u_t binshard_next;\n\n\t/* EXPERIMENT: the most recent thread that chose this arena (percpu_arena_last_thd). */\n\ttsdn_t *last_thd;\n",
      'tsdn_t *last_thd;')
patch('include/jemalloc/internal/percpu_arena.h',
      "extern percpu_arena_mode_t opt_percpu_arena;\n",
      "extern percpu_arena_mode_t opt_percpu_arena;\n/* EXPERIMENT: read the CPU only if another thread used the arena since. */\nextern bool opt_percpu_arena_last_thd;\n",
      'opt_percpu_arena_last_thd')
patch('src/percpu_arena.c',
      "percpu_arena_mode_t opt_percpu_arena = PERCPU_ARENA_DEFAULT;\n",
      "percpu_arena_mode_t opt_percpu_arena = PERCPU_ARENA_DEFAULT;\nbool opt_percpu_arena_last_thd = false;\n",
      'opt_percpu_arena_last_thd')
patch('include/jemalloc/internal/arena_inlines.h',
      "\t    && (arena_ind_get(ret) < percpu_arena_ind_limit())) {\n\t\tunsigned ind = percpu_arena_choose();\n\t\tif (arena_ind_get(ret) != ind) {\n\t\t\tpercpu_arena_update(tsd, ind);\n\t\t\tret = tsd_arena_get(tsd);\n\t\t}\n\t}\n",
      "\t    && (arena_ind_get(ret) < percpu_arena_ind_limit())\n\t    && (!opt_percpu_arena_last_thd\n\t        || ret->last_thd != tsd_tsdn(tsd))) {\n\t\tunsigned ind = percpu_arena_choose();\n\t\tif (arena_ind_get(ret) != ind) {\n\t\t\tpercpu_arena_update(tsd, ind);\n\t\t\tret = tsd_arena_get(tsd);\n\t\t}\n\t\tif (opt_percpu_arena_last_thd) {\n\t\t\tret->last_thd = tsd_tsdn(tsd);\n\t\t}\n\t}\n",
      'opt_percpu_arena_last_thd')
patch('src/arena.c',
      "\tarena->ind = ind;\n",
      "\tarena->ind = ind;\n\tarena->last_thd = NULL;\n",
      'arena->last_thd = NULL;')
patch('src/conf.c',
      "\t\t\tCONF_HANDLE_BOOL(opt_disable_large_size_classes,\n\t\t\t    \"disable_large_size_classes\");\n",
      "\t\t\tCONF_HANDLE_BOOL(opt_disable_large_size_classes,\n\t\t\t    \"disable_large_size_classes\");\n\t\t\tCONF_HANDLE_BOOL(opt_percpu_arena_last_thd,\n\t\t\t    \"percpu_arena_last_thd\");\n",
      'percpu_arena_last_thd')
print('patched', root)
