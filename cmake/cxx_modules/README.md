# C++20 named modules {#cxx-modules}

With `-DENABLE_CXX_MODULES=1` (experimental, default OFF), the sources of `src`, `programs` and `utils` import the
C++20 named module `clickhouse`. The sources do not change, and the build without the option does not change either.

## The modules {#modules}

- `std` and `std.compat` are built from `contrib/llvm-project/libcxx/modules`, as libc++ generates them.
- `clickhouse` has the headers in its global module fragment: all public headers of libc++, the ClickHouse headers of
  `headers.txt`, and the headers of other libraries of `libraries.txt` (each as written in `#include`). Its purview
  has `export import std;`, `export import std.compat;` and the generated `export using` declarations of every
  namespace-scope entity with external linkage of these headers (except those of libc++, which `std` exports).

`generate_module.py` writes the module interface unit. The exports are written by the Clang plugin
`export_plugin.cpp`, so the option needs `llvm-config` and the headers of the same version of Clang as the compiler.

A module can only be imported with the language options it was built with. The modules are built with the flags of
`src/Interpreters/Context.cpp` (`CXX_MODULES_REPRESENTATIVE_SOURCE`) from `compile_commands.json`, with the include
directories of all sources of `src` and `programs`. Sources compiled with other options are listed in
`CXX_MODULES_EXCLUDED_SOURCES`.

## Compiler caches {#compiler-caches}

sccache (with mozilla/sccache#2516) and ccache 4.14 or newer include the contents of the modules (`-fmodule-file=`)
in the cache keys of the importers, so a change of any header of the module is a cache miss of every importer. Other
launchers are refused. The custom commands that build the modules are not cached. A module contains absolute paths,
so builds in different directories do not share cache hits.

## How the sources import the module {#import}

- Every importer gets `-include prelude.h`, which is `import clickhouse;`.
- Named modules do not export macros. For every header of the module, a stub repeats the macro definitions and the
  includes of the header, without its declarations. The first include directory of importers has the stubs under the
  spellings of the headers, so `#include <Common/Exception.h>` costs nothing: it defines the same macros as the header.
  `#include "..."` relative to the including file does not see the stubs and includes the header textually; its
  declarations merge with those of the module.
- Some headers stay textual (no stub, or the stub includes the header itself): C library headers that libc++ does
  not include (otherwise every importer would get macros like `CR1` of `termios.h`), the headers of the compiler,
  headers with entities of internal linkage in the global namespace (the `static inline` functions of OpenSSL that its
  macros use), and headers that the module includes more than once (like lists for X-macros).

## Rules for the code {#rules}

- An entity with internal linkage cannot be exported. A namespace-scope constant in a header is `inline constexpr`,
  not `static constexpr` or `constexpr` (which has internal linkage for a `const` variable). `generate_module.py`
  prints the entities of ClickHouse headers with internal linkage.
- A translation unit sees all names of the module, not only those of the headers it includes. A name that a source
  defines again (like a constant of `Common/Allocator.h`) is ambiguous, and a name of the module can hide a name of
  an enclosing namespace (`DB::Memory` hides `::Memory` inside `namespace DB`).

## Known problems {#problems}

- Clang 23 loses the default arguments of a member function declared in a class of the module after the translation
  unit defines the function out of line, so a later call without them fails ("too few arguments to function call"),
  or calls another overload. `Sema::MergeCXXFunctionDecl` looks for the previous declaration among the visible ones,
  and a declaration of the global module fragment is only reachable. As a workaround, the header of every source
  (`X.h` for `X.cpp`) is included textually after the import.
