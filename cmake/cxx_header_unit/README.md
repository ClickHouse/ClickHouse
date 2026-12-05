# C++20 header unit {#cxx-header-unit}

With `-DENABLE_CXX_HEADER_UNIT=1` (experimental, default OFF), the headers listed in this directory are compiled once
into a C++20 header unit, and the sources of `src`, `programs` and `utils` import it. The sources do not change, and
the build without the option does not change either.

## How it works {#how-it-works}

- `cmake/cxx_header_unit.cmake` writes `clickhouse_headers.cpp` in the build directory: it includes all public headers
  of libc++, the ClickHouse headers of `headers.txt`, and the headers of other libraries of `libraries.txt` (each as
  written in `#include`).
- This file is the only source of the object library `clickhouse_header_unit`, which has the options, the definitions
  and the include directories of `dbms`, so CMake compiles it with the flags of the importers. The options
  `-fmodule-header=user -xc++-user-header` make the compiler write a header unit instead of an object.
- Every importer gets `-fmodule-file=<the header unit>` and `--include=prelude.h`, which is
  `import "clickhouse_headers.cpp";`. The import makes all declarations and all macros of the header unit visible.
  When a source then includes a header of the header unit, the compiler does not enter it again.

No code is generated except the list of includes, and no tool other than the compiler is needed.

Unlike a named module, a header unit does not change the generated code: Clang does not import the bodies of functions
of `extern template` instantiations from a named module, so `PODArray::operator[]` and similar functions are not
inlined in its importers.

## Rules for the lists {#rules}

- The header unit has the include directories of `dbms` only, so a listed header of another library must be in them.

- A header unit can only be imported with the language options it was built with. Targets and sources with other
  options (like `-fno-builtin`) do not import it.
- An importer sees all names and all macros of the header unit, not only those of the headers it includes:
  - a name that a source defines again is ambiguous, and a name of the header unit can hide a name of an enclosing
    namespace (`DB::Memory` hides `::Memory` inside `namespace DB`);
  - a header whose macros break other code must not be listed. For example, `uv.h` includes `termios.h`, which defines
    `CR1`, a name of a parameter in headers of LLVM.
- A header that defines a namespace-scope variable with internal linkage and a dynamic initializer must not be listed:
  every importer would get a copy of the variable and of its initializer. The build checks it
  (`check_no_symbols.cmake`): an empty source that imports the header unit must have the same symbols as an empty
  source that does not.

## Compiler caches {#compiler-caches}

sccache (with mozilla/sccache#2516) and ccache 4.14 or newer include the contents of the header unit (`-fmodule-file=`)
in the cache keys of the importers, so a change of any listed header is a cache miss of every importer. Other
launchers are refused. A header unit contains absolute paths, so builds in different directories do not share cache
hits.
