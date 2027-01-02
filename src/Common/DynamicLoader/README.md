# Dynamic loader

A self-contained userspace dynamic loader. It maps a shared library (an ordinary `.so` built for the glibc
toolchain), applies its relocations, loads and links its dependencies recursively, runs its initializers, and
lets you call functions from it — all while living as a plain library inside a **statically linked** host binary
that has no dynamic linker of its own. It is, in effect, a small independent `dlopen`/`dlsym`/`dlclose`.

## Why

A statically linked program cannot use the system `dlopen`, because there is no `ld.so` in the process to do the
work. This loader fills that gap: it is the part of `ld.so` that maps and relocates objects, reimplemented as a
library so a static binary can load plugins at run time.

## Design assumptions

The loaded library is treated as a closed world that shares nothing with the host:

- **It does not use any symbol from the host binary.** Symbols are resolved within the opened library's own
  dependency closure, and then against a table of symbols the host *explicitly* provides (see
  `DynamicLoader::provideSymbol`). The host's own symbol table is never searched.
- **It brings its own runtime.** If it calls `malloc`, it must pull in a C library of its own; the loader loads
  and links that library like any other dependency (`DT_NEEDED`).
- **It must be well contained.** Because the host and the loaded library have separate runtimes, memory the
  library hands you must be released by *its* functions, not by the host's `free`.

## Usage

```cpp
#include <Common/DynamicLoader/DynamicLoader.h>

using namespace DB::DynamicLinker;

DynamicLoader loader;
loader.addSearchPath("/path/to/plugins");

LoadedLibrary * library = loader.open("/path/to/plugins/libexample.so");
auto function = loader.getSymbol<int (*)(int, int)>(library, "example_add");
int result = callLoadedFunction(function, 2, 3);
loader.close(library);
```

Call functions of a loaded object through `callLoadedFunction`. A plain indirect call is checked by Clang CFI
(`cfi-icall`) in a CFI build, and it traps, because code mapped at run time is not in the type tables of the host.

To satisfy a symbol the library imports but that lives in the host (for example a shim for a runtime facility the
library expects), register it before opening:

```cpp
loader.provideSymbol("host_log", reinterpret_cast<void *>(&hostLog));
```

## What it does, step by step

For each object it loads, the loader:

1. **Maps the segments.** It reads the ELF header and *program headers*, reserves one contiguous region, and
   maps every `PT_LOAD` segment into it with the right permissions, zero-filling the `.bss` tail. A segment
   that is both writable and executable is refused. The region is aligned to the largest segment alignment, even
   when it exceeds the page size. On AArch64, the executable segments of an object marked as compatible with
   branch target identification (BTI) are mapped as guarded pages when the CPU supports it. The
   *load bias* — the difference between where the object was mapped and its link-time base address — is added to
   every link-time address afterwards.
2. **Parses the dynamic section.** It locates the string table, symbol table, symbol hash table (GNU or the
   classic System-V one), the relocation tables (`RELA`, PLT, and the compact `RELR` form), the symbol
   versioning tables, the thread-local template, the initializer/finalizer arrays, and the list of required
   libraries.
3. **Loads dependencies.** It follows `DT_NEEDED` breadth-first, searching run paths (with `$ORIGIN` expanded),
   then explicit and `LD_LIBRARY_PATH` directories, then the default system directories. As in the system dynamic
   linker, the `DT_RUNPATH` of an object applies to its direct dependencies only, while `DT_RPATH` (used only when
   there is no `DT_RUNPATH`) applies to the whole tree of dependencies loaded through the object. Each name is resolved to a canonical path through the search path of the object that refers to
   it, and shared dependencies are deduplicated by that path. Unlike glibc, the loader does not treat a library
   that merely has the same name (or `DT_SONAME`) as already loaded: two plugins that each ship their own
   `libcodec.so` get one each.
4. **Applies relocations.** It rebases pointers (`RELATIVE`/`RELR`), fills the GOT/PLT (`GLOB_DAT`, `JUMP_SLOT`,
   absolute references), and wires up dynamic thread-local storage (`DTPMOD`/`DTPOFF`). Symbol lookups honor
   versioning and visibility: a reference from an object to its own protected, hidden or internal symbol binds
   to that symbol and is never preempted by another object. Relocations that need an indirect function
   (`IRELATIVE`, or any reference to a `STT_GNU_IFUNC` symbol) are applied in a second phase, after every object
   being loaded has its ordinary relocations in place, because the resolver is code of the defining object. Before
   a resolver runs, the indirect relocations of its object and of all the dependencies of that object are applied,
   so that the resolver can call into them.
5. **Hardens and initializes.** It makes the `PT_GNU_RELRO` region read-only, then runs `DT_INIT` and the
   `DT_INIT_ARRAY` functions with dependencies first. On `close`, every object that is neither open nor
   reachable from an open object - through `DT_NEEDED` or through an object its relocations are bound to - has
   its finalizers run, dependents before their dependencies, and only then is any of them unmapped. Destroying the loader tears
   down whatever is still open in the same order.

`open` is transactional: if any step fails, every object mapped by that call is unloaded again, so the loader is
left as it was and the call can be retried.

The header `ElfTypes.h` contains a glossary that deciphers the terse Unix/ELF abbreviations (`phdr`, `vaddr`,
`filesz`, `DT_*`, `PLT`, `GOT`, `RELRO`, `DTV`, `TCB`, `IFUNC`, …) into full names.

## Supported platforms

Linux on x86-64 and AArch64 (little-endian, 64-bit, `ET_DYN` objects). On other platforms the loader is not built.

## Limitations

These are deliberate boundaries, reported as clear errors rather than silently mishandled:

- **glibc's own `libc.so.6` cannot be loaded as-is.** It uses initial-exec thread-local variables (such as
  `errno`) and imports the dynamic linker's private (`GLIBC_PRIVATE`) interface. Both are outside what a loader
  inside a static host can provide. A well-contained library that carries its own minimal runtime works; loading
  the system glibc would additionally require shimming that private interface via `provideSymbol`.
- **Only the general-dynamic thread-local storage model is supported** (accesses routed through
  `__tls_get_addr`, which the loader supplies from its own per-thread implementation). Initial-exec and
  local-exec variables (`R_*_TPOFF64`) address storage at a fixed offset from the hardware thread pointer that
  the host runtime owns and cannot be extended. The TLS-descriptor model (`R_*_TLSDESC`) is likewise not
  supported. Note that GCC on AArch64 defaults to the descriptor dialect, so libraries with thread-local storage
  should be built with `-mtls-dialect=trad` (x86-64 already defaults to the general-dynamic model).
- **Exceptions cannot cross a loaded object.** The unwind tables of loaded objects are not registered with the
  unwinder, so an exception propagating through a frame of a loaded object terminates the process. Initializers,
  finalizers, and host functions called by loaded code (see `DynamicLoader::provideSymbol`) must not let an
  exception escape.
- **Thread-local blocks of a closed object are released lazily.** A thread frees its blocks of closed objects on
  its next access to thread-local storage of any loaded object, or when it exits.
- **`REL` relocations** (without an explicit addend) and **text relocations** (`DT_TEXTREL`, which write into
  read-only code) are not supported; 64-bit objects normally use `RELA` and position-independent code.
