The build of [Z3](https://github.com/Z3Prover/z3), an SMT solver. ClickHouse asks it whether a filter can be true,
see `src/Interpreters/FilterSatisfiability.h`.

`CMakeLists.txt` lists every source of `libz3`: all the components of Z3 but its command line shell and its tests.
Only what the plain SMT core reaches stays in the binary: the headers in `no_registrations/` compile out the
registration of the tactics by name, which would otherwise keep all of them, and the library is optimized for size.

The build of Z3 generates a few sources with Python and CMake scripts. Our build runs no scripts, so these files are
generated once for the version of the submodule and kept in `generated/`:

- `src/api/api_commands.cpp`, `src/api/api_log_macros.cpp`, `src/api/api_log_macros.h`: the log of the calls of the API;
- `src/ast/pattern/database.h`: the patterns of `src/ast/pattern/database.smt2` as a string;
- `src/cmd_context/z3_registrations.cpp`: the registration of the tactics, the probes and the parameters of all the components;
- `src/util/z3_version.h`: the version and the commit.

To update the submodule, build the new version with its own CMake and take the files and the list of the sources
from that build:

```bash
cmake -S contrib/z3 -B /tmp/z3-build -G Ninja -DCMAKE_BUILD_TYPE=Release -DZ3_BUILD_LIBZ3_SHARED=OFF
ninja -C /tmp/z3-build libz3

# The generated files are the sources and the headers of the build directory.
(cd /tmp/z3-build && find src -name '*.cpp' -o -name '*.h' | grep -v CMakeFiles)

# The sources of the library: everything that is compiled but `src/shell` and the generated files.
grep -o 'contrib/z3/src/[^ |]*\.cpp' /tmp/z3-build/build.ninja | grep -v '/shell/' | sort -u
```
