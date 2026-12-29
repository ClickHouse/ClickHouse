# Global variables that are read-only after startup

The server makes a set of global variables read-only when its startup is finished
(see `src/Common/ReadOnlyAfterInit.h`). The set is the list of symbol names in
`programs/ro_after_init_variables.txt`, which the linker reads as a symbol ordering file.
The tools in this directory find the candidates for the list.

## How the list is found

A variable is a candidate if it holds a pointer to a function and its bytes do not change after the startup
of the server. The second property is found by observation: the tools compare snapshots of the writable part
of the image (`.data` and `.bss`) of one server process.

1. Build `clickhouse` and start the server.
2. When the server is ready, take the first snapshot:
   `sudo ./snapshot.py <pid> <binary> snapshot0.bin`
3. Run a workload that is as wide as possible, for example a part of the stateless tests.
   Take the second snapshot. Run another workload and take the third snapshot.
4. Classify the variables and write the list:
   `./classify.py <binary> snapshot0.bin snapshot1.bin snapshot2.bin --table variables.tsv --list names.txt`

`classify.py` puts every variable into one of three classes:

- `frozen`: the same in all snapshots.
- `settles`: changes after the first snapshot, but not between the last two.
  These are mostly variables that are initialized at the first use.
- `mutable`: differs between the last two snapshots.

The list gets the `frozen` variables that hold at least one pointer to the first instruction of a function.

The tools need `llvm-readelf`, `llvm-nm` and `llvm-cxxfilt`. Set `LLVM_BIN_DIR` if they are not in `PATH`.

## The list is not exact

A variable is `frozen` only with respect to the workload that ran between the snapshots. If some other code
writes the variable later, the server reports it in the log with the `Fatal` level, with the name of the variable
and the stack trace of the writer, and lets the write proceed. Then remove the variable from the list.

A snapshot does not show a variable that is written with the value that it already has, or that is written
and restored between two snapshots. The report of the server shows these too.

## The placement is checked after the link

The linker places sections, not variables: a listed variable brings every other variable of its section with it,
and those become read-only too. The build gives each variable a section of its own (`-fdata-sections`, and
`-mno-global-merge` for AArch64, where the compiler otherwise merges the global variables of a translation unit).

`check_placement.py <nm> <binary> <list>` runs after the link of `clickhouse` and fails the build if a variable
that is not in the list is placed between the markers.
