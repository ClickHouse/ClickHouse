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

`classify.py` puts every variable into one of these classes:

- `frozen`: the same in all snapshots.
- `settles`: changes after the first snapshot, but not between the last two.
  These are mostly variables that are initialized at the first use.
- `mutable`: differs between the last two snapshots.
- `depends`: the same in all snapshots, but a server with another configuration initializes it differently
  (see below).

The list gets the `frozen` variables that hold at least one pointer to the first instruction of a function.

The tools need `llvm-readelf`, `llvm-nm` and `llvm-cxxfilt`. Set `LLVM_BIN_DIR` if they are not in `PATH`.

## The configuration of the server matters

A library that the server initializes at startup with one configuration is initialized at the first use with
another. For example, gRPC is initialized at startup if the server listens on a gRPC port, and otherwise by
the first query that uses a gRPC client. So take a snapshot of a second server, with the default configuration,
when it is ready, and pass it to `classify.py` as `--other-configuration snapshot_default.bin`. A variable that
is zero in one of the two servers and set in the other, or holds different addresses of the binary, gets
the class `depends`.

## The list is not exact

A variable is `frozen` only with respect to the workload that ran between the snapshots. If some other code
writes the variable later, the server reports it in the log with the `Fatal` level and continues to work.
Then remove the variable from the list.

What the report has depends on the server setting `global_variables_read_only_after_startup`:

- `check` (the default): the name of the variable. The variables stay writable, and the server compares them
  with their previous values every second, so a wrong entry of the list cannot terminate a server.
- `report` (the tests in CI): the name of the variable and the stack trace of the writer. The variables are
  read-only, and the server lets a write proceed. It also shows a variable that is written with the value
  that it already has, or that is written and restored, which neither a snapshot nor `check` shows.

## The placement is checked after the link

The linker places sections, not variables: a listed variable brings every other variable of its section with it,
and those become read-only too. The build gives each variable a section of its own (`-fdata-sections`, and
`-mno-global-merge` for AArch64, where the compiler otherwise merges the global variables of a translation unit).

`check_placement.py <nm> <binary> <list>` runs after the link of `clickhouse` and fails the build if a variable
that is not in the list is placed between the markers.
