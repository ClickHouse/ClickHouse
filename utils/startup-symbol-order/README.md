# Startup symbol order

The link of the `clickhouse` binary places the functions that it executes at startup and in a few common queries next
to each other, in the order of their first execution (see `ENABLE_STARTUP_SYMBOL_ORDER_TRACING` in
`programs/CMakeLists.txt`). It is off by default; the release builds of CI enable it. The build has to run on the
platform that it is for, because it runs the binary.

Why: a cold start of the binary (the executable not in the page cache, e.g. after a reboot, on a new machine,
or with a network disk) reads it from disk by page faults. Without the ordering, the functions that run at
startup are spread over the whole 400+ MiB of code, and every one of them faults in a page and its readahead
window. For `clickhouse local --query 'SELECT 1'`, the executed functions take 14 MiB, but the startup read
200 MiB of the executable in about 1450 major page faults. With the ordering, it reads 88 MiB in about 420
faults; the server reads 190 MiB instead of 290 MiB before it accepts connections. The common functions of the
query pipeline end up next to each other as well, which is fewer misses of the instruction cache and of the
instruction TLB on small blocks.

## How the link works

`link.py` is the link launcher of the `clickhouse` target. It links the binary, runs `generate.py` on it, and runs
the same link command again: the command reads the list of the functions with `--symbol-ordering-file` from a file in
the build directory, which `generate.py` has rewritten in between; for the build system, the list is a byproduct of the
link. The first link leaves out the debug sections (`--strip-debug`): the tracer reads only the symbol table, and lld
removes the debug sections after ThinLTO, so the names of the functions and the cache of ThinLTO do not change. The
second link takes the native objects of ThinLTO from the cache of the first one, so in a build with ThinLTO it takes
about a minute and a half, and the trace about ten seconds. If a link or the trace fails, `link.py` removes the binary
of the first link and the list, so that the next build links again.

The list comes from the binary that it orders, because `--symbol-ordering-file` needs the exact names of the
functions, and other builds name and inline functions differently:

- ThinLTO renames the local functions that it promotes to `<name>.llvm.<hash of the module>`. The hash changes with
  every change of the module and with the build configuration (e.g. with the debug info).
- Clang CFI renames the body of a function whose address is taken to `<name>.cfi` (or `<name>.<hash>.cfi` for a
  local function), and `<name>` becomes its entry in a jump table. The checks also change what is inlined.
- A pull request that renames many functions (e.g. a type in many signatures) changes their names.

## Tracing

`generate.py` traces three runs of the binary at the same time and merges them: `clickhouse local --query 'SELECT 1'`,
`clickhouse server` with the packaged configuration from `programs/server` up to accepting connections, one
query over HTTP, a few common queries over a small MergeTree table (`TRAINING_QUERIES`, over HTTP and the
native protocol), the same query shapes over a Parquet and a Vortex file (`TRAINING_FORMATS`, over the native
protocol), selective queries over a second MergeTree table of two parts with a skewed key and a sparse column
(`TRAINING_EVENTS`, over the native protocol), and the shutdown, and `clickhouse keeper` with one node under a short load of reads, writes, lists and
multi requests from `keeper-bench` (`KEEPER_BENCH`) over plain and compressed sessions. The part of the first table is
smaller than the parts that get the default codec `ZSTD(3)`, so it is `LZ4`, except for three columns that name
`ZSTD(3)`: the queries read both. The functions of these queries follow the startup functions in the list, so that
the first queries after a cold start do not read their code from all over the executable. The functions that only
Keeper runs come last: they are its request path, which is then compact too. An untraced `clickhouse local` writes
the files before the trace; a format that the build does not have is skipped. A binary without `clickhouse keeper`
or `clickhouse keeper-bench` skips the Keeper run.

With `quick_startup`, the server reads the 64 MiB that follow the entry point (`_start`, the first function of the
list) into the page cache, so the code of the list should stay well below that.

To see the list of a binary by hand, use a build of the current source that has a symbol table (not stripped):

```
python3 utils/startup-symbol-order/generate.py build/programs/clickhouse order.txt
```

`first_execution.py` is the tracer: it writes a breakpoint instruction at the entry of every function of the
symbol table under `ptrace`, and records each function when its breakpoint is hit for the first time. This
gives the exact and complete order, unlike sampling. It supports AArch64 and x86-64 Linux. Functions that the
linker folded into one (`--icf`) share an address; at most four of their names are listed. The range extension
thunks of the linker (`__AArch64ADRPThunk_<function>`) are not listed: the linker creates them after it has
ordered the code.

The threads of the server interleave, so the order differs slightly between two runs, and so does the layout of the
code between two builds of the same source.
The nightly check of reproducible builds (`ci/jobs/reproducible_build.py`) builds without the tracing for this reason.
