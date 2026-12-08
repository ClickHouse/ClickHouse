# Startup symbol order

`programs/startup_symbol_order.txt` lists the functions that ClickHouse executes at startup and in a few common
queries, in the order of their first execution. The `clickhouse` binary is linked with `--symbol-ordering-file`
of this list (see `ENABLE_STARTUP_SYMBOL_ORDERING` in `programs/CMakeLists.txt`), so that these functions are
placed next to each other at the beginning of the code.

Why: a cold start of the binary (the executable not in the page cache, e.g. after a reboot, on a new machine,
or with a network disk) reads it from disk by page faults. Without the ordering, the functions that run at
startup are spread over the whole 400+ MiB of code, and every one of them faults in a page and its readahead
window. For `clickhouse local --query 'SELECT 1'`, the executed functions take 14 MiB, but the startup read
200 MiB of the executable in about 1450 major page faults. With the ordering, it reads 88 MiB in about 420
faults; the server reads 190 MiB instead of 290 MiB before it accepts connections.

## Regenerating

The nightly `NightlyStartupSymbolOrder` workflow (`ci/jobs/startup_symbol_order_nightly.py`) builds the release
configuration (ARM, ThinLTO) of master, regenerates the list from it, and keeps a pull request from the
`robot/startup-symbol-order` branch open while the functions of the list differ from the committed ones.

The list goes out of date slowly: functions that are renamed or removed are ignored by the linker, and new
functions are placed with the rest of the code. The list has to come from a build with ThinLTO, like the
binaries we ship: ThinLTO inlines and removes other functions than a build without it, and a list from a build
without it covers only about 70% of the functions that a release binary executes at startup.

To regenerate it by hand, use a build of the current source that has a symbol table (not stripped):

```
python3 utils/startup-symbol-order/generate.py build/programs/clickhouse
```

It traces two runs of the binary and merges them: `clickhouse local --query 'SELECT 1'`, and
`clickhouse server` with the packaged configuration from `programs/server` up to accepting connections, one
query over HTTP, a few common queries over a small MergeTree table (`TRAINING_QUERIES`, over HTTP and the
native protocol), and the shutdown. The functions of these queries follow the startup functions in the list,
so that the first queries after a cold start do not read their code from all over the executable. It takes
less than a minute.

`first_execution.py` is the tracer: it writes a breakpoint instruction at the entry of every function of the
symbol table under `ptrace`, and records each function when its breakpoint is hit for the first time. This
gives the exact and complete order, unlike sampling. It supports AArch64 and x86-64 Linux. Functions that the
linker folded into one (`--icf`) share an address; at most four of their names are listed. The range extension
thunks of the linker (`__AArch64ADRPThunk_<function>`) are not listed: the linker creates them after it has
ordered the code.

## How the linker matches the names

The linker gets the list in two forms:

- `--symbol-ordering-file` places the functions of the list next to each other, in the order of the list. It
  needs the exact name of a function.
- ThinLTO renames the local functions that it promotes to `<name>.llvm.<hash of the module>`. The hash changes
  with every change of the module and with the build configuration (a pull request build has no debug info, an
  official build has it), so such a name of the list exists only in the build that the list was traced from.
  For these functions, the build converts the list to a temporal profile in the text format of LLVM
  (`make_profile.cmake`), and `lld` reads it with `--irpgo-profile` and `--bp-startup-sort=function`. Its
  startup sort matches the functions by the name without the suffix, and places them right after the functions
  of the symbol ordering file. So the list does not have to come from the same build configuration, and a
  change of a module does not move its functions out of the startup code. They are placed after all functions
  of the symbol ordering file, i.e. also after the functions of the common queries.

The startup sort of `lld` replaces its sort of the functions by the call graph of a PGO profile, so a build with
`CLICKHOUSE_PGO_PROFILE_PATH` uses only the symbol ordering file.
