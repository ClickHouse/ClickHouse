# Ephyra property-based tests

Rust harnesses built with [Ephyra](https://github.com/datadog-labs/ephyra), a property-based testing library: a harness generates typed cases for one family of properties, checks them against a ClickHouse server, and shrinks every failure to a self-contained `case.sql`. The properties are fixed per harness; the generators are meant to be extended (by people or coding agents) toward the code that the nightly coverage shows they do not reach yet.

The library is copied into `vendor/` (`ephyra` and `ephyra-macros`, MIT license) from the `master` branch of the upstream repository, at the commit named in their `Cargo.toml`. To update it, run `cargo package --no-verify -p ephyra-macros -p ephyra` in an upstream checkout, unpack both `.crate` files over `vendor/`, keep the header comment and the `path` of the `ephyra-macros` dependency, drop the `[dev-dependencies]`, and run `cargo build --release` to update `Cargo.lock`.

| Harness | Server | Properties |
|---|---|---|
| `p01_tlp` | 1 | Ternary Logic Partitioning: `Q` equals the union of `Q WHERE p`, `Q WHERE NOT p`, `Q WHERE p IS NULL`, for WHERE, HAVING, aggregates and DISTINCT |
| `p02_norec` | 2 | NoREC: an optimized `WHERE p` count equals the unoptimized `sum(p)` count, with skip indexes and projections |
| `p03_optdiff` | 3 | Optimizer settings toggled one at a time (and halved to the responsible one) do not change results or errors, also over `remote()` |
| `p04_joins` | 4 | Every JOIN algorithm gives the same result, equal to a Rust reference join |
| `p05_storage` | 5 | Storage layouts (compact/wide parts, sparse columns, part counts, `FINAL`, PREWHERE) do not change results |
| `p06_formats` | 6 | Write and read back in every format gives the same values |
| `p07_casts` | 7 | Casts, arithmetic and `greatest`/`least`/`if` agree with a Rust model of the types |
| `p08_aggstate` | 8 | Aggregate states: partition and merge (`-State`/`-Merge`, distributed, stored) equal the direct aggregate |
| `p09_stateful` | 9 | Model-based sequences of INSERT, ALTER, mutations, merges and partition operations equal a Rust model |
| `p10_format_ast` | 10 | Formatting a parsed query and parsing it again is idempotent and keeps the result; tables reload after restart |
| `p11_access` | 11 | GRANT/REVOKE/roles: effective access equals a model; `SHOW GRANTS` round trip; stored entities parse on the previous release |
| `p12_backup` | 12 | BACKUP then RESTORE gives the same data and definitions, incrementally, per partition, and from the previous release |
| `p13_cache` | 13 | Reads through the filesystem cache equal direct reads, also under failpoints |
| `p14_distributed` | 14 | Parallel replicas, `remote()` and `Distributed` equal the local query |
| `p15_mv_dict` | 15 | Materialized view contents equal the query over the inserted blocks; `dictGet` equals a JOIN |

Each harness owns server number N of `srv.sh` (HTTP 18100+N, TCP 19100+N), so a crash in one harness does not disturb the others. Every harness binary has the same interface:

```
<harness> search <seed> <seconds> <out>   # writes <out>/findings/<signature>/<k>/case.sql and <out>/stats.json
<harness> repro <case.json or case.sql>   # exit 1 if the failure still reproduces
<harness> sample <seed> <n>               # print generated cases
```

## Running locally

```
cd tests/ephyra
cargo build --release
export EPHYRA_HOME=$PWD/tmp EPHYRA_SRV=$PWD/srv.sh CLICKHOUSE_BIN=/path/to/clickhouse
./srv.sh start 7
target/release/p07_casts search 1 300 tmp/p07
./srv.sh stop 7
```

Or the CI job: `python3 -m ci.praktika run "Ephyra (arm_release)" --workflow NightlyFuzzers --path /path/to/clickhouse --param budget=120,parallel=4,harness=p07_casts+p08_aggstate`.

`CLICKHOUSE_PREV_BIN` enables the cross-version properties (the CI job downloads the newest release of the previous minor version).

## CI

`ci/jobs/ephyra_job.py` runs the harnesses in three places:

* `NightlyFuzzers`: all harnesses, 40 minutes each, on `arm_release` and `arm_asan_ubsan`. New failures (not seen by the job in the last 30 days) are posted to Slack like SQLancer's.
* `NightlyCoverage`: all harnesses on the per-test coverage build, exported to `checks_coverage_lines` under the test names `ephyra/<harness>`.
* Pull requests with the `ci-ephyra` label, or changing `tests/ephyra`: the harnesses whose nightly coverage intersects the changed lines (or whose source paths in `harnesses.json` match a changed file), 12 minutes each. A failure that also reproduces with the master build is reported as pre-existing. The job does not block the merge.

A failure whose fingerprint `<harness>/<signature>` matches a line of `known_failures.tsv` is reported as XFAIL with the issue link. Add a line when you file an issue for a finding; remove it when the issue is fixed.
