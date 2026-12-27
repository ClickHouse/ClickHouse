# Changelog

All notable changes to `ephyra` are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Changed

- Larger defaults: `Config::tests` is 100 000 (was 10 000), `target.tests`
  is 100 000 (was 256), and so are the checks behind `ephyra check` (`--tests`,
  and the generated `__ephyra_check_*` tests, were 10 000). A run stops at a
  default time budget of one minute (`budget_ms`, was none), which now bounds
  the targeted phase as well as the random phase and the shipped loops: once
  it is spent no phase tests another input, so a slow random phase can leave
  the targeted phase no time.
  `EPHYRA_BUDGET_MS=none` turns the budget off, and the `reproduce:` line of a
  failure found by mutation says so, since a rerun from its seed has to reach
  the same iteration.
  `verdict_contract` now runs `target` under slow clocks too, so its time-limit
  clause covers the targeted phase (entry `targeted-phase-ignores-budget`).
- `gens::one_of` and `gens::frequency` are combinators, like `map`: a value
  does not say which alternative produced it, so a choice has no shrinker,
  and mutation generates a fresh value from a fresh choice. They used to run
  every alternative's shrinker, and a random alternative's mutator, on every
  value, which gave values no alternative can produce (`(6, [4 bytes])` from
  a v4/v6 address choice), false failures under `target`, and aborted runs
  (described in #70). For alternatives that should shrink, give the value its
  alternative: an enum with `#[derive(Arbitrary)]`, or `dependent` over an
  index. A `recursive` generator whose top level is a choice has no shrinker
  either.
- `any::<integer>()`, `any::<f32>()` and `any::<f64>()` keep their mix of
  values but no longer get their hooks through a choice: they shrink and
  mutate with the hooks of the full range (integers) and of the bit patterns
  (floats), which hold for every value of the type.
- `gens::dependent` mutates by mutating the first value and generating the
  second afresh from it; it no longer mutates the second value in place.
- `ShrinkStats::rejected_not_smaller` and its field in the JSON report are
  gone, with the rule they counted.
- A checker's counterexample is shrunk only when that cannot run away with a
  broken shrinker: `check_shrinker` shrinks under the caller's `size` (a
  failing value larger than one already found is discarded), and the checks
  behind `ephyra check` report the generated value that exposed the problem,
  unshrunk.
- A property that returns `Result<T, E>` now requires `T: Testable` and takes
  the verdict of the `Ok` value: `Ok(false)`, `Ok(TestResult::Fail(..))` and
  `Ok(Err(..))` fail, `Ok(TestResult::Discard(..))` discards. It used to pass on
  every `Ok`. An `Ok` type that is no verdict no longer compiles. By Bruno
  Volpato (#63).
- `Status::Aborted` also covers a custom search that returned an error, and
  `report.abort` carries its message (see Fixed). By Bruno Volpato (#83).

### Fixed

- `gens::vec(..).len(range)` and `gens::string_len` panic on an empty range,
  as `gens::int` does. `len(3..3)`, `len(4..=3)` and `len(..0)` used to be
  accepted and generate lengths outside the range (#94). By Daniele.
- `ephyra check` finds the attributes however they are imported (#125):
  `use ephyra::generator;` with `#[generator]`, renames, `extern crate ephyra
  as e;`, paths through `crate`, `self` and `super`, re-exports, and `use
  ephyra::*;` or `use super::*;`. It used to know only the full path, so a
  package that imported them was checked for nothing and passed. Where a glob
  of another crate may supply a bare `#[generator]`, it warns. By lupodevelop
  (#155), extended here.
- `ephyra visualize` passes the names a request or a report gives only as
  names: a package, example or test name that is empty or starts with `-` is
  refused with 400, as is a package the workspace does not have (globs and
  versions too); and a test runs alone, even with `--cargo-args "--
  --nocapture"`, which used to run every test whose name contained it. By
  Bruno Volpato (#84).
- `ephyra visualize` answers only requests for itself: one `Host`,
  `127.0.0.1` or `localhost` with its port, and on a POST no `Origin` or one
  of the same. It used to answer any host name, so a DNS-rebinding page could
  read reports, run logs and source, and it took POSTs from any local port.
  Its pages cannot be framed. By Bruno Volpato (#85).
- `ephyra check` checks every library, whatever its first crate type
  (`cdylib`, `staticlib`, `dylib`, `proc-macro`), and runs test binaries with
  the library search path cargo uses; a library listed as `cdylib` first was
  skipped and the command passed. By Bruno Volpato (#86).
- `ephyra check` passes only cargo arguments to its build, and `ephyra
  visualize` reruns keep `--exact` when `--skip --exact` or `--logfile` take
  a value that looks like an option. By Bruno Volpato (#87).
- `ephyra test`, `check` and `visualize` replay the failures `cargo test`
  saved: they no longer move the regressions directory into their artifact
  directory, where a known failure was not replayed. By Bruno Volpato (#88).
- `ephyra test`, `check` and `visualize` add `-C instrument-coverage` to the
  rustc flags cargo would use (`build.rustflags`, `--config`, `RUSTFLAGS` or
  `CARGO_ENCODED_RUSTFLAGS`), instead of replacing configured flags and
  skipping the tests behind them, or losing coverage. By Bruno Volpato (#89).
- `#[ephyra::test]` and `#[ephyra::generator]` emit `#[::core::prelude::v1::test]`
  rather than `#[test]`, which resolved through the caller's imports: under
  `use ephyra::*;` or `use ephyra::test;`, every property failed to compile
  ("needs at least one parameter").
- A partial `EPHYRA_CONFIG` file overrides only the settings it names, at any
  depth (`{"shrink": {"max_steps": 5}}` keeps `no_shrink()`); `null` clears an
  optional setting. A file with only `{"max_size": 5}` used to reset the tests,
  the seed and every other setting to the defaults, which could hide a failure
  (#45). By Bruno Volpato (#77).
- `#[ephyra::test]` applies `tests`, `seed`, `max_size` and `failures` over
  `config = ...` in the order written, wherever `config` is; settings written
  before `config` were dropped without being type-checked (#55). A duplicate
  argument is a compile error. By Bruno Volpato (#81).
- Failures found by mutation are remembered: the regressions file keeps the
  original draw and the mutations that made the input (`Entry::mutations`),
  and the next run rebuilds and replays it. They used to be skipped, so a run
  under a new seed could pass on unchanged code. A failure whose mutations do
  not rebuild it is not saved, with a warning. Code that builds `Entry` or
  `Failure` literals must add `mutations` and `seed`. By Bruno Volpato
  (#74).
- `Run::wants_more`, `loops::fuzz`, `loops::target` and `loops::perf_fuzz`
  replay the replay point and the stored regressions before searching, once
  per run (`Run::remembered` is idempotent). Only `check` did, so a loop
  could print an `EPHYRA_REPLAY` line, save the failure, and pass on the next
  run; `finish` warns about remembered inputs a loop never tested. By Bruno
  Volpato (#68).
- A stored hash map whose values moved between keys no longer replays as the
  saved failure: replay compares whole entries of a reordered collection,
  keeping keys with their values, signs, quoted text and the order of other
  fields. By Bruno Volpato (#73).
- The time budget and the timeout start after coverage setup, so a run that
  waited for another run's coverage no longer stops before it tested what it
  should, and `report.duration` no longer counts the wait. By Bruno Volpato
  (#64).
- `loops::fuzz`, `loops::target` and `loops::perf_fuzz` keep the time budget
  and the timeout: they could run past both and pass. A timeout that expires
  during the last iteration gives `TimedOut`. By Bruno Volpato (#67).
- `#[ephyra::test(search = ...)]` fails the test when the search returns
  `Err` (an otherwise passing run is `Aborted`, with a `search_error`
  warning). The error was dropped, so a search that could not load its
  corpus passed without testing anything. By Bruno Volpato (#83).

- An explicit replay reports when the generator or property discarded the input
  (`replay point .. was discarded`, `report.replay.discarded`, a `replay_discarded`
  health warning), and a run that tested nothing else gives up instead of passing.
  Previously the report said the replay passed and the run passed. By Vincent Koc
  (#146).
- A stored regression the property now discards counts as stale, with a warning.
  It used to count as replayed and not failing.
- `gens::f32()` could generate and mutate to `1.0`, outside its documented
  `[0, 1)` (#40). Fix by Yusuf Eren Bozkurt (#137).
- `gens::f64_range` returned `hi` on every draw when `hi - lo` overflows
  (`f64_range(f64::MIN..=f64::MAX)`), and its mutation step went to a bound
  (#41). Fix by Bruno Volpato (#69).
- Properties whose names differ only in punctuation or non-ASCII letters
  shared a regressions file and replayed each other's saved failures (#48).
  Fix by Yusuf Eren Bozkurt (#136).
- Saved failures over `HashSet` and `HashMap` inputs were skipped as stale,
  so the next run could pass (#46). Fix by Bruno Volpato (#73).
- A regressions file lost entries when its last line had no newline (the
  next entry was glued onto it), and loaded as empty when one line was not
  UTF-8 (#59, two of its three causes).
- A run whose every input was discarded passed when a time budget, a zero
  budget or a loop ended it before the discard limit; it now gives up. By
  Bruno Volpato (#65).
- A panic in code after a `filter` that gave up aborted the run; the input
  now counts as discarded. By Bruno Volpato (#76).
- `Config::failures(n)` never ended when every input failed with fewer than
  `n` signatures; failing inputs now count toward `Config::tests` (#42). By
  Bruno Volpato (#66).
- The targeted phase ignored the run's discard limit, so a property that
  called `target` could pass with many times `max_discard_ratio * tests`
  discards (#102).
- The shrink driver skipped every candidate that printed longer than the
  failing input, so a bool never shrank; float shrinking stops at one. By
  Bruno Volpato (#71). The generator alone now decides what is simpler: the
  driver has no rule on a candidate's rendering at all, and the step and time
  budgets end every descent. Together with the reordered specials,
  `any::<f64>()` no longer offers 1.0 for 0.5 (#92).
- A panic in user code while a failure was shrunk escaped `check` and lost
  the failure. By Bruno Volpato (#72).
- A failure raised with `resume_unwind` was reported with an earlier handled
  panic's message and marked FLAKY (#58), or as `<non-string panic payload>`
  (#101).
- Two panics on one line were one failure to the shrinker, which could trade
  the failure found for the other one; the signature now has the column
  (#100).
- Replaying a point where the generator panicked passed (#97), and a replay
  with no seed reported a random seed instead of the point's (#98).
- `check_shrinker` and `check_mutator` could report a counterexample outside
  the support they were given (#113).
- `check_mutator` and `ephyra check` reuse the mutation seed on replay and
  honor the configured filter limit (#112). Seeded checks could miss a
  broken mutator or report a reproducible failure as flaky (#75). Existing
  replay points still load, but the mutants can differ from earlier versions.
- Feature histograms (numeric features, `target` scores, generator metrics)
  no longer hang on a value near `2^53`, where adding one does not move a
  float, nor drop, double-count or overrun values when the span overflows or
  bucket edges round (#56). By Bruno Volpato (#78).
- On Windows MSVC, the coverage counters are read from their 8-byte-aligned
  start. Reading from the address the profile runtime reports, one byte past a
  marker, aborted an instrumented debug build at the first snapshot, and in a
  release build read 5 calls as `5 << 56`. Windows coverage paths use forward
  slashes. By Bruno Volpato (#79).
- A function nothing calls, which the compiler leaves without counters, is
  reported as never reached (it was left out, so a report could show every
  function reached) and counts in `functions_total`; a coverage target inside
  it now matches it. The JSON report lists every unreached function and the
  text report up to five. By Bruno Volpato (#80).
- A feature's mean lies between its minimum and maximum: rounding could put
  the mean of 31 equal values above them.
- A passing `#[ephyra::test]` prints its report to standard output (shown with
  `--show-output` or `--nocapture`), and both it and `assert_passed()` write
  selected warnings (ignored settings, stale regressions, unmet `cover`
  conditions, replay points that did not fail) to standard error, which the
  test harness does not capture. A run with `EPHYRA_TESTS=1_000_000`, which is
  not an integer and is ignored, used to pass silently. By Bruno Volpato
  (#82).
- The note on a run that reached its time budget reads `(time budget
  reached)`. It said `(stopped by the time budget)`, which on `GAVE UP` read
  as the cause, though the targeted phase can continue and give up on
  discards after the budget ends the random phase. After Bruno Volpato (#65).
- `gens::dependent` could shrink to a pair outside its joint support when the
  inner generator filters: a regenerated second value whose filter ran out of
  attempts is no longer a candidate (#44).
- `gens::f32_bits()` shrank an infinity to itself; it now shrinks to
  `f32::MAX` / `f32::MIN` (#47).
- `any::<f32>()` and `any::<f64>()` shrank in cycles (`0.5 -> 1.0 -> 0.5`,
  `MAX -> inf -> MAX`): the special values are now listed in the order the
  float shrinker reduces.

### Added

- `#[ephyra(max_depth = N)]` on a type with `#[derive(Arbitrary)]` bounds a
  recursive type (fields `Box<Self>`, `Vec<Self>` or `Option<Box<Self>>`): at
  depth `N` a variant with a `Box<Self>` field is not chosen, a `Vec<Self>`
  is empty and an `Option<Box<Self>>` is `None`. A value shrinks first to
  each of its children, then field by field one level down, and mutation
  keeps the bound. With choices now combinators, this is how a recursive
  type shrinks: `Add(Add(Lit(9), Lit(31)), …)` failing on a sum of 50 or more
  shrinks to `Lit(50)`. Type-level `#[ephyra(...)]` attributes take several
  keys (`support = ..., max_depth = ...`).
- `tests/gen_contract_derived.rs`: one property over derived recursive types
  (`Box`, `Vec` and `Option<Box>` fields, depths 0 to 5, with `support`): the
  generator contract within `max_depth`, and a failure one leaf causes
  shrinking to that leaf. Three regression entries inject bugs a `max_depth`
  implementation could have (a fresh mutation drawn at the top level, an
  `Option` left `Some` at depth 0, children not offered as candidates) and
  show the property catches each.
- `tests/gen_contract.rs`: one property, every built-in generator keeps its
  contract (replay, support under generate, mutate and shrink, shrinking that
  settles, generation that spreads over the support), over generated
  arguments. It catches each of the generator bugs above.
- `tests/replay_contract.rs`: one property, a saved failure is replayed for
  its own property only: the regressions store against a model under
  generated names, saves and file edits, and a save-then-replay round trip
  for every kind of input. It catches each of the replay bugs above.
- `tests/verdict_contract.rs`: one property, a run's verdict matches what its
  inputs did: scripted properties in every return shape, under drawn settings
  (tests, discard ratio, `failures`, a zero budget, `target`, a filter that
  gives up), must end, fail if and only if an input failed, pass only on
  evidence, and never abort on a discard. It catches each of the runner bugs
  above.
- `ephyra-cli`, `check_finds_every_spelling_of_the_attributes`: over drawn
  crates whose functions spell the attributes every way Rust allows, and
  decoys that are another crate's, the index holds exactly ephyra's. Its
  expected answers agree with rustc's expansion of 100 drawn crates.
- `ephyra-cli`, `a_run_runs_only_what_it_names` and
  `only_this_server_is_answered`: whatever a run request names, `ephyra
  visualize` refuses it or runs a command that cargo and the test harness
  read as that package and example or exactly that test, with no option the
  user did not give; and whatever its `Host` and `Origin` headers, a request
  is answered exactly when it is for this server.
- `ephyra-cli`, `tests/agrees_with_cargo.rs`: over every pair of package and
  run settings, `ephyra test` starts the tests `cargo test` starts, with the same results,
  and builds with cargo's rustc flags plus instrumentation; `ephyra check`
  checks the library's generator whatever its crate types.
- `tests/report_contract.rs`: one property, what a report says is true: a
  failing report's message is what the property does on the counterexample,
  which fails the way the found input did; its replay point and seed reproduce
  it; the checkers' counterexamples lie in their support, and a mutation
  check's failure replays. Of every report, the summary line gives the
  verdict, counts and seed, and each feature summary counts every value the
  passing tests recorded once, with its mean and quantiles among them. It
  catches each of the report bugs above.
- `tests/coverage.rs`: one property, what coverage says is true: each
  function's counter reads the number of times it ran, across 256, and a run
  reports exactly the functions its inputs did not call as never reached,
  including functions without counters. CI runs the instrumented coverage
  suite on Windows too, and the regressions workflow has a Windows leg for
  bugs that show only there (`"os"` in an entry's `meta.json`).
- `tests/gen_contract.rs` covers `one_of` over structured alternatives.
- `regressions/`: every fixed bug as a reversed patch, with the properties
  that must catch it; CI checks fix and bug soundness on every pull request.
  CONTRIBUTING.md describes the method.

## [0.0.1] - 2026-10-29

The first release on crates.io.

### Added

- Coverage filter usability: `Config::coverage.filter`
  (`EPHYRA_COVERAGE_FILTER`) ignores surrounding whitespace, a leading `<`
  and a trailing `>`, and reads `>::` as `::`, so `<my_lib::Parser>`,
  `<my_lib::Parser` and `<my_lib::Parser>::parse` select what
  `my_lib::Parser` and `my_lib::Parser::parse` do; a type filter also
  covers its trait methods (`<my_lib::Parser as Trait>::m`). A filter that
  selects no functions (even when the property's own function is still
  tracked), or a crate filter that selects fewer than five, adds a
  `coverage_filter` health warning that says how to set the filter and
  notes when it is the property's own crate, the default that leaves a
  separate test crate covering only itself.

- Many distinct failures per run: `Config::failures(n)` (`EPHYRA_FAILURES`,
  the `failures` field of a JSON config, `#[ephyra::test(failures = n)]`)
  keeps searching past a failure until `n` distinct signatures are found or
  the budget ends. Signatures come from `ephyra::signature(name)` inside the
  property, else `Config::signature(f)` (given a `FailureInfo`), else the
  panic location, `returned false`, or the error message with numbers and
  quoted text blanked. Each new signature is shrunk while keeping it,
  remembered as a regression and listed in `Report::failures`
  (`DistinctFailure`: signature, count, failure); `Report::failure` stays
  the first. The text report adds a block per further failure. With the
  default of 1 nothing changes.
