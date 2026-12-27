// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! Run configuration.
//!
//! All fields are public so a test can use struct-update syntax, and every
//! scalar field has a chainable setter, named after the field (without the
//! `_ms` unit suffix for `budget` and `timeout`):
//!
//! ```
//! use ephyra::Config;
//!
//! let a = Config { tests: 1000, seed: Some(7), ..Config::default() };
//! let b = Config::default().tests(1000).seed(7);
//! assert_eq!(a, b);
//! ```
//!
//! # Environment overrides
//!
//! [`check`](crate::check) applies overrides from the environment on top of
//! the configuration it is given, so a run can be steered without editing
//! code. Precedence: code < `EPHYRA_CONFIG` file < `EPHYRA_*`
//! variables. Unknown `EPHYRA_*` names and invalid values produce
//! `config_env` health warnings. On passing runs, `#[ephyra::test]` and
//! [`Report::assert_passed`](crate::Report::assert_passed) write each
//! distinct warning to standard error once per process.
//!
//! The file overrides only the fields it contains. For example,
//! `{ "shrink": { "max_steps": 5 } }` preserves `shrink.enabled`.
//! `null` clears an optional setting. A replay point and a coverage target
//! list are each replaced as a whole. If the file is invalid, none of its
//! settings apply.
//!
//! | Variable | Field |
//! |---|---|
//! | `EPHYRA_CONFIG` | path of a JSON file with any subset of fields (needs the `json` feature) |
//! | `EPHYRA_TESTS` | `tests` |
//! | `EPHYRA_SEED` | `seed` |
//! | `EPHYRA_MAX_SIZE` | `max_size` |
//! | `EPHYRA_MAX_DISCARD_RATIO` | `max_discard_ratio` |
//! | `EPHYRA_BUDGET_MS` | `budget_ms` (`none` turns it off) |
//! | `EPHYRA_TIMEOUT_MS` | `timeout_ms` |
//! | `EPHYRA_FILTER_MAX_ATTEMPTS` | `filter_max_attempts` |
//! | `EPHYRA_NAME` | `name` |
//! | `EPHYRA_FAILURES` | `failures` |
//! | `EPHYRA_REPLAY` | `replay` (`seed:iteration` from a report) |
//! | `EPHYRA_SHRINK` | `shrink.enabled` (`0`/`1`, `false`/`true`) |
//! | `EPHYRA_SHRINK_MAX_STEPS` | `shrink.max_steps` |
//! | `EPHYRA_SHRINK_TIMEOUT_MS` | `shrink.timeout_ms` |
//! | `EPHYRA_TARGET_TESTS` | `target.tests` |
//! | `EPHYRA_TARGET_POOL_SIZE` | `target.pool_size` |
//! | `EPHYRA_COVERAGE` | `coverage.enabled` |
//! | `EPHYRA_COVERAGE_FILTER` | `coverage.filter` |
//! | `EPHYRA_COVERAGE_GUIDED` | `coverage.guided` |
//! | `EPHYRA_PROFRAW_DIR` | `coverage.profraw_dir` |
//! | `EPHYRA_MIN_COVER` | `coverage.min_cover` |
//! | `EPHYRA_COVERAGE_TARGETS` | `coverage.targets_file` |
//! | `EPHYRA_COVERAGE_HTML` | `coverage.html` |
//! | `EPHYRA_LOCATE` | `locate.enabled` |
//! | `EPHYRA_LOCATE_NEIGHBOURHOOD` | `locate.neighbourhood` |
//! | `EPHYRA_LOCATE_TOP` | `locate.top` |
//! | `EPHYRA_REGRESSIONS` | `regressions.save` and `regressions.replay` |
//! | `EPHYRA_REGRESSIONS_DIR` | `regressions.dir` |
//! | `EPHYRA_TRUNCATE_DEBUG_AT` | `report.truncate_debug_at` |
//! | `EPHYRA_REPORT_JSON` | `report.json_path` |
//! | `EPHYRA_SAMPLES` | `report.samples` |
//! | `EPHYRA_OBSERVATIONS` | `report.observations` |

use std::{
    fmt,
    path::PathBuf,
    str::FromStr,
    sync::Arc,
    time::Duration,
};

use crate::report::FailureInfo;

/// Where an input can be regenerated from: the run seed and the generation
/// attempt within the run. Printed as `seed:iteration` in reports and
/// accepted by `EPHYRA_REPLAY`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize))]
pub struct ReplayPoint {
    /// The run seed.
    pub seed: u64,
    /// Zero-based generation attempt.
    pub iteration: u64,
}

impl fmt::Display for ReplayPoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.seed, self.iteration)
    }
}

impl FromStr for ReplayPoint {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let (seed, iteration) =
            s.trim().split_once(':').ok_or_else(|| "expected seed:iteration".to_string())?;
        Ok(ReplayPoint {
            seed: seed.trim().parse().map_err(|e| format!("bad seed: {e}"))?,
            iteration: iteration.trim().parse().map_err(|e| format!("bad iteration: {e}"))?,
        })
    }
}

/// Everything that controls a run of [`check`](crate::check).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize), serde(default))]
pub struct Config {
    /// Number of passing tests required before the property is considered
    /// to hold. Discarded inputs do not count. Default 100 000, within the
    /// [time budget](Self::budget_ms).
    pub tests: u64,
    /// Time budget in milliseconds for the search: the random phase, the
    /// targeted phase and the search [`loops`](crate::loops) (`fuzz`, `target`
    /// and `perf_fuzz`). They share the same budget, starting after coverage
    /// setup. Even a zero budget allows the run to try one input; once it is
    /// spent, no phase tests another, so a slow random phase can leave the
    /// targeted phase no time. The report says if the budget stopped the
    /// search early; the run still passes if no input failed. Replay and shrinking have their own limits.
    /// `None` runs until the test limits. Default 60 000 (one minute).
    pub budget_ms: Option<u64>,
    /// Seed for the run. `None` picks a fresh random seed; the seed actually
    /// used is always in the report.
    pub seed: Option<u64>,
    /// Upper bound of the size parameter generators see. At iteration `i`,
    /// the size is `floor(log2(i + 1))`, capped here. This spends twice as
    /// many generation attempts at each successive size. Default 100.
    pub max_size: usize,
    /// The random and targeted phases share this limit. The search
    /// [`loops`](crate::loops) use fuel instead.
    ///
    /// Give up once more than `max_discard_ratio * tests` inputs have been
    /// discarded. A run that would otherwise pass with only discarded
    /// inputs also gives up. Default 10.
    pub max_discard_ratio: f64,
    /// Run timeout in milliseconds, measured from the end of coverage setup.
    /// The random and targeted phases check it between inputs. The search
    /// [`loops`](crate::loops) also check it after the last iteration and
    /// report `TimedOut` even if the budget has expired. Default none.
    pub timeout_ms: Option<u64>,
    /// Attempts a `filter` makes before discarding the input. Default 100.
    pub filter_max_attempts: usize,
    /// Name of the property, used as the regressions file name. Defaults to
    /// the current thread's name, which under `cargo test` is the test's
    /// path (`module::test_fn`).
    pub name: Option<String>,
    /// An input to regenerate and test first (see `EPHYRA_REPLAY`). The
    /// run continues with random testing if it does not fail.
    pub replay: Option<ReplayPoint>,
    /// How many distinct failures to look for. At 1 (the default) the run
    /// stops at the first failure. Above 1 it goes on until it has found
    /// this many failures with distinct signatures (see
    /// [`signature`](crate::signature)) or the tests or time run out
    /// (failing inputs count toward `tests`, as passing ones do); each
    /// is shrunk while keeping its signature, remembered and listed in
    /// [`Report::failures`](crate::Report::failures).
    pub failures: usize,
    /// Names a failure when the property did not call
    /// [`signature`](crate::signature) (see [`Config::signature`]). Not
    /// read from JSON. Default none.
    #[cfg_attr(feature = "json", serde(skip))]
    pub signature: Option<SignatureFn>,
    /// Shrinking budget.
    pub shrink: ShrinkConfig,
    /// The targeted phase (used when the property calls [`target`](crate::target)).
    pub target: TargetConfig,
    /// Coverage collection (needs the `coverage` feature and an instrumented
    /// build).
    pub coverage: CoverageConfig,
    /// Fault localization on failure (needs coverage).
    pub locate: LocateConfig,
    /// Remembered failures.
    pub regressions: RegressionsConfig,
    /// Report rendering.
    pub report: ReportConfig,
}

/// A function naming failures, set with [`Config::signature`]. Two are
/// equal when they are the same function.
///
/// ```
/// use ephyra::{config::SignatureFn, report::FailureKind, Config, FailureInfo};
///
/// let by_kind = SignatureFn::new(|failure| format!("{:?}", failure.kind));
/// let info = FailureInfo {
///     kind: FailureKind::False,
///     message: None,
///     location: None,
///     value: "[1, 2]".to_string(),
/// };
/// assert_eq!(by_kind.call(&info), "False");
/// let config = Config { failures: 5, signature: Some(by_kind), ..Config::default() };
/// assert_eq!(config.failures, 5);
/// ```
#[derive(Clone)]
pub struct SignatureFn(Arc<dyn Fn(&FailureInfo) -> String + Send + Sync>);

impl SignatureFn {
    /// Wrap `f`.
    pub fn new(f: impl Fn(&FailureInfo) -> String + Send + Sync + 'static) -> Self {
        SignatureFn(Arc::new(f))
    }

    /// The signature `f` gives `failure`.
    pub fn call(&self, failure: &FailureInfo) -> String {
        (self.0)(failure)
    }
}

impl fmt::Debug for SignatureFn {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SignatureFn(..)")
    }
}

impl PartialEq for SignatureFn {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Budget for shrinking a counterexample.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize), serde(default))]
pub struct ShrinkConfig {
    /// Whether to shrink at all. Default true.
    pub enabled: bool,
    /// Maximum number of shrink candidates to try. Default 10 000.
    pub max_steps: u64,
    /// Time budget for shrinking in milliseconds. Default 60 000.
    pub timeout_ms: Option<u64>,
}

/// Budget of the targeted phase, which runs after the random phase when
/// the property reported scores through [`target`](crate::target).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize), serde(default))]
pub struct TargetConfig {
    /// Mutated inputs to try. `0` disables the targeted phase. Default
    /// 100 000, within the run's [time budget](Config::budget_ms).
    pub tests: u64,
    /// Best-scoring inputs kept as mutation seeds. Default 8.
    pub pool_size: usize,
    /// Mutations tried per seed before it is retired. Default 16.
    pub energy: u32,
    /// Share of iterations that draw a fresh random input instead of
    /// mutating a seed. Default 0.1.
    pub explore: f64,
}

/// Coverage collection and use, with the `coverage` feature on a binary
/// built with `-C instrument-coverage`. Without both, these settings do
/// nothing.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize), serde(default))]
pub struct CoverageConfig {
    /// Collect per-input coverage and summarise it in the report. Default
    /// true (a no-op when unavailable).
    pub enabled: bool,
    /// Track only functions under this path: a crate (`"my_lib"`), a
    /// module (`"my_lib::parser"`), a type (`"my_lib::parser::Parser"`,
    /// covering its inherent and trait methods) or one function. Whitespace,
    /// a leading `<` and a trailing `>` are ignored and `>::` reads as
    /// `::`, so the demangled form of a method (`<my_lib::Parser>::parse`)
    /// works too. A crate matches only at a path boundary: `my_lib` does
    /// not select `my_lib_tests`.
    ///
    /// Empty (the default) means the crate the property was defined in:
    /// `#[ephyra::test]` fills in its package name, `check` reads it off
    /// the property's type name. That is right for tests inside the project
    /// under test, but a separate test crate then covers only itself: set
    /// it (or `EPHYRA_COVERAGE_FILTER`) to the crate under test. A filter
    /// that selects no functions, or a crate filter that selects fewer than
    /// five, adds a `coverage_filter` health warning.
    pub filter: String,
    /// Coverage-guided search: inputs that reach new counters join the
    /// targeted phase's pool, and the targeted phase runs even when the
    /// property reports no scores. Default false.
    pub guided: bool,
    /// Write `<dir>/<name>.profraw` at the end of the run for `llvm-cov`.
    /// Default none.
    pub profraw_dir: Option<PathBuf>,
    /// Minimum share of passing tests each `cover` label must reach; labels
    /// below it produce a `cover` health warning. Default 0.05.
    pub min_cover: f64,
    /// Source ranges the search should reach (see the `coverage` module
    /// docs). Their functions join the tracked set, hitting them counts as
    /// novelty for the guided search, and the report says whether each was
    /// reached. Default empty.
    pub targets: Vec<CoverageTarget>,
    /// A JSON-lines file of further targets, read when it exists (needs the
    /// `json` feature). Default `.ephyra/targets.jsonl`.
    pub targets_file: Option<PathBuf>,
    /// Directory to write `<name>.html` into: a self-contained coverage
    /// grid (modules, files, functions, lines) with the targets and samples,
    /// from which a range can be turned into a new target. Default none.
    pub html: Option<PathBuf>,
}

/// A source range for coverage-guided search to reach. `file` is matched
/// by suffix against the paths the compiler recorded, so `src/lib.rs`
/// works from any working directory; lines are inclusive.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize))]
pub struct CoverageTarget {
    /// The source file.
    pub file: String,
    /// First line, inclusive.
    pub begin_line: u32,
    /// Last line, inclusive.
    pub end_line: u32,
}

impl CoverageTarget {
    /// A target for `file` and the inclusive line range.
    pub fn new(file: impl Into<String>, lines: std::ops::RangeInclusive<u32>) -> Self {
        CoverageTarget { file: file.into(), begin_line: *lines.start(), end_line: *lines.end() }
    }
}

impl fmt::Display for CoverageTarget {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.begin_line == self.end_line {
            write!(f, "{}:{}", self.file, self.begin_line)
        } else {
            write!(f, "{}:{}-{}", self.file, self.begin_line, self.end_line)
        }
    }
}

/// Read targets from a JSON-lines file: either `{"file", "begin_line",
/// "end_line"}` objects or Antithesis's
/// `{"antithesis_targeted_coverage": {"locations": [...]}}`. A missing
/// file is no targets.
#[cfg(feature = "json")]
pub fn load_targets(path: &std::path::Path) -> Result<Vec<CoverageTarget>, String> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("{}: {e}", path.display())),
    };
    let mut targets = Vec::new();
    for (number, line) in text.lines().enumerate() {
        if line.trim().is_empty() {
            continue;
        }
        let value: serde_json::Value = serde_json::from_str(line)
            .map_err(|e| format!("{}:{}: {e}", path.display(), number + 1))?;
        let locations = match value.get("antithesis_targeted_coverage") {
            Some(wrapped) => {
                wrapped.get("locations").and_then(|l| l.as_array()).cloned().unwrap_or_default()
            },
            None => vec![value],
        };
        for location in locations {
            let target: CoverageTarget = serde_json::from_value(location)
                .map_err(|e| format!("{}:{}: {e}", path.display(), number + 1))?;
            targets.push(target);
        }
    }
    Ok(targets)
}

impl Default for CoverageConfig {
    fn default() -> Self {
        CoverageConfig {
            enabled: true,
            filter: String::new(),
            guided: false,
            profraw_dir: None,
            min_cover: 0.05,
            targets: Vec::new(),
            targets_file: Some(PathBuf::from(".ephyra/targets.jsonl")),
            html: None,
        }
    }
}

/// Spectrum-based fault localization: when a property fails, the coverage
/// of every run (passing inputs, the shrink trajectory and a mutant
/// neighbourhood of the shrunk input) ranks the functions of the crate
/// under test by how much they separate failing runs from passing ones.
/// Needs the `coverage` feature and an instrumented build.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(feature = "json", serde(default))]
pub struct LocateConfig {
    /// Localize failures. Default true (a no-op when coverage is not
    /// collected).
    pub enabled: bool,
    /// How many mutants of the shrunk input to run for the spectrum.
    /// Default 64.
    pub neighbourhood: usize,
    /// How many suspects to report. Default 10.
    pub top: usize,
}

impl Default for LocateConfig {
    fn default() -> Self {
        LocateConfig { enabled: true, neighbourhood: 64, top: 10 }
    }
}

/// Where and whether failing inputs are remembered (needs the `json`
/// feature; without it both flags are ignored).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize), serde(default))]
pub struct RegressionsConfig {
    /// Directory holding one `<name>.jsonl` per property. Default
    /// `.ephyra/regressions`, relative to the working directory (the
    /// crate root under `cargo test`).
    pub dir: PathBuf,
    /// Save reproducible failures in the regressions file. Default true.
    pub save: bool,
    /// Replay stored entries before random testing. Default true.
    pub replay: bool,
}

/// How reports are rendered.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize), serde(default))]
pub struct ReportConfig {
    /// `Debug` renderings of counterexamples longer than this many characters
    /// are truncated (the report says so). Default 2 000.
    pub truncate_debug_at: usize,
    /// Append each report as one JSON line to this file (needs the `json`
    /// feature). Default none.
    pub json_path: Option<PathBuf>,
    /// How many passing inputs to show in the report: the smallest and the
    /// largest by size, and a random sample of the rest. Default 5.
    pub samples: usize,
    /// Directory to append one observation file per property to, in the
    /// OpenPBTStats JSON-lines format that
    /// [Tyche](https://github.com/tyche-pbt/tyche-extension) visualises:
    /// one `test_case` line per evaluated input with its status,
    /// representation, origin, features, custom [`observe`](crate::observe)
    /// values, timing and, in instrumented builds, the source lines it
    /// executed, followed by an `info` line carrying the report. Renders every
    /// input, so it is opt-in. Needs the `json` feature. Default none. The
    /// file is one [sink](crate::sink); others can be installed alongside it.
    pub observations: Option<PathBuf>,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            tests: 100_000,
            budget_ms: Some(60_000),
            seed: None,
            max_size: 100,
            max_discard_ratio: 10.0,
            timeout_ms: None,
            filter_max_attempts: crate::source::DEFAULT_FILTER_MAX_ATTEMPTS,
            name: None,
            replay: None,
            failures: 1,
            signature: None,
            shrink: ShrinkConfig::default(),
            target: TargetConfig::default(),
            coverage: CoverageConfig::default(),
            locate: LocateConfig::default(),
            regressions: RegressionsConfig::default(),
            report: ReportConfig::default(),
        }
    }
}

impl Default for ShrinkConfig {
    fn default() -> Self {
        ShrinkConfig { enabled: true, max_steps: 10_000, timeout_ms: Some(60_000) }
    }
}

impl ShrinkConfig {
    /// Whether shrinking that began at `started` and took `steps` is over budget.
    pub(crate) fn exhausted(&self, steps: u64, started: std::time::Instant) -> bool {
        steps >= self.max_steps
            || self.timeout_ms.is_some_and(|ms| started.elapsed() >= Duration::from_millis(ms))
    }
}

impl Default for TargetConfig {
    fn default() -> Self {
        TargetConfig { tests: 100_000, pool_size: 8, energy: 16, explore: 0.1 }
    }
}

impl Default for RegressionsConfig {
    fn default() -> Self {
        RegressionsConfig { dir: PathBuf::from(".ephyra/regressions"), save: true, replay: true }
    }
}

impl Default for ReportConfig {
    fn default() -> Self {
        ReportConfig { truncate_debug_at: 2_000, json_path: None, samples: 5, observations: None }
    }
}

impl Config {
    /// Set [`tests`](Self::tests).
    pub fn tests(mut self, tests: u64) -> Self {
        self.tests = tests;
        self
    }

    /// Set [`budget_ms`](Self::budget_ms) from a `Duration`.
    pub fn budget(mut self, budget: Duration) -> Self {
        self.budget_ms = Some(budget.as_millis() as u64);
        self
    }

    /// Set [`seed`](Self::seed).
    pub fn seed(mut self, seed: u64) -> Self {
        self.seed = Some(seed);
        self
    }

    /// Set [`max_size`](Self::max_size).
    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size;
        self
    }

    /// Set [`max_discard_ratio`](Self::max_discard_ratio).
    pub fn max_discard_ratio(mut self, ratio: f64) -> Self {
        self.max_discard_ratio = ratio;
        self
    }

    /// Set [`timeout_ms`](Self::timeout_ms) from a `Duration`.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout_ms = Some(timeout.as_millis() as u64);
        self
    }

    /// Set [`filter_max_attempts`](Self::filter_max_attempts).
    pub fn filter_max_attempts(mut self, attempts: usize) -> Self {
        self.filter_max_attempts = attempts.max(1);
        self
    }

    /// Set [`name`](Self::name).
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Set [`replay`](Self::replay).
    pub fn replay(mut self, point: ReplayPoint) -> Self {
        self.replay = Some(point);
        self
    }

    /// Set [`failures`](Self::failures): look for up to `n` distinct
    /// failures in one run instead of stopping at the first. `0` counts
    /// as 1.
    ///
    /// ```
    /// use ephyra::{check, gens, Config};
    ///
    /// let config = Config::default().seed(1).failures(10).no_regressions();
    /// let report = check(&config, gens::vec(gens::int(0u8..=9)), |v| {
    ///     assert!(!v.contains(&3), "a three");
    ///     assert!(!v.contains(&7), "a seven");
    /// });
    /// assert_eq!(report.failures.len(), 2);
    /// // The first is also the usual single failure.
    /// assert_eq!(report.failure.as_ref(), Some(&report.failures[0].failure));
    /// ```
    pub fn failures(mut self, n: usize) -> Self {
        self.failures = n.max(1);
        self
    }

    /// Set [`signature`](Self::signature): name each failure with `f`
    /// when the property did not call [`signature`](crate::signature).
    /// Failures with the same name count as one; only matters with
    /// [`failures`](Self::failures) above 1. A failure on which `f` panics
    /// is named by default, with a warning in the report.
    ///
    /// ```
    /// use ephyra::{check, gens, Config, TestResult};
    ///
    /// let config = Config::default()
    ///     .seed(1)
    ///     .failures(10)
    ///     .no_regressions()
    ///     .signature(|failure| {
    ///         // Group by what precedes the colon, whatever the values.
    ///         let message = failure.message.as_deref().unwrap_or("");
    ///         message.split(':').next().unwrap_or("").to_string()
    ///     });
    /// let report = check(&config, gens::int(0u32..=1000), |x| {
    ///     if x % 2 == 1 {
    ///         return TestResult::fail(format!("odd: {x}"));
    ///     }
    ///     if x > 900 {
    ///         return TestResult::fail(format!("large: {x}"));
    ///     }
    ///     TestResult::Pass
    /// });
    /// let mut names: Vec<&str> = report.failures.iter().map(|f| f.signature.as_str()).collect();
    /// names.sort();
    /// assert_eq!(names, ["large", "odd"]);
    /// ```
    pub fn signature(mut self, f: impl Fn(&FailureInfo) -> String + Send + Sync + 'static) -> Self {
        self.signature = Some(SignatureFn::new(f));
        self
    }

    /// Disable shrinking.
    pub fn no_shrink(mut self) -> Self {
        self.shrink.enabled = false;
        self
    }

    /// Neither save nor replay regressions.
    pub fn no_regressions(mut self) -> Self {
        self.regressions.save = false;
        self.regressions.replay = false;
        self
    }

    /// Set [`regressions.dir`](RegressionsConfig::dir).
    pub fn regressions_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.regressions.dir = dir.into();
        self
    }

    /// The run timeout as a `Duration`, if any.
    pub fn timeout_duration(&self) -> Option<Duration> {
        self.timeout_ms.map(Duration::from_millis)
    }

    /// Parse a configuration from JSON. Missing fields take their defaults.
    #[cfg(feature = "json")]
    pub fn from_json(json: &str) -> Result<Self, serde_json::Error> {
        serde_json::from_str(json)
    }

    /// Apply the file to a copy so that an invalid group cannot leave partial changes.
    #[cfg(feature = "json")]
    fn with_json(&self, json: &str) -> Result<Self, serde_json::Error> {
        let mut parsed = Self::from_json(json)?;
        // Serde skips the callback even if the file has a `signature` key.
        parsed.signature = self.signature.clone();
        let mut config = self.clone();
        config.overlay(parsed, &serde_json::from_str(json)?)?;
        Ok(config)
    }

    /// Apply `EPHYRA_*` overrides from `vars`, returning the new
    /// configuration and a description of every problem encountered.
    pub fn apply_env_vars(
        mut self,
        vars: impl IntoIterator<Item = (String, String)>,
    ) -> (Self, Vec<String>) {
        let mut problems = Vec::new();
        let mut vars: Vec<(String, String)> =
            vars.into_iter().filter(|(k, _)| k.starts_with("EPHYRA_")).collect();
        vars.sort();

        // The config file comes first so that individual variables win.
        if let Some((_, path)) = vars.iter().find(|(k, _)| k == "EPHYRA_CONFIG") {
            #[cfg(feature = "json")]
            match std::fs::read_to_string(path) {
                Ok(text) => {
                    match self.with_json(&text) {
                        Ok(from_file) => self = from_file,
                        Err(e) => problems.push(format!("EPHYRA_CONFIG={path}: invalid JSON: {e}")),
                    }
                },
                Err(e) => problems.push(format!("EPHYRA_CONFIG={path}: cannot read: {e}")),
            }
            #[cfg(not(feature = "json"))]
            problems
                .push(format!("EPHYRA_CONFIG={path}: ignored, this build has no `json` feature"));
        }

        for (key, value) in &vars {
            // Apply the parsed value, or report what was expected instead.
            macro_rules! set {
                (int, |$x:ident| $apply:expr) => {
                    set!(value.parse().ok(), "an integer", |$x| $apply)
                };
                (number, |$x:ident| $apply:expr) => {
                    set!(value.parse().ok(), "a number", |$x| $apply)
                };
                (bool, |$x:ident| $apply:expr) => {
                    set!(parse_bool(value), "0/1/true/false", |$x| $apply)
                };
                ($parsed:expr, $what:literal, |$x:ident| $apply:expr) => {
                    match $parsed {
                        Some($x) => $apply,
                        None => {
                            problems.push(format!("{key}={value}: expected {}, ignored", $what))
                        },
                    }
                };
            }
            match key.as_str() {
                "EPHYRA_CONFIG" => {},
                "EPHYRA_TESTS" => set!(int, |n| self.tests = n),
                "EPHYRA_SEED" => set!(int, |n| self.seed = Some(n)),
                "EPHYRA_MAX_SIZE" => set!(int, |n| self.max_size = n),
                "EPHYRA_MAX_DISCARD_RATIO" => set!(number, |n| self.max_discard_ratio = n),
                "EPHYRA_BUDGET_MS" if value == "none" => self.budget_ms = None,
                "EPHYRA_BUDGET_MS" => set!(int, |n| self.budget_ms = Some(n)),
                "EPHYRA_TIMEOUT_MS" => set!(int, |n| self.timeout_ms = Some(n)),
                "EPHYRA_FILTER_MAX_ATTEMPTS" => {
                    set!(value.parse::<usize>().ok(), "an integer", |n| {
                        self.filter_max_attempts = n.max(1)
                    })
                },
                "EPHYRA_NAME" => self.name = Some(value.clone()),
                "EPHYRA_FAILURES" => {
                    set!(value.parse::<usize>().ok(), "an integer", |n| self.failures = n.max(1))
                },
                "EPHYRA_REPLAY" => {
                    set!(value.parse().ok(), "seed:iteration", |p| self.replay = Some(p))
                },
                "EPHYRA_SHRINK" => set!(bool, |b| self.shrink.enabled = b),
                "EPHYRA_SHRINK_MAX_STEPS" => set!(int, |n| self.shrink.max_steps = n),
                "EPHYRA_SHRINK_TIMEOUT_MS" => set!(int, |n| self.shrink.timeout_ms = Some(n)),
                "EPHYRA_TARGET_TESTS" => set!(int, |n| self.target.tests = n),
                "EPHYRA_TARGET_POOL_SIZE" => set!(int, |n| self.target.pool_size = n),
                "EPHYRA_COVERAGE" => set!(bool, |b| self.coverage.enabled = b),
                "EPHYRA_COVERAGE_FILTER" => self.coverage.filter = value.clone(),
                "EPHYRA_COVERAGE_GUIDED" => set!(bool, |b| self.coverage.guided = b),
                "EPHYRA_PROFRAW_DIR" => self.coverage.profraw_dir = Some(PathBuf::from(value)),
                "EPHYRA_COVERAGE_TARGETS" => {
                    self.coverage.targets_file = Some(PathBuf::from(value))
                },
                "EPHYRA_COVERAGE_HTML" => self.coverage.html = Some(PathBuf::from(value)),
                "EPHYRA_MIN_COVER" => set!(number, |n| self.coverage.min_cover = n),
                "EPHYRA_LOCATE" => set!(bool, |b| self.locate.enabled = b),
                "EPHYRA_LOCATE_NEIGHBOURHOOD" => set!(int, |n| self.locate.neighbourhood = n),
                "EPHYRA_LOCATE_TOP" => set!(int, |n| self.locate.top = n),
                "EPHYRA_REGRESSIONS" => {
                    set!(bool, |b| {
                        self.regressions.save = b;
                        self.regressions.replay = b;
                    })
                },
                "EPHYRA_REGRESSIONS_DIR" => self.regressions.dir = PathBuf::from(value),
                "EPHYRA_TRUNCATE_DEBUG_AT" => set!(int, |n| self.report.truncate_debug_at = n),
                "EPHYRA_REPORT_JSON" => self.report.json_path = Some(PathBuf::from(value)),
                "EPHYRA_OBSERVATIONS" => self.report.observations = Some(PathBuf::from(value)),
                "EPHYRA_SAMPLES" => set!(int, |n| self.report.samples = n),
                other => {
                    problems.push(format!(
                        "{other} is not a ephyra setting (see ephyra::config); ignored"
                    ))
                },
            }
        }
        (self, problems)
    }
}

/// Copy only the named fields from the parsed file. Recurse into the groups
/// after `;`. This avoids serializing code settings such as infinite ratios
/// and non-UTF-8 paths. The exhaustive pattern catches missing fields at
/// compile time.
#[cfg(feature = "json")]
macro_rules! overlay {
    ($($t:ident { $($field:ident),* $(; $($group:ident),*)? })*) => {$(
        impl $t {
            fn overlay(
                &mut self,
                parsed: Self,
                json: &serde_json::Value,
            ) -> Result<(), serde_json::Error> {
                // serde also reads a struct from an array of its fields.
                let Some(json) = json.as_object() else {
                    let expected = concat!("struct ", stringify!($t));
                    let found = serde::de::Unexpected::Seq;
                    return Err(serde::de::Error::invalid_type(found, &expected));
                };
                let $t { $($field,)* $($($group,)*)? } = parsed;
                $(if json.contains_key(stringify!($field)) {
                    self.$field = $field;
                })*
                $($(if let Some(json) = json.get(stringify!($group)) {
                    self.$group.overlay($group, json)?;
                })*)?
                Ok(())
            }
        }
    )*};
}
#[cfg(feature = "json")]
overlay! {
    Config {
        tests, budget_ms, seed, max_size, max_discard_ratio, timeout_ms, filter_max_attempts,
        name, replay, failures, signature;
        shrink, target, coverage, locate, regressions, report
    }
    ShrinkConfig { enabled, max_steps, timeout_ms }
    TargetConfig { tests, pool_size, energy, explore }
    CoverageConfig { enabled, filter, guided, profraw_dir, min_cover, targets, targets_file, html }
    LocateConfig { enabled, neighbourhood, top }
    RegressionsConfig { dir, save, replay }
    ReportConfig { truncate_debug_at, json_path, samples, observations }
}

fn parse_bool(value: &str) -> Option<bool> {
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Some(true),
        "0" | "false" | "no" | "off" => Some(false),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vars(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect()
    }

    #[test]
    fn setters_match_fields() {
        let config = Config::default()
            .tests(5)
            .seed(9)
            .max_size(3)
            .timeout(Duration::from_millis(250))
            .no_shrink()
            .no_regressions();
        assert_eq!(config.tests, 5);
        assert_eq!(config.seed, Some(9));
        assert_eq!(config.max_size, 3);
        assert_eq!(config.timeout_duration(), Some(Duration::from_millis(250)));
        assert!(!config.shrink.enabled);
        assert!(!config.regressions.save && !config.regressions.replay);
    }

    #[test]
    fn env_overrides_and_problems() {
        let (config, problems) = Config::default().apply_env_vars(vars(&[
            ("EPHYRA_TESTS", "12"),
            ("EPHYRA_SEED", "42"),
            ("EPHYRA_SHRINK", "off"),
            ("EPHYRA_REGRESSIONS", "0"),
            ("EPHYRA_REPLAY", " 42:7 "),
            ("EPHYRA_FAILURES", "4"),
            ("EPHYRA_MAX_SIZE", "lots"),
            ("EPHYRA_TEST", "1"),
            ("PATH", "/bin"),
        ]));
        assert_eq!(config.tests, 12);
        assert_eq!(config.seed, Some(42));
        assert!(!config.shrink.enabled);
        assert!(!config.regressions.save);
        assert_eq!(config.replay, Some(ReplayPoint { seed: 42, iteration: 7 }));
        assert_eq!(config.failures, 4);
        assert_eq!(config.max_size, 100);
        assert_eq!(problems.len(), 2, "{problems:?}");
        assert!(problems[0].contains("EPHYRA_MAX_SIZE=lots"));
        assert!(problems[1].contains("EPHYRA_TEST is not a ephyra setting"));
    }

    #[cfg(feature = "json")]
    #[test]
    fn config_file_then_variables() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cfg.json");
        let file = ("EPHYRA_CONFIG", path.to_str().unwrap());
        let code = Config::default().tests(50).seed(7).failures(3).no_regressions();
        std::fs::write(&path, r#"{ "max_size": 5 }"#).unwrap();
        let (config, problems) = code.clone().apply_env_vars(vars(&[file]));
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(config, code.clone().max_size(5));

        std::fs::write(
            &path,
            r#"{
                "tests": 7, "max_size": 3, "timeout_ms": null, "signature": "ignored",
                "shrink": { "max_steps": 5, "timeout_ms": null }, "target": { "tests": 5 },
                "coverage": { "guided": true }, "locate": { "top": 4 },
                "regressions": { "replay": true }, "report": { "samples": 1 }
            }"#,
        )
        .unwrap();
        let mut code = code
            .max_discard_ratio(f64::INFINITY)
            .timeout(Duration::from_secs(1))
            .signature(|_| "one".to_string())
            .no_shrink();
        code.target.pool_size = 2;
        code.coverage.filter = "my_lib".to_string();
        code.locate.enabled = false;
        code.report.truncate_debug_at = 80;
        let mut expected = code.clone();
        expected.max_size = 3;
        expected.timeout_ms = None;
        expected.shrink.max_steps = 5;
        expected.shrink.timeout_ms = None;
        expected.target.tests = 5;
        expected.coverage.guided = true;
        expected.locate.top = 4;
        expected.regressions.replay = true;
        expected.report.samples = 1;
        let (config, problems) = code.clone().apply_env_vars(vars(&[file, ("EPHYRA_TESTS", "9")]));
        assert!(problems.is_empty(), "{problems:?}");
        assert_eq!(config.tests, 9, "variables beat the file");
        expected.tests = 9;
        assert_eq!(config, expected, "the file changes what it mentions");

        for text in [
            "",
            "5",
            "null",
            "[7]",
            r#"{ "tests": 7, "max_size": null }"#,
            r#"{ "tests": 7, "shrink": null }"#,
            r#"{ "tests": 7, "shrink": [true] }"#,
            r#"{ "tests": 7, "shrink": { "enabled": true, "max_steps": "5" } }"#,
            r#"{ "tests": 7, "replay": { "seed": 1 } }"#,
        ] {
            std::fs::write(&path, text).unwrap();
            let (config, problems) = code.clone().apply_env_vars(vars(&[file]));
            assert_eq!(problems.len(), 1, "{text}: {problems:?}");
            assert!(problems[0].contains("EPHYRA_CONFIG"), "{problems:?}");
            assert_eq!(config, code, "{text}");
        }
        std::fs::remove_file(&path).unwrap();
        let (_, problems) = code.apply_env_vars(vars(&[file]));
        assert_eq!(problems.len(), 1);
    }

    #[cfg(feature = "json")]
    #[test]
    fn json_round_trip_with_defaults() {
        let config =
            Config::from_json(r#"{ "tests": 12, "failures": 3, "shrink": { "max_steps": 3 } }"#)
                .unwrap();
        assert_eq!(config.tests, 12);
        assert_eq!(config.failures, 3);
        assert_eq!(config.shrink.max_steps, 3);
        assert_eq!(config.max_size, Config::default().max_size);
        let again = Config::from_json(&serde_json::to_string(&config).unwrap()).unwrap();
        assert_eq!(again, config);
    }
}

#[cfg(all(test, feature = "json"))]
mod target_tests {
    use super::*;

    #[test]
    fn targets_files_accept_both_shapes_and_may_be_missing() {
        let dir = std::env::temp_dir().join(format!("ephyra-targets-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("targets.jsonl");
        std::fs::write(
            &path,
            concat!(
                "{\"file\": \"src/lib.rs\", \"begin_line\": 10, \"end_line\": 12}\n",
                "\n",
                "{\"antithesis_targeted_coverage\": {\"locations\": [",
                "{\"file\": \"core/foo.rs\", \"begin_line\": 3, \"end_line\": 3},",
                "{\"file\": \"core/bar.rs\", \"begin_line\": 7, \"end_line\": 9}]}}\n"
            ),
        )
        .unwrap();
        let targets = load_targets(&path).unwrap();
        assert_eq!(
            targets,
            vec![
                CoverageTarget::new("src/lib.rs", 10..=12),
                CoverageTarget::new("core/foo.rs", 3..=3),
                CoverageTarget::new("core/bar.rs", 7..=9),
            ]
        );
        assert_eq!(targets[0].to_string(), "src/lib.rs:10-12");
        assert_eq!(targets[1].to_string(), "core/foo.rs:3");
        assert_eq!(load_targets(&dir.join("missing.jsonl")).unwrap(), vec![]);
        std::fs::write(&path, "{\"file\": 1}\n").unwrap();
        assert!(load_targets(&path).unwrap_err().contains("targets.jsonl:1"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
