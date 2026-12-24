// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! The outcome of a run: [`Report`] and its parts.
//!
//! A report is both human-readable (`Display`) and, with the default `json`
//! feature, machine-readable (`Report::to_json`). Everything an author or
//! an agent needs to act on a failure is in it: the seed, the replay point,
//! the failing input before and after shrinking, the panic message and
//! location, timing, and the distribution statistics collected while the
//! property held.

use std::{
    collections::BTreeMap,
    fmt,
    path::PathBuf,
    time::Duration,
};

mod notice;
mod render;

#[doc(hidden)]
pub use self::notice::__print_passed;
#[cfg(feature = "coverage")]
pub(crate) use self::render::joined;
use crate::config::ReplayPoint;

/// How a run ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub enum Status {
    /// The required number of tests passed (or the time budget ran out
    /// with every test passing). If inputs were discarded, or the replay
    /// point was, at least one other input passed.
    Passed,
    /// A counterexample was found. See [`Report::failure`].
    Failed,
    /// The search exceeded the [discard limit](crate::Config::max_discard_ratio).
    /// An otherwise passing run also gives up if it recorded no passing tests
    /// and discarded a search input or the explicit replay point.
    GaveUp,
    /// The run exceeded [`Config::timeout_ms`](crate::Config::timeout_ms).
    TimedOut,
    /// The generator panicked or the custom search returned an error.
    /// See [`Report::abort`].
    Aborted,
}

/// A source location captured from a panic.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Location {
    /// File path as reported by the panic.
    pub file: String,
    /// 1-based line.
    pub line: u32,
    /// 1-based column.
    pub column: u32,
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}:{}", self.file, self.line, self.column)
    }
}

/// What kind of failure the property produced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub enum FailureKind {
    /// The property returned `false`.
    False,
    /// The property returned an error or an explicit failure message.
    Error,
    /// The property panicked.
    Panic,
}

/// One failing input, rendered with `Debug`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Counterexample {
    /// `Debug` rendering of the input, possibly truncated.
    pub debug: String,
    /// Whether `debug` was cut short (see `Config::report.truncate_debug_at`).
    pub truncated: bool,
}

/// What shrinking did.
#[derive(Clone, Debug, Default, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct ShrinkStats {
    /// Candidates tried.
    pub steps: u64,
    /// Candidates accepted.
    pub accepted: u64,
    /// Candidates skipped because they had been seen before.
    pub rejected_seen: u64,
    /// Whether the step or time budget stopped shrinking early.
    pub budget_exhausted: bool,
    /// Time spent shrinking.
    pub duration: Duration,
}

/// A counterexample and the failure it triggered.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Failure {
    /// What kind of failure.
    pub kind: FailureKind,
    /// The error, failure message, or panic message (of the shrunk input
    /// when shrinking ran).
    pub message: Option<String>,
    /// Where a panic originated, when known.
    pub location: Option<Location>,
    /// The input that first failed.
    pub original: Counterexample,
    /// The size parameter the original input was generated at.
    pub size: usize,
    /// Zero-based index of the generation attempt that produced the
    /// original input.
    pub iteration: u64,
    /// The shrunk input, when shrinking ran and made progress.
    pub shrunk: Option<Counterexample>,
    /// Replay point for a drawn input (`EPHYRA_REPLAY=seed:iteration`).
    /// For a mutation this is `None`. Replay the saved regression or use
    /// [`seed`](Self::seed) with the original search settings.
    pub replay: Option<ReplayPoint>,
    /// The seed of the run that found the original input. On replay this
    /// can differ from [`Report::seed`].
    pub seed: u64,
    /// Whether the property failed differently when re-run on the same
    /// input. A flaky property cannot be shrunk reliably.
    pub flaky: bool,
    /// What shrinking did, when it ran.
    pub shrink: Option<ShrinkStats>,
}

impl Failure {
    /// The best counterexample available: the shrunk one if any, else the
    /// original.
    pub fn counterexample(&self) -> &Counterexample {
        self.shrunk.as_ref().unwrap_or(&self.original)
    }
}

/// One of the distinct failures of a run that looks for several
/// ([`Config::failures`](crate::Config::failures) above 1), in the order
/// they were found: the first is also [`Report::failure`].
///
/// ```
/// use ephyra::{check, gens, Config};
///
/// let config = Config::default().seed(1).failures(5).no_regressions();
/// let report = check(&config, gens::int(0u32..=100), |x| {
///     assert!(x % 3 != 1, "one more than a multiple of three");
///     assert!(x % 5 != 1, "one more than a multiple of five");
/// });
/// assert_eq!(report.failures.len(), 2);
/// for found in &report.failures {
///     println!("{} x{}: {}", found.signature, found.count, found.failure.counterexample().debug);
/// }
/// ```
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct DistinctFailure {
    /// What the failures in this group share: the name given with
    /// [`signature`](crate::signature), else the one from
    /// [`Config::signature`](crate::Config::signature), else the panic
    /// location, `returned false`, or the error message with its numbers
    /// and quoted text blanked.
    pub signature: String,
    /// Failing inputs with this signature (shrink candidates not counted).
    pub count: u64,
    /// The first input that failed this way, shrunk while keeping the
    /// signature, with its replay point.
    pub failure: Failure,
}

/// What a [`Config::signature`](crate::Config::signature) function sees of
/// a failure, to name it.
///
/// ```
/// use ephyra::{report::FailureKind, Config};
///
/// // Name panics by their message's first word, other failures by kind.
/// let config = Config::default().failures(5).signature(|failure| {
///     match (failure.kind, &failure.message) {
///         (FailureKind::Panic, Some(message)) => {
///             message.split_whitespace().next().unwrap_or("").to_string()
///         },
///         (kind, _) => format!("{kind:?}"),
///     }
/// });
/// assert!(config.signature.is_some());
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailureInfo {
    /// What kind of failure.
    pub kind: FailureKind,
    /// The error, failure message or panic message.
    pub message: Option<String>,
    /// Where a panic originated, when known.
    pub location: Option<Location>,
    /// `Debug` rendering of the failing input, cut at
    /// `Config::report.truncate_debug_at` characters.
    pub value: String,
}

/// A generator panic or an error returned by a custom search.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Abort {
    /// The panic or search error message.
    pub message: String,
    /// Where the panic originated, when known.
    pub location: Option<Location>,
    /// Zero-based index of the generation attempt, or the number of
    /// attempts made before the search returned an error.
    pub iteration: u64,
}

/// Something about the run that an author should look at.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct HealthWarning {
    /// Stable identifier, e.g. `flaky`, `discard_ratio`, `config_env`.
    pub kind: String,
    /// Human-readable explanation with the numbers behind it.
    pub message: String,
}

/// What happened to the explicit replay point (`EPHYRA_REPLAY`).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct ReplayOutcome {
    /// The point that was replayed.
    pub point: ReplayPoint,
    /// Whether the property failed on it.
    pub reproduced: bool,
    /// Whether the generator or the property discarded it, so nothing was
    /// tested.
    pub discarded: bool,
}

/// What happened with the regressions file.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct RegressionsSummary {
    /// The file used, when regressions were enabled.
    pub file: Option<PathBuf>,
    /// Stored entries replayed before random testing.
    pub replayed: u64,
    /// Entries whose regenerated input no longer matched the stored one
    /// (the generator changed).
    pub stale: u64,
    /// Whether this run's failure was appended.
    pub saved: bool,
}

/// What the targeted phase achieved (present when the property called
/// [`target`](crate::target)).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct TargetSummary {
    /// Whether the property reported `target` scores; when false the pool
    /// was seeded by coverage novelty alone and `best_score` is 0.
    pub scored: bool,
    /// Mutated inputs evaluated in the targeted phase.
    pub iterations: u64,
    /// Times the best score improved.
    pub improvements: u64,
    /// The highest score observed in the whole run.
    pub best_score: f64,
    /// `Debug` rendering of the input that reached `best_score`.
    pub best_debug: String,
}

/// Causality analysis of a failing trace (see
/// [`loops::causality`](crate::loops::causality)): how likely the failure
/// was to happen again when the trace was rewound to a prefix and continued
/// with fresh randomness, at each prefix measured.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Causality {
    /// Steps in the failing trace.
    pub steps: usize,
    /// The prefixes measured, shortest first.
    pub points: Vec<CausalPoint>,
    /// The largest rise in the failure rate between neighbouring points,
    /// when the rate rose at all.
    pub jump: Option<CausalJump>,
}

/// One prefix of a [`Causality`] analysis.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct CausalPoint {
    /// Steps of the failing trace kept before continuing.
    pub prefix: usize,
    /// Continuations tested (discarded ones are not counted).
    pub branches: u64,
    /// Continuations that failed the way the trace did.
    pub failures: u64,
}

impl CausalPoint {
    /// The share of continuations that failed; 0 when none were tested.
    pub fn rate(&self) -> f64 {
        if self.branches == 0 { 0.0 } else { self.failures as f64 / self.branches as f64 }
    }
}

/// Where the failure rate of a [`Causality`] analysis rose the most: from
/// `before` after `from` steps to `after` after `to` steps. When `to` is
/// `from + 1`, step `to` (counting from 1) is where the failure became
/// likely.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct CausalJump {
    /// The shorter prefix.
    pub from: usize,
    /// The longer prefix.
    pub to: usize,
    /// The failure rate after `from` steps.
    pub before: f64,
    /// The failure rate after `to` steps.
    pub after: f64,
}

/// How a run was started, read from the environment cargo gives a test or
/// example when it runs it: enough for `ephyra visualize` to run the same
/// property again with
/// `cargo test --package=<package> --tests -- --exact -- <test>`
/// or `cargo run --package=<package> --example=<target>`.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize, serde::Deserialize))]
pub struct RunSpec {
    /// The package (`CARGO_PKG_NAME`).
    pub package: Option<String>,
    /// `test` for a test binary (unit or integration tests), `example` for
    /// an example.
    pub kind: String,
    /// The binary's name: the example's name or the test crate's name.
    pub target: Option<String>,
    /// The test's path inside the binary (`module::test_fn`), when the run
    /// happened under the test harness.
    pub test: Option<String>,
}

impl RunSpec {
    /// Read from the running process; `None` outside cargo.
    pub fn current() -> Option<RunSpec> {
        let package = std::env::var("CARGO_PKG_NAME").ok()?;
        let exe = std::env::current_exe().ok()?;
        let parent = exe.parent().and_then(|p| p.file_name()).and_then(|n| n.to_str())?;
        let stem = exe.file_stem()?.to_str()?;
        // `deps/reports-3f2a…` carries a metadata hash; `examples/bst` does not.
        let name = match stem.rsplit_once('-') {
            Some((name, hash))
                if hash.len() == 16 && hash.bytes().all(|b| b.is_ascii_hexdigit()) =>
            {
                name
            },
            _ => stem,
        };
        let kind = if parent == "examples" { "example" } else { "test" };
        let test = (kind == "test")
            .then(|| std::thread::current().name().map(str::to_string))
            .flatten()
            .filter(|t| t != "main" && !t.is_empty());
        Some(RunSpec {
            package: Some(package),
            kind: kind.to_string(),
            target: Some(name.to_string()),
            test,
        })
    }
}

/// The outcome of a run of [`check`](crate::check).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Report {
    /// The property's name (`Config::name`, else the test's name).
    pub name: String,
    /// How the run ended.
    pub status: Status,
    /// The seed the run used. Pass it to `Config::seed` to reproduce the
    /// whole run.
    pub seed: u64,
    /// Passing tests.
    pub tests: u64,
    /// Passing tests with distinct inputs (by `Debug` rendering).
    pub unique_tests: u64,
    /// Discarded inputs (from generators and from the property).
    pub discarded: u64,
    /// Generation attempts made (passing, discarded and failing).
    pub iterations: u64,
    /// Whether `Config::budget_ms` stopped the random phase, the targeted
    /// phase or a shipped search loop early.
    pub stopped_by_budget: bool,
    /// The `max_size` the run used.
    pub max_size: usize,
    /// Wall-clock time of the run, excluding coverage setup and the wait for
    /// the coverage lock.
    pub duration: Duration,
    /// Time spent generating inputs.
    pub gen_time: Duration,
    /// Time spent running the property.
    pub prop_time: Duration,
    /// Share of generated (non-discarded) inputs that were distinct.
    pub distinct_inputs_ratio: f64,
    /// Distinct inputs seen (y) after each number of generated inputs (x),
    /// recorded whenever a new input appeared; a curve that flattens early
    /// means the generator repeats itself. From the main thread only.
    pub distinct_growth: Series,
    /// Numeric features recorded with [`feature`](crate::feature), summarised
    /// over the passing tests.
    pub features: BTreeMap<String, FeatureSummary>,
    /// Per-input timing, when any input ran.
    pub timing: Option<Timing>,
    /// A few of the passing inputs (the smallest and the largest by size,
    /// and a random sample), so the report shows what the generator makes.
    pub samples: Vec<Sample>,
    /// The failure, when `status` is `Failed`; the first one found when the
    /// run looked for several.
    pub failure: Option<Failure>,
    /// Every distinct failure, the first included, when
    /// [`Config::failures`](crate::Config::failures) is above 1; empty
    /// otherwise.
    #[cfg_attr(feature = "json", serde(skip_serializing_if = "Vec::is_empty"))]
    pub failures: Vec<DistinctFailure>,
    /// The reason for an `Aborted` run.
    pub abort: Option<Abort>,
    /// What happened to the explicit replay point, if one was given.
    pub replay: Option<ReplayOutcome>,
    /// What happened with the regressions file.
    pub regressions: RegressionsSummary,
    /// The targeted phase, when the property reported scores.
    pub target: Option<TargetSummary>,
    /// Causality analysis of the failure, when a loop ran it.
    #[cfg_attr(feature = "json", serde(skip_serializing_if = "Option::is_none"))]
    pub causality: Option<Causality>,
    /// Coverage of the crate under test, when collected (`coverage` feature,
    /// instrumented build).
    #[cfg(feature = "coverage")]
    #[cfg_attr(feature = "json", serde(skip_serializing_if = "Option::is_none"))]
    pub coverage: Option<crate::coverage::Summary>,
    /// Fault localization for a failure: the functions ranked by how much
    /// their coverage separates failing runs from passing ones (`coverage`
    /// feature, instrumented build).
    #[cfg(feature = "coverage")]
    #[cfg_attr(feature = "json", serde(skip_serializing_if = "Option::is_none"))]
    pub locate: Option<crate::coverage::Locate>,
    /// Path of the profraw written for `llvm-cov`, when requested.
    pub profraw: Option<PathBuf>,
    /// Path of the coverage grid page, when `Config::coverage.html` is set.
    pub coverage_html: Option<PathBuf>,
    /// How this run was started, when it ran under cargo, so a tool such as
    /// `ephyra visualize` can run the same property again.
    #[cfg_attr(feature = "json", serde(skip_serializing_if = "Option::is_none"))]
    pub run: Option<RunSpec>,
    /// Labels registered with [`cover`](crate::cover) and the share of passing
    /// tests that carried each.
    pub covers: BTreeMap<String, f64>,
    /// How many passing tests carried each label (see [`label`](crate::label)).
    pub labels: BTreeMap<String, u64>,
    /// How many passing tests ran at each size.
    pub sizes: BTreeMap<usize, u64>,
    /// How many inputs were discarded for each reason.
    pub discard_reasons: BTreeMap<String, u64>,
    /// Things worth looking at.
    pub health: Vec<HealthWarning>,
}

impl Report {
    pub(crate) fn new(seed: u64, max_size: usize) -> Self {
        Report {
            name: String::new(),
            status: Status::Passed,
            seed,
            tests: 0,
            unique_tests: 0,
            discarded: 0,
            iterations: 0,
            stopped_by_budget: false,
            max_size,
            duration: Duration::ZERO,
            gen_time: Duration::ZERO,
            prop_time: Duration::ZERO,
            distinct_inputs_ratio: 1.0,
            distinct_growth: Series::default(),
            features: BTreeMap::new(),
            timing: None,
            samples: Vec::new(),
            failure: None,
            failures: Vec::new(),
            abort: None,
            replay: None,
            regressions: RegressionsSummary::default(),
            target: None,
            causality: None,
            #[cfg(feature = "coverage")]
            coverage: None,
            #[cfg(feature = "coverage")]
            locate: None,
            profraw: None,
            coverage_html: None,
            run: None,
            covers: BTreeMap::new(),
            labels: BTreeMap::new(),
            sizes: BTreeMap::new(),
            discard_reasons: BTreeMap::new(),
            health: Vec::new(),
        }
    }

    /// Whether the property held.
    pub fn passed(&self) -> bool {
        self.status == Status::Passed
    }

    /// The best counterexample, if the run failed.
    pub fn counterexample(&self) -> Option<&Counterexample> {
        self.failure.as_ref().map(Failure::counterexample)
    }

    /// Panic with the rendered report unless the property held. Use this at
    /// the end of a `#[test]`.
    ///
    /// On success, write selected warnings directly to standard error. These
    /// include ignored settings, stale regressions, unmet `cover` conditions,
    /// and replay points that did not reproduce a failure. Warnings shared
    /// across properties appear once per process. To see the full report of
    /// a passing run, print it separately.
    #[track_caller]
    pub fn assert_passed(&self) {
        if !self.passed() {
            panic!("{self}");
        }
        notice::show(self);
    }

    /// Render the report as pretty-printed JSON.
    #[cfg(feature = "json")]
    pub fn to_json(&self) -> String {
        serde_json::to_string_pretty(self).expect("Report is always serialisable")
    }

    pub(crate) fn search_error(&mut self, message: String) {
        if self.passed() {
            self.status = Status::Aborted;
            self.abort = Some(Abort {
                message: message.clone(),
                location: None,
                iteration: self.iterations,
            });
        }
        self.warn(SEARCH_ERROR, message);
    }

    pub(crate) fn warn(&mut self, kind: &str, message: impl Into<String>) {
        self.health.push(HealthWarning { kind: kind.to_string(), message: message.into() });
    }
}

const SEARCH_ERROR: &str = "search_error";

/// A time series sampled whenever the value grew, thinned to at most 512
/// points (every other point is dropped when it fills up, so the resolution
/// stays even across the run).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Series {
    /// `(x, y)` points in increasing `x`.
    pub points: Vec<(u64, u64)>,
}

impl Series {
    /// Append a point, thinning the series when it fills up.
    pub(crate) fn push(&mut self, x: u64, y: u64) {
        self.points.push((x, y));
        if self.points.len() > 512 {
            let last = self.points.pop();
            let mut keep = false;
            self.points.retain(|_| {
                keep = !keep;
                keep
            });
            self.points.extend(last);
        }
    }
}

/// One bucket of a feature histogram.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Bucket {
    /// Lower bound, inclusive.
    pub from: f64,
    /// Upper bound, inclusive unless the next bucket starts here.
    pub to: f64,
    /// Values in the bucket.
    pub count: u64,
}

/// A numeric feature over the passing tests (see [`feature`](crate::feature)).
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct FeatureSummary {
    /// Values recorded.
    pub count: u64,
    /// Smallest value.
    pub min: f64,
    /// Largest value.
    pub max: f64,
    /// Arithmetic mean.
    pub mean: f64,
    /// Median.
    pub median: f64,
    /// 90th percentile.
    pub p90: f64,
    /// Up to eight buckets between `min` and `max`; one per value when the
    /// values are a few integers.
    pub histogram: Vec<Bucket>,
}

impl FeatureSummary {
    /// Summarise finite values.
    pub(crate) fn of(mut values: Vec<f64>) -> FeatureSummary {
        values.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
        let count = values.len() as u64;
        let min = values[0];
        let max = values[values.len() - 1];
        let sum = values.iter().sum::<f64>();
        // Rounding can put the mean outside the range, even of equal values.
        let mean = if sum.is_finite() {
            sum / count as f64
        } else {
            values.iter().map(|v| v / count as f64).sum::<f64>()
        }
        .clamp(min, max);
        let median = values[values.len() / 2];
        let p90 = values[(values.len() * 9 / 10).min(values.len() - 1)];
        let integral = values.iter().all(|v| v.fract() == 0.0);
        // If the span overflows, compute the bucket starts at half scale.
        let scale = if (max - min).is_finite() { 1.0 } else { 0.5 };
        let span = max * scale - min * scale;
        let width = if integral { ((span + 1.0) / 8.0).ceil() } else { span / 8.0 };
        // Fewer than eight when whole buckets reach `max` earlier, or when
        // rounding puts several starts on the same number.
        let mut starts: Vec<f64> = (0..8)
            .map(|i| (min * scale + width * i as f64) / scale)
            .filter(|&start| start <= max)
            .collect();
        starts.dedup();
        let mut rest = &values[..];
        let mut histogram = Vec::with_capacity(starts.len());
        for (i, &from) in starts.iter().enumerate() {
            let (to, n) = match starts.get(i + 1) {
                Some(&next) => {
                    // At large magnitudes, `next - 1.0` can round back to `next`.
                    let to = if integral { (next - 1.0).min(next.next_down()) } else { next };
                    (to, rest.partition_point(|&v| v < next))
                },
                None => (max, rest.len()),
            };
            histogram.push(Bucket { from, to, count: n as u64 });
            rest = &rest[n..];
        }
        FeatureSummary { count, min, max, mean, median, p90, histogram }
    }
}

/// Quantiles of a set of durations.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct DurationStats {
    /// Median.
    pub median: Duration,
    /// 90th percentile.
    pub p90: Duration,
    /// Longest.
    pub max: Duration,
}

impl DurationStats {
    /// From per-input microseconds; `None` when empty.
    pub(crate) fn of(mut micros: Vec<u32>) -> Option<DurationStats> {
        if micros.is_empty() {
            return None;
        }
        micros.sort_unstable();
        let at = |q: usize| Duration::from_micros(u64::from(micros[q.min(micros.len() - 1)]));
        Some(DurationStats {
            median: at(micros.len() / 2),
            p90: at(micros.len() * 9 / 10),
            max: at(micros.len() - 1),
        })
    }
}

/// Per-input timing over the run.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Timing {
    /// Time the property took per input.
    pub prop: DurationStats,
    /// Time generation took per input (mutation, in the targeted phase).
    pub generation: DurationStats,
    /// `Debug` rendering of the input the property took longest on, when
    /// known.
    pub slowest: Option<String>,
}

/// Where an input came from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
#[cfg_attr(feature = "json", serde(rename_all = "lowercase"))]
pub enum Origin {
    /// The random phase.
    Random,
    /// A fresh input drawn during the targeted phase.
    Explore,
    /// A mutant of a pool input in the targeted phase.
    Mutation,
    /// The explicit replay point.
    Replay,
    /// A failing trace resumed after a prefix, in causality analysis.
    Branch,
}

impl Origin {
    /// The lowercase name used in reports and observation files.
    pub fn as_str(self) -> &'static str {
        match self {
            Origin::Random => "random",
            Origin::Explore => "explore",
            Origin::Mutation => "mutation",
            Origin::Replay => "replay",
            Origin::Branch => "branch",
        }
    }
}

impl fmt::Display for Origin {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// One of the passing inputs shown in the report.
#[derive(Clone, Debug, PartialEq)]
#[cfg_attr(feature = "json", derive(serde::Serialize))]
pub struct Sample {
    /// `Debug` rendering, cut at 200 characters with a trailing `…`.
    pub debug: String,
    /// How the input was produced.
    pub origin: Origin,
    /// The size it was generated at.
    pub size: usize,
    /// Its iteration number.
    pub iteration: u64,
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            Config,
            check,
            gens::{
                self,
                BoxGen,
                GenExt,
            },
        },
    };

    /// `(from, to, count)` of each bucket.
    fn histogram(values: &[f64]) -> Vec<(f64, f64, u64)> {
        let summary = FeatureSummary::of(values.to_vec());
        summary.histogram.iter().map(|b| (b.from, b.to, b.count)).collect()
    }

    #[test]
    fn the_mean_of_equal_values_is_that_value() {
        // 31 copies of this value sum to more than 31 times it.
        let v = 0.4592843653012131;
        let summary = FeatureSummary::of(vec![v; 31]);
        assert_eq!((summary.min, summary.mean, summary.max), (v, v, v));
    }

    #[test]
    fn histograms_of_rounded_and_extreme_values() {
        assert_eq!(
            histogram(&[0.0, 19.0, 5.0]),
            [
                (0.0, 2.0, 1),
                (3.0, 5.0, 1),
                (6.0, 8.0, 0),
                (9.0, 11.0, 0),
                (12.0, 14.0, 0),
                (15.0, 17.0, 0),
                (18.0, 19.0, 1)
            ]
        );
        // 0.3 is below the rounded start of the bucket after 0.25.
        let close = histogram(&[0.0, 0.3, 0.4]);
        assert_eq!((close[0].2, close[5].2, close[7].2), (1, 1, 1), "{close:?}");
        let wide = histogram(&[-f64::MAX, 5e307]);
        assert_eq!((wide.len(), wide[0].2, wide[7].2), (8, 1, 1), "{wide:?}");
        assert_eq!(FeatureSummary::of(vec![f64::MAX; 3]).mean, f64::MAX);
        assert_eq!(FeatureSummary::of(vec![f64::MAX, f64::MAX / 2.0]).mean, f64::MAX * 0.75);
        // Above 2^53 an `f64` holds only even integers.
        let exact = 2f64.powi(53);
        assert_eq!(histogram(&[exact, exact]), [(exact, exact, 2)]);
        assert_eq!(
            histogram(&[exact + 2.0, exact - 1.0]),
            [(exact - 1.0, exact - 1.0, 1), (exact, exact, 0), (exact + 2.0, exact + 2.0, 1)]
        );
    }

    #[test]
    fn histograms_count_every_value_once() {
        let centers = vec![0.0, 0.1, -(2f64.powi(53)), 1e16, f64::MAX, f64::MIN];
        let center = gens::one_of(vec![
            BoxGen::new(gens::pick_from(centers)),
            BoxGen::new(gens::f64_bits()),
        ]);
        let scale = gens::pick_from(vec![1.0, 0.01, 5e-324, 1e14, 1e307]);
        let offset = gens::one_of(vec![
            BoxGen::new(gens::int(-20i32..=20).map(f64::from)),
            BoxGen::new(gens::f64()),
            BoxGen::new(gens::f64_bits()),
        ]);
        let mut config = Config::default().seed(1).no_regressions();
        config.coverage.enabled = false;
        let report =
            check(&config, (center, scale, gens::vec(offset)), |(center, scale, offsets)| {
                let values = offsets.iter().map(|offset| center + scale * offset);
                let values: Vec<f64> = values.filter(|v| v.is_finite()).collect();
                if values.is_empty() {
                    return;
                }
                let FeatureSummary { min, max, mean, histogram, .. } =
                    FeatureSummary::of(values.clone());
                assert!(mean.is_finite());
                assert!((1..=8).contains(&histogram.len()), "{histogram:?}");
                let integral = values.iter().all(|v| v.fract() == 0.0);
                for (i, bucket) in histogram.iter().enumerate() {
                    let next = histogram.get(i + 1).map_or(f64::INFINITY, |next| next.from);
                    assert!(bucket.from <= bucket.to && bucket.from < next, "{histogram:?}");
                    if integral {
                        assert!(bucket.to < next, "{histogram:?}");
                    } else {
                        assert_eq!(bucket.to, next.min(max), "{histogram:?}");
                    }
                    let inside = values.iter().filter(|&&v| bucket.from <= v && v < next);
                    assert!(inside.clone().all(|&v| v <= bucket.to), "{histogram:?}");
                    assert_eq!(inside.count() as u64, bucket.count, "{histogram:?}");
                }
                assert_eq!((histogram[0].from, histogram[histogram.len() - 1].to), (min, max));
            });
        assert!(report.passed(), "{report}");
    }
}
