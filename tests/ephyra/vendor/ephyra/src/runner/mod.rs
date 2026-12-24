// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! The test loop: [`check`] and [`quickcheck`].

mod coverage;
mod exec;
mod failures;
pub mod labels;
pub(crate) mod panic;
mod remember;
#[doc(hidden)]
pub mod returned;
mod search;
mod shrinking;
mod stats;
pub mod testable;

use std::{
    collections::{
        BTreeMap,
        HashMap,
        HashSet,
    },
    fmt::Debug,
    time::Instant,
};

use {
    rand_chacha::ChaCha8Rng,
    rand_core::SeedableRng,
};

#[cfg(feature = "coverage")]
pub(crate) use self::coverage::crate_of;
pub use self::{
    exec::{
        Input,
        Tested,
    },
    testable::{
        Outcome,
        TestResult,
        Testable,
    },
};
use crate::{
    Arbitrary,
    Config,
    Gen,
    any,
    health,
    pool::Pool,
    report::{
        Report,
        Status,
    },
    source::{
        mix,
        random_seed,
    },
};

use self::{
    coverage::CoverageState,
    exec::{
        Exec,
        Naming,
        Skipped,
    },
    remember::Made,
    shrinking::{
        Found,
        Shrinking,
    },
    stats::{
        Stats,
        micros,
    },
};
pub(crate) use self::{
    exec::evaluate,
    stats::{
        SAMPLE_CHARS,
        cap,
    },
};

/// Run `property` against inputs from `generator` until [`Config::tests`]
/// inputs pass, one fails, too many are discarded, or a time limit elapses.
/// With [`Config::failures`] above 1, a failure does not end the run until
/// that many distinct failures are found (see [`signature`](crate::signature)),
/// and failing inputs count toward [`Config::tests`] as passing ones do.
///
/// Before random testing, an explicit replay point ([`Config::replay`] or
/// `EPHYRA_REPLAY`) and any stored regressions for this property are
/// regenerated and tested. A failing input is shrunk with the generator's
/// shrinker (see [`Config::shrink`]), remembered in the regressions file,
/// and reported with the seed and iteration that regenerate it (the seed of
/// the search, for a mutant).
/// Environment overrides (`EPHYRA_*`, see [`config`](crate::config)) are
/// applied on top of `config`.
///
/// If the property reports scores through [`target`](crate::target), the
/// random phase is followed by a targeted phase that mutates the
/// best-scoring inputs with the generator's mutator (see [`Config::target`]).
///
/// ```
/// use ephyra::{check, gens, Config};
///
/// let report = check(&Config::default().seed(1).tests(200), gens::vec(gens::int(-100i32..=100)), |mut v| {
///     v.sort();
///     v.windows(2).all(|w| w[0] <= w[1])
/// });
/// report.assert_passed();
/// ```
pub fn check<G, R, P>(config: &Config, generator: G, property: P) -> Report
where
    G: Gen,
    G::Value: Clone + Debug,
    R: Testable,
    P: FnMut(G::Value) -> R,
{
    Run::new(config, generator, property).search()
}

/// [`check`] with the type's [`Arbitrary`] generator and the default
/// [`Config`].
///
/// ```
/// use ephyra::quickcheck;
///
/// quickcheck(|(a, b): (u8, u8)| u16::from(a) + u16::from(b) >= u16::from(a)).assert_passed();
/// ```
pub fn quickcheck<T, R, P>(property: P) -> Report
where
    T: Arbitrary + Clone + Debug,
    R: Testable,
    P: FnMut(T) -> R,
{
    check(&Config::default(), any::<T>(), property)
}

fn property_name(config: &Config) -> String {
    config
        .name
        .clone()
        .or_else(|| std::thread::current().name().map(str::to_string))
        .unwrap_or_else(|| "unnamed".to_string())
}

/// One property-based test as a sequence of steps, for testing loops
/// written by hand. [`check`] uses this loop for random testing and may
/// add a targeted phase before [`finish`](Self::finish).
///
/// ```
/// use ephyra::{Config, Run, gens};
///
/// let config = Config::default().seed(1).tests(200);
/// let mut run = Run::new(&config, gens::vec(gens::int(-100i32..=100)), |v: Vec<i32>| {
///     v.iter().map(|&x| i64::from(x)).sum::<i64>().abs() < 1_000_000
/// });
/// if !run.remembered() {
///     while run.wants_more() {
///         let Some(input) = run.draw() else { continue };
///         let tested = run.test(&input);
///         if tested.passed() {
///             run.keep(input.value, &tested);
///         }
///     }
/// }
/// let report = run.finish();
/// report.assert_passed();
/// ```
///
/// [`new`](Self::new) applies the environment overrides, chooses the seed
/// and starts coverage collection when configured. [`draw`](Self::draw)
/// makes a random input, [`mutate`](Self::mutate) a variant of one, and
/// [`test`](Self::test) runs the property on any input, recording the
/// verdict, labels, features, timing and coverage in the report. Passing
/// inputs may be [kept](Self::keep) as seeds for mutation and taken back
/// with [`pool_pick`](Self::pool_pick). [`wants_more`](Self::wants_more)
/// tests the replay point and the stored regressions the first time it is
/// called (see [`remembered`](Self::remembered)) and applies the stopping
/// rules (the number of tests, the time budget, the timeout, the discard
/// limit, and a failure). Shrinking is a step too: [`shrink`](Self::shrink)
/// runs the built-in driver on the failure whenever the loop likes, or
/// [`reproduces`](Self::reproduces) and [`shrunk_to`](Self::shrunk_to) let
/// the loop drive its own.
/// [`finish`](Self::finish) shrinks the first failure if nothing did,
/// localizes it, remembers it and writes the report, its files and its
/// pages.
///
/// With [`Config::failures`] above 1 the same loop collects several
/// distinct failures: [`test`](Self::test) keeps the first failure of each
/// new signature, and [`wants_more`](Self::wants_more) shrinks, remembers
/// and records it, then lets the loop go on until that many are found or
/// the tests or time run out. A loop that shrinks by hand calls
/// [`shrink`](Self::shrink), [`reproduces`](Self::reproduces) or
/// [`shrunk_to`](Self::shrunk_to) when a failed test leaves
/// [`failure`](Self::failure) set, before the next `wants_more`.
///
/// ```
/// use ephyra::{Config, Run, gens};
///
/// let config = Config::default().seed(1).tests(500).failures(3).no_regressions();
/// let mut run = Run::new(&config, gens::vec(gens::int(0u8..=9)), |v: Vec<u8>| {
///     assert!(!v.contains(&3), "a three");
///     assert!(!v.contains(&7), "a seven");
/// });
/// while run.wants_more() {
///     let Some(input) = run.draw() else { continue };
///     run.test(&input);
/// }
/// let report = run.finish();
/// let mut shrunk: Vec<&str> =
///     report.failures.iter().map(|f| f.failure.counterexample().debug.as_str()).collect();
/// shrunk.sort();
/// assert_eq!(shrunk, ["[3]", "[7]"]);
/// ```
///
/// To replay saved inputs, call [`remembered`](Self::remembered) before
/// starting the search. Inputs from `draw` carry a [replay point](Input::replay).
/// For a failing mutant, the runner saves the original draw and the sequence
/// of mutation iterations. In a custom loop, keep each parent with
/// [`keep`](Self::keep) or [`keep_always`](Self::keep_always) before testing
/// another input. The [`loops`](crate::loops) module tracks parents in its
/// seed pools. If the runner cannot reconstruct the failure, it warns and
/// gives the seed to repeat the search.
pub struct Run<G: Gen, P> {
    config: Config,
    generator: G,
    exec: Exec<P>,
    /// Also the run's seed and property name.
    report: Report,
    started: Instant,
    /// Whether the time budget ran out before the first input and the run
    /// was let on, once, to try one.
    overtime: bool,
    seen: HashSet<u64>,
    generated: u64,
    pool: Pool<G::Value>,
    /// How the values kept as seeds were made, by the hash of their
    /// rendering.
    seeds: HashMap<u64, Made<u64>>,
    /// The same for the last input tested.
    tested: Option<(u64, Made<G::Value>)>,
    /// `cover` labels: (times met, times seen) over passing tests.
    covers: BTreeMap<String, (u64, u64)>,
    stats: Stats,
    /// Whether any passing input reported a `target` score.
    saw_score: bool,
    /// The targeted phase's choices: explore or mutate, and which seed.
    rng: ChaCha8Rng,
    /// The first failure, shrunk and reported by [`finish`](Self::finish);
    /// with `Config::failures` above 1, the latest new one.
    pending: Option<Found<G::Value>>,
    /// With `Config::failures` above 1: the signatures found, in order,
    /// with how many failures had each.
    distinct: Vec<(exec::Signature, u64)>,
    /// Failing inputs of the search, which count toward `Config::tests`.
    failed: u64,
    /// Mutations made through [`mutate`](Self::mutate), for the target
    /// summary of hand-written loops.
    mutations: u64,
    /// The pending failure's shrinking, once it was reproduced.
    shrinking: Option<Shrinking<G::Value>>,
    /// What [`remembered`](Self::remembered) returned, once it ran.
    remembered: Option<bool>,
    /// Replay points this run saved before it tested the stored regressions.
    #[cfg(feature = "json")]
    appended: HashSet<crate::config::ReplayPoint>,
    /// Held while coverage is collected, so runs do not interleave.
    #[cfg(feature = "coverage")]
    lease: Option<crate::coverage::Lease>,
}

impl<G, R, P> Run<G, P>
where
    G: Gen,
    G::Value: Clone + Debug,
    R: Testable,
    P: FnMut(G::Value) -> R,
{
    /// Set up a run: the environment overrides applied on top of `config`,
    /// the seed chosen (or taken from the config), coverage collection
    /// started when configured and the binary is instrumented, and the
    /// report begun.
    pub fn new(config: &Config, generator: G, property: P) -> Self {
        Self::with_property(config, generator, |_| property)
    }

    /// Build a checker with the same configuration that drives the run.
    pub(crate) fn with_property(
        config: &Config,
        generator: G,
        make_property: impl FnOnce(&Config) -> P,
    ) -> Self {
        let (config, problems) = config.clone().apply_env_vars(std::env::vars());
        // With a replay point and no seed, the point's seed: it is the run the report's
        // "rerun the whole search" line and `Report::seed` must name (#98).
        let seed = config.seed.or(config.replay.map(|p| p.seed)).unwrap_or_else(random_seed);
        let mut report = Report {
            name: property_name(&config),
            run: crate::report::RunSpec::current(),
            ..Report::new(seed, config.max_size)
        };
        for problem in problems {
            report.warn("config_env", problem);
        }
        let property = make_property(&config);
        let mut sinks: Vec<Box<dyn crate::sink::RunSink>> = Vec::new();
        #[cfg(feature = "json")]
        if let Some(dir) = &config.report.observations {
            sinks.push(Box::new(crate::sink::ObservationFile::new(
                dir.clone(),
                report.name.clone(),
            )));
        }
        #[cfg(not(feature = "json"))]
        if config.report.observations.is_some() {
            report.warn("observations", "observation files need the `json` feature");
        }
        sinks.extend(crate::sink::open(&crate::sink::RunInfo { property: &report.name, seed }));
        let naming = (config.failures > 1).then(|| {
            Naming {
                name: config.signature.clone(),
                limit: config.report.truncate_debug_at,
                panicked: None,
            }
        });
        #[cfg_attr(not(feature = "coverage"), allow(unused_mut))]
        let mut run = Run {
            pool: Pool::new(config.target.pool_size, config.target.energy),
            seeds: HashMap::new(),
            tested: None,
            stats: Stats::new(config.report.samples),
            config,
            generator,
            exec: Exec { property, coverage: CoverageState::default(), sinks, naming },
            report,
            started: Instant::now(),
            overtime: false,
            seen: HashSet::new(),
            generated: 0,
            covers: BTreeMap::new(),
            saw_score: false,
            rng: ChaCha8Rng::seed_from_u64(mix(seed, u64::MAX - 1)),
            pending: None,
            distinct: Vec::new(),
            failed: 0,
            mutations: 0,
            shrinking: None,
            remembered: None,
            #[cfg(feature = "json")]
            appended: HashSet::new(),
            #[cfg(feature = "coverage")]
            lease: None,
        };
        #[cfg(feature = "coverage")]
        {
            run.lease = run.enable_coverage();
            // Coverage setup can wait for another run to release the process-wide lock.
            run.started = Instant::now();
        }
        run
    }

    pub(crate) fn search(mut self) -> Report {
        if self.remembered() {
            return self.finish();
        }
        self.random_search();
        if self.carry_on() && self.report.status == Status::Passed {
            self.targeted_search();
        }
        self.finish()
    }

    /// The generator, for loops that shrink or mutate by hand.
    pub fn generator(&self) -> &G {
        &self.generator
    }

    /// The failing input kept by [`test`](Self::test), as found. With
    /// [`Config::failures`] above 1, the latest new failure until
    /// [`wants_more`](Self::wants_more) records it; the recorded ones are
    /// in the [report](Self::report)'s `failures`.
    pub fn failure(&self) -> Option<&G::Value> {
        self.pending.as_ref().map(|found| &found.input.value)
    }

    /// The report so far.
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// Shrink, localize and remember the failure if there was one (every
    /// failure not yet recorded, with [`Config::failures`] above 1), then
    /// the final statistics, health checks and report output (JSON,
    /// observations, profile, the coverage grid).
    pub fn finish(self) -> Report {
        self.finish_search(None)
    }

    /// [`finish`](Self::finish) a custom search that ended with
    /// `search_error`, for `#[ephyra::test(search = ...)]`.
    pub(crate) fn finish_search(mut self, search_error: Option<String>) -> Report {
        self.warn_untested();
        if self.wanted() > 1 {
            self.finish_failures();
        } else if self.pending.is_some() {
            self.fail();
        }
        // Whatever ended the search, discards alone are not a pass, and neither is a
        // discarded replay point when nothing else was tested.
        let replay_discarded = self.report.replay.as_ref().is_some_and(|r| r.discarded);
        if self.report.status == Status::Passed
            && self.report.tests == 0
            && (self.report.discarded > 0 || replay_discarded)
        {
            self.report.status = Status::GaveUp;
        }
        if self.report.target.is_none() && self.mutations > 0 {
            self.report.target = self.target_summary(self.mutations);
        }
        if let Some(error) = search_error {
            self.report.search_error(error);
        }
        self.summarize();
        #[cfg(feature = "coverage")]
        self.finish_coverage();
        health::assess(&mut self.report);
        #[cfg(feature = "json")]
        if let Some(path) = &self.config.report.json_path {
            use std::io::Write;
            let line = serde_json::to_string(&self.report).expect("Report is always serialisable");
            let written = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .and_then(|mut file| writeln!(file, "{line}"));
            if let Err(e) = written {
                self.report
                    .warn("report_json", format!("could not append to {}: {e}", path.display()));
            }
        }
        for mut sink in std::mem::take(&mut self.exec.sinks) {
            if let Err(e) = sink.finish(&self.report) {
                self.report.warn("observations", e);
            }
        }
        self.report
    }
}

/// Steps for loops over traces (see [`Trace`](crate::Trace)).
impl<G, R, P> Run<G, P>
where
    G: crate::Trace,
    G::Value: Clone + Debug,
    R: Testable,
    P: FnMut(G::Value) -> R,
{
    /// Rewind the failing input kept by [`test`](Self::test) to its first
    /// `prefix` steps, continue it with fresh randomness
    /// ([`Trace::resume`](crate::Trace::resume)) and run the property on
    /// the continuation: `Some(true)` when it fails the way the failure did
    /// (same kind, same panic site), `Some(false)` when it passes or fails
    /// otherwise. `None` without a failure, when the failure did not
    /// reproduce, or when the continuation was discarded or its generation
    /// panicked (which aborts the run). Continuations are not counted as
    /// tests; with coverage they feed fault localization like mutants do.
    pub fn branch(&mut self, prefix: usize) -> Option<bool> {
        if !self.reproduce_pending() {
            return None;
        }
        let signature = self.shrinking.as_ref()?.signature.clone();
        let (parent, at) = {
            let found = self.pending.as_ref()?;
            let at = exec::At { seed: self.report.seed, ..found.derived("branch") };
            (found.input.value.clone(), at)
        };
        let iteration = self.next_iteration();
        let origin = crate::report::Origin::Branch;
        let made = self.produce(self.report.seed, iteration, origin, |g, source| {
            g.resume(&parent, prefix, source)
        });
        let input = match made {
            Ok(input) => input,
            Err(Skipped::Discarded(reason, _)) => {
                self.record_discard(reason);
                return None;
            },
            Err(Skipped::Panicked(info)) => {
                self.abort(info, iteration);
                return None;
            },
        };
        let ran = self.exec.run(input.value, at, None);
        self.report.prop_time += ran.elapsed;
        self.stats.prop_micros.push(micros(ran.elapsed));
        Some(ran.signature.as_ref() == Some(&signature))
    }

    /// Keep a causality analysis for the report.
    pub(crate) fn record_causality(&mut self, causality: crate::report::Causality) {
        self.report.causality = Some(causality);
    }
}

#[cfg(test)]
mod tests;
