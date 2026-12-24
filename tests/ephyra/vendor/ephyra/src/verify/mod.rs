// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! Checkers for generators, shrinkers and mutators.
//!
//! A shrinker is correct when every candidate stays inside the generator's
//! support and is strictly smaller under a size measure; a mutator is
//! correct when every mutant stays inside the support. Both are ordinary
//! properties, so these checkers run them through [`check`] and report a
//! counterexample (the value and the offending candidate) like any other
//! failure. Give the *support* of the generator, not just the invariant the
//! property cares about: a shrinker verified against a weaker predicate can
//! shrink into inputs the generator never produces.
//!
//! ```
//! use ephyra::{check_shrinker, gens, Config};
//!
//! let die = gens::int(1u8..=6);
//! check_shrinker(&Config::default().tests(200), die, |d| (1..=6).contains(d), |d| u64::from(*d)).assert_passed();
//! ```

mod check;

use std::{
    cell::Cell,
    collections::HashSet,
    fmt::{
        self,
        Debug,
    },
    ops::ControlFlow,
};

#[doc(hidden)]
pub use self::check::{
    __check_generator,
    __check_strategy,
};
use crate::{
    Config,
    Gen,
    Report,
    Run,
    Source,
    TestResult,
    check,
    classify,
    gens::BoxGen,
    hooks::{
        ShrinkFlow,
        ShrinkVisitor,
    },
    runner::{
        SAMPLE_CHARS,
        cap,
        panic,
    },
    shrink::first_candidate,
    source::mix,
};

/// Steps the first-candidate shrink chain may take before it must settle.
const CHAIN: usize = 1_000;

/// The configuration a checker runs with: the coverage filter defaults to
/// the crate that authored `support`, not to ephyra's own closures.
pub(crate) fn authored_by<S>(config: &Config, support: &S) -> Config {
    #[cfg(feature = "coverage")]
    {
        let mut config = config.clone();
        if config.coverage.filter.is_empty() {
            config.coverage.filter =
                crate::runner::crate_of(std::any::type_name_of_val(support)).to_string();
        }
        config
    }
    #[cfg(not(feature = "coverage"))]
    {
        let _ = support;
        config.clone()
    }
}

/// Every generated value satisfies `support`.
pub fn check_generator<G>(
    config: &Config,
    generator: G,
    support: impl Fn(&G::Value) -> bool,
) -> Report
where
    G: Gen,
    G::Value: Clone + Debug,
{
    let config = authored_by(config, &support);
    check(&config, generator, move |value| {
        TestResult::check(support(&value), "generated value outside the support")
    })
}

/// Every shrink candidate of every generated value satisfies `support` and
/// is strictly smaller under `size`, and following first candidates from
/// the value reaches a fixpoint without revisiting a value.
pub fn check_shrinker<G>(
    config: &Config,
    generator: G,
    support: impl Fn(&G::Value) -> bool,
    size: impl Fn(&G::Value) -> u64,
) -> Report
where
    G: Gen + 'static,
    G::Value: Clone + Debug + 'static,
{
    let hooks = BoxGen::new(generator);
    let shared = hooks.clone();
    let config = authored_by(config, &support);
    // The counterexample is shrunk with the shrinker under test, so it may only
    // get smaller under the caller's `size`: a failing value larger than the
    // smallest failure so far is discarded. A shrinker that grows the value
    // would otherwise take the counterexample along.
    let smallest = Cell::new(u64::MAX);
    check(&config, shared, move |value| {
        // Not a test of the shrinker, and so never the counterexample: a value outside
        // the support. Shrinking the failure with the shrinker under test would otherwise
        // report one (#113).
        if !support(&value) {
            return TestResult::discard("outside the support");
        }
        if size(&value) > smallest.get() {
            return TestResult::discard("larger than a failure already found");
        }
        let rules = ShrinkRules { candidates: None, size: Some(&size), chain_in_domain: false };
        match shrinks(&value, &hooks, &mut |v| outside(&support, v), &rules) {
            Ok(checked) => {
                classify(checked == 0, "no shrink candidates");
                TestResult::Pass
            },
            Err(problem) => {
                smallest.set(smallest.get().min(size(&value)));
                TestResult::fail(problem)
            },
        }
    })
}

/// Check one mutant of each generated value in `support`. The mutator uses
/// [`Config::max_size`] and [`Config::filter_max_attempts`]. Shrinking and
/// replay reuse the mutation seed drawn after the original value. A health
/// warning flags a mutator that returns its input most of the time.
pub fn check_mutator<G>(
    config: &Config,
    generator: G,
    support: impl Fn(&G::Value) -> bool,
) -> Report
where
    G: Gen + 'static,
    G::Value: Clone + Debug + 'static,
{
    let shared = BoxGen::new(generator);
    let hooks = shared.clone();
    let config = authored_by(config, &support);
    let run = Run::with_property(&config, Cases(shared), |config| {
        let max_size = config.max_size;
        let attempts = config.filter_max_attempts;
        move |case: Case<G::Value>| {
            // A shrink candidate outside the support cannot be a counterexample (#113).
            if !support(&case.value) {
                return TestResult::discard("outside the support");
            }
            let source = case.source(0, max_size, attempts);
            let mutant = match mutant(&case.value, &hooks, &mut |v| outside(&support, v), source) {
                Ok(mutant) => mutant,
                Err(problem) => return TestResult::fail(problem),
            };
            classify(format!("{mutant:?}") == format!("{case:?}"), "mutant identical to parent");
            TestResult::Pass
        }
    });
    let mut report = run.search();
    let inert = report.labels.get("mutant identical to parent").copied().unwrap_or(0);
    if report.tests >= 20 && inert * 2 > report.tests {
        report.warn(
            "mutator_inert",
            format!("{inert} of {} inputs produced an identical mutant", report.tests),
        );
    }
    report
}

/// Keep the mutation seed and draw size with the input. Reports and saved
/// regressions still render the input alone.
#[derive(Clone)]
struct Case<T> {
    value: T,
    seed: u64,
    size: usize,
}

impl<T> Case<T> {
    fn new(value: T, g: &mut Source) -> Self {
        Case { value, seed: g.int(..), size: g.size() }
    }

    fn source(&self, index: u64, size: usize, attempts: usize) -> Source {
        Source::new(mix(self.seed, index), size).with_filter_max_attempts(attempts)
    }
}

impl<T: Debug> Debug for Case<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.value.fmt(f)
    }
}

/// Drawing the seed last preserves the value at each replay point.
struct Cases<G>(G);

impl<G: Gen> Gen for Cases<G> {
    type Value = Case<G::Value>;

    fn generate(&self, g: &mut Source) -> Self::Value {
        Case::new(self.0.generate(g), g)
    }

    fn shrink(
        &self,
        case: &Self::Value,
        visitor: &mut ShrinkVisitor<'_, Self::Value>,
    ) -> ShrinkFlow {
        self.0.shrink(&case.value, &mut |value| visitor(Case { value, ..*case }))
    }

    fn mutate(&self, case: &Self::Value, g: &mut Source) -> Self::Value {
        Case::new(self.0.mutate(&case.value, g), g)
    }
}

/// `None` for a value inside `support`, the reason otherwise.
fn outside<T>(support: &impl Fn(&T) -> bool, value: &T) -> Option<String> {
    (!support(value)).then(|| "outside the support".to_string())
}

/// What [`shrinks`] holds a shrinker to besides keeping its candidates in
/// the domain and its first-candidate chain settling without revisits.
pub(crate) struct ShrinkRules<'a, T> {
    /// Candidates checked per value; all of them when `None`.
    pub(crate) candidates: Option<usize>,
    /// A measure every candidate must be strictly smaller under.
    pub(crate) size: Option<&'a dyn Fn(&T) -> u64>,
    /// Whether every step of the first-candidate chain must stay in the
    /// domain too.
    pub(crate) chain_in_domain: bool,
}

/// The shrink candidates of `value` differ from it, stay in the domain
/// (`domain` says why a value is outside it) and follow `rules`, and the
/// first-candidate chain from it never revisits a value and settles within
/// `CHAIN` steps, all without a panic. Returns how many candidates were
/// checked.
pub(crate) fn shrinks<T: Debug>(
    value: &T,
    hooks: &BoxGen<T>,
    domain: &mut impl FnMut(&T) -> Option<String>,
    rules: &ShrinkRules<'_, T>,
) -> Result<usize, String> {
    let parent = format!("{value:?}");
    let mut candidates = Vec::new();
    let visited = panic::catch(|| {
        hooks.shrink(value, &mut |candidate| {
            candidates.push(candidate);
            if rules.candidates.is_none_or(|limit| candidates.len() < limit) {
                ControlFlow::Continue(())
            } else {
                ControlFlow::Break(())
            }
        })
    });
    if let Err(info) = visited {
        return Err(format!("the shrinker {info}"));
    }
    let value_size = rules.size.map(|size| size(value));
    for candidate in &candidates {
        let rendered = format!("{candidate:?}");
        if rendered == parent {
            return Err("the shrinker returned its input unchanged".to_string());
        }
        if let Some(reason) = domain(candidate) {
            return Err(format!("shrink candidate {}: {reason}", cap(rendered, SAMPLE_CHARS)));
        }
        if let (Some(size), Some(value_size)) = (rules.size, value_size) {
            let candidate_size = size(candidate);
            if candidate_size >= value_size {
                return Err(format!(
                    "shrink candidate {}: not smaller (size {candidate_size} >= {value_size})",
                    cap(rendered, SAMPLE_CHARS)
                ));
            }
        }
    }
    let checked = candidates.len();
    let mut seen = HashSet::from([parent]);
    let Some(mut current) = candidates.into_iter().next() else { return Ok(checked) };
    for _ in 0..CHAIN {
        let rendered = format!("{current:?}");
        if !seen.insert(rendered.clone()) {
            return Err(format!(
                "the first-candidate shrink chain revisits {}",
                cap(rendered, SAMPLE_CHARS)
            ));
        }
        let next = match panic::catch(|| first_candidate(|visit| hooks.shrink(&current, visit))) {
            Ok(Some(next)) => next,
            Ok(None) => return Ok(checked),
            Err(info) => {
                return Err(format!(
                    "first-candidate shrink chain at {}: the shrinker {info}",
                    cap(rendered, SAMPLE_CHARS)
                ));
            },
        };
        if rules.chain_in_domain
            && let Some(reason) = domain(&next)
        {
            return Err(format!(
                "first-candidate shrink chain step {}: {reason}",
                cap(format!("{next:?}"), SAMPLE_CHARS)
            ));
        }
        current = next;
    }
    Err(format!(
        "the first-candidate shrink chain did not settle within {CHAIN} steps; last value {}",
        cap(format!("{current:?}"), SAMPLE_CHARS)
    ))
}


/// A mutant of `value` drawn from `source` without a discard and inside the
/// domain (`domain` says why a value is outside it).
pub(crate) fn mutant<T: Debug>(
    value: &T,
    hooks: &BoxGen<T>,
    domain: &mut impl FnMut(&T) -> Option<String>,
    mut source: Source,
) -> Result<T, String> {
    let mutant = hooks.mutate(value, &mut source);
    if let Some(reason) = source.discarded() {
        return Err(format!("the mutator discarded: {reason}"));
    }
    if let Some(reason) = domain(&mutant) {
        return Err(format!("mutant {}: {reason}", cap(format!("{mutant:?}"), SAMPLE_CHARS)));
    }
    Ok(mutant)
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            GenExt,
            gens,
        },
    };

    fn cfg() -> Config {
        Config::default().seed(1).tests(200).no_regressions()
    }

    #[test]
    fn a_checkers_counterexample_is_inside_the_support() {
        // #113: the failure was shrunk with the shrinker under test, out of the range.
        let support = |x: &i32| (10..=60).contains(x);
        let shrinker = gens::int(10i32..=60).with_shrink(|_, visit| visit(0));
        let report = check_shrinker(&cfg(), shrinker, support, |x| x.unsigned_abs() as u64);
        let failure = report.failure.as_ref().expect("the shrinker leaves the support");
        let x: i32 = failure.counterexample().debug.parse().unwrap();
        assert!(support(&x), "reported {x}");
        let mutator = gens::int(10i32..=60).with_mutate(|_, _| 0);
        let report = check_mutator(&cfg(), mutator, support);
        let x: i32 = report.failure.as_ref().unwrap().counterexample().debug.parse().unwrap();
        assert!(support(&x), "reported {x}");
    }

    #[test]
    fn generator_checker() {
        assert!(check_generator(&cfg(), gens::int(1u8..=6), |d| (1..=6).contains(d)).passed());
        let report = check_generator(&cfg(), gens::int(1u8..=6), |d| (1..=5).contains(d));
        assert!(!report.passed());
        assert_eq!(report.counterexample().unwrap().debug, "6");
    }

    #[test]
    fn shrinker_checker_accepts_built_ins_and_rejects_bad_hooks() {
        let die = gens::int(1u8..=6);
        assert!(check_shrinker(&cfg(), die, |d| (1..=6).contains(d), |d| u64::from(*d)).passed());
        let lists = gens::vec(gens::int(0i32..=9)).len(1..=5);
        let support =
            |v: &Vec<i32>| (1..=5).contains(&v.len()) && v.iter().all(|x| (0..=9).contains(x));
        let size = |v: &Vec<i32>| v.iter().map(|x| *x as u64 + 1).sum::<u64>();
        assert!(check_shrinker(&cfg(), lists, support, size).passed());

        let escapes = gens::int(1u8..=6).with_shrink(|_, visitor| visitor(0u8));
        let report = check_shrinker(&cfg(), escapes, |d| (1..=6).contains(d), |d| u64::from(*d));
        assert!(
            report
                .failure
                .as_ref()
                .unwrap()
                .message
                .as_deref()
                .unwrap()
                .contains("outside the support")
        );

        let grows =
            gens::int(1u8..=6).with_shrink(|d, visitor| visitor(d.saturating_add(1).min(6)));
        let report = check_shrinker(&cfg(), grows, |d| (1..=6).contains(d), |d| u64::from(*d));
        assert!(
            report.failure.as_ref().unwrap().message.as_deref().unwrap().contains("not smaller")
        );
    }

    #[test]
    fn a_panicking_shrinker_fails_the_shrinker_check() {
        let generator = gens::int(0u32..=1000)
            .with_shrink(|v, visitor| visitor(v.checked_sub(10).expect("ten or more")));
        let report = check_shrinker(&cfg(), generator, |_| true, |v| u64::from(*v));
        let message = report.failure.as_ref().unwrap().message.as_deref().unwrap();
        assert!(message.contains("the shrinker panicked at ") && message.contains("ten or more"));
        let smallest: u32 = report.counterexample().unwrap().debug.parse().unwrap();
        assert!(smallest < 10, "{report}");
    }

    #[test]
    fn mutator_checker() {
        assert!(check_mutator(&cfg(), gens::int(1u8..=6), |d| (1..=6).contains(d)).passed());
        let escapes = gens::int(1u8..=6).with_mutate(|d, _| d + 100);
        let report = check_mutator(&cfg(), escapes, |d| (1..=6).contains(d));
        assert!(
            report
                .failure
                .as_ref()
                .unwrap()
                .message
                .as_deref()
                .unwrap()
                .contains("outside the support")
        );
        let inert = gens::int(1u8..=6).with_mutate(|d, _| *d);
        let report = check_mutator(&cfg(), inert, |d| (1..=6).contains(d));
        assert!(report.passed());
        assert!(report.health.iter().any(|w| w.kind == "mutator_inert"), "{:?}", report.health);
    }
}
