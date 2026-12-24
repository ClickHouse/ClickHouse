// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! The quality checks that `ephyra check` runs, through the tests that
//! `#[ephyra::generator]` and `#[ephyra::test(gen = ...)]` add: a
//! generator against its predicate, or a property's strategy against the
//! property's domain. Each run checks generated values and their hooks.

use std::{
    cell::Cell,
    fmt::Debug,
};

use {
    super::{
        Case,
        Cases,
        ShrinkRules,
        mutant,
        shrinks,
    },
    crate::{
        BoxGen,
        Config,
        Gen,
        Report,
        Run,
        Source,
        TestResult,
        Testable,
        runner::{
            Outcome,
            evaluate,
            labels,
            panic,
        },
    },
};

/// Shrink candidates checked per input.
const CANDIDATES: usize = 64;
/// Mutants checked per input.
const MUTANTS: u64 = 4;

/// Check `generator` against `predicate`: every generated value, shrink
/// candidate, first-candidate chain step and mutant satisfies it, shrink
/// chains settle, and `metrics` stay finite (they are reported as
/// features). An implementation detail of the check test that
/// `#[ephyra::generator]` adds.
#[doc(hidden)]
pub fn __check_generator<G, S, M>(config: &Config, generator: G, predicate: S, metrics: M) -> Report
where
    G: Gen + 'static,
    G::Value: Clone + Debug + 'static,
    S: Fn(&G::Value) -> bool,
    M: Fn(&G::Value, usize) -> Vec<(&'static str, f64)>,
{
    let config = crate::verify::authored_by(config, &predicate);
    let domain = move |value: &G::Value| {
        match panic::catch(|| predicate(value)) {
            Ok(true) => None,
            Ok(false) => Some("the predicate returned false".to_string()),
            Err(info) => Some(format!("the predicate panicked: {}", info.message)),
        }
    };
    run_check(&config, generator, domain, Generated::MustSatisfy, metrics)
}

/// Check a property's strategy against the property's domain: an input the
/// property discards (through `assume!`) is outside it. Generated values
/// outside the domain are counted as discards; shrink candidates, chain
/// steps and mutants outside it fail the check. A property failure or panic
/// is an applicable input, not a problem with the strategy. An
/// implementation detail of the check test that
/// `#[ephyra::test(gen = ...)]` adds.
#[doc(hidden)]
pub fn __check_strategy<G, R, P, M>(
    config: &Config,
    generator: G,
    mut property: P,
    metrics: M,
) -> Report
where
    G: Gen + 'static,
    G::Value: Clone + Debug + 'static,
    R: Testable,
    P: FnMut(G::Value) -> R,
    M: Fn(&G::Value, usize) -> Vec<(&'static str, f64)>,
{
    let config = crate::verify::authored_by(config, &property);
    let domain = move |value: &G::Value| {
        match evaluate(&mut property, value.clone(), false).0 {
            Ok(Outcome::Discard(reason)) => Some(format!("the property discarded it: {reason}")),
            Ok(_) | Err(_) => None,
        }
    };
    run_check(&config, generator, domain, Generated::MayDiscard, metrics)
}

/// What a generated value outside the domain means.
#[derive(Clone, Copy)]
enum Generated {
    /// A failure: the generator promises the predicate.
    MustSatisfy,
    /// A discard: a strategy may approximate the domain.
    MayDiscard,
}

/// The generator under test, without its shrinker: see [`run_check`].
struct Unshrunk<T>(BoxGen<T>);

impl<T> Gen for Unshrunk<T> {
    type Value = T;

    fn generate(&self, g: &mut Source) -> T {
        self.0.generate(g)
    }

    fn mutate(&self, value: &T, g: &mut Source) -> T {
        self.0.mutate(value, g)
    }
}

fn run_check<G, D, M>(
    config: &Config,
    generator: G,
    mut domain: D,
    generated: Generated,
    metrics: M,
) -> Report
where
    G: Gen + 'static,
    G::Value: Clone + Debug + 'static,
    D: FnMut(&G::Value) -> Option<String>,
    M: Fn(&G::Value, usize) -> Vec<(&'static str, f64)>,
{
    let hooks = BoxGen::new(generator);
    // Not shrunk: the only shrinker at hand is the one under test, and with no
    // measure of size here, a broken one (one that grows the value) would take
    // the counterexample along. The report shows the generated value that
    // exposed the problem.
    let shared = Unshrunk(hooks.clone());
    let drawing = Cell::new(true);
    let mut run = Run::with_property(config, Cases(shared), |config| {
        let attempts = config.filter_max_attempts;
        let drawing = &drawing;
        let mut outside = false;
        move |case: Case<G::Value>| {
            if let Some(reason) = domain(&case.value) {
                return match generated {
                    Generated::MustSatisfy if drawing.get() || outside => {
                        outside = true;
                        TestResult::fail(format!("generated value: {reason}"))
                    },
                    _ => TestResult::discard(reason),
                };
            }
            let sources = (0..MUTANTS).map(|index| case.source(index, case.size, attempts));
            let checked = hooks_keep_the_domain(&case.value, &hooks, &mut domain, sources)
                .and_then(|()| record_metrics(metrics(&case.value, case.size)));
            match checked {
                Ok(()) => TestResult::Pass,
                Err(problem) => TestResult::fail(problem),
            }
        }
    });
    if !run.remembered() {
        while run.wants_more() {
            let Some(input) = run.draw() else { continue };
            run.test(&input);
        }
    }
    // When localizing a hook failure, skip neighbors outside the original domain.
    drawing.set(false);
    run.finish()
}

/// The first `CANDIDATES` shrink candidates of `value` and the
/// first-candidate chain from it stay in the domain (see [`shrinks`]), and
/// a mutant from each of `sources` is drawn without a discard and stays in
/// it.
fn hooks_keep_the_domain<T: Debug>(
    value: &T,
    hooks: &BoxGen<T>,
    domain: &mut impl FnMut(&T) -> Option<String>,
    sources: impl Iterator<Item = Source>,
) -> Result<(), String> {
    let rules = ShrinkRules { candidates: Some(CANDIDATES), size: None, chain_in_domain: true };
    shrinks(value, hooks, domain, &rules)?;
    for source in sources {
        mutant(value, hooks, domain, source)?;
    }
    Ok(())
}

/// Report each metric as a feature; a non-finite one is a problem.
fn record_metrics(measured: Vec<(&'static str, f64)>) -> Result<(), String> {
    for (name, value) in measured {
        if !value.is_finite() {
            return Err(format!("metric `{name}` is {value}"));
        }
        labels::feature(name, value);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::ops::ControlFlow;

    use {
        super::*,
        crate::{
            GenExt,
            Status,
            gens,
        },
    };

    fn cfg() -> Config {
        Config::default().seed(1).tests(200).no_regressions()
    }

    fn no_metrics<T>(_: &T, _: usize) -> Vec<(&'static str, f64)> {
        Vec::new()
    }

    fn problem(report: &Report) -> String {
        assert_eq!(report.status, Status::Failed, "{report}");
        report.failure.as_ref().and_then(|f| f.message.clone()).unwrap_or_default()
    }

    #[test]
    fn a_generator_that_keeps_its_predicate_passes_and_reports_its_metrics() {
        let report = __check_generator(
            &cfg(),
            gens::int(0u8..=9),
            |v| *v <= 9,
            |v, size| vec![("value", f64::from(*v)), ("size", size as f64)],
        );
        report.assert_passed();
        assert_eq!(report.tests, 200);
        assert_eq!(report.features["value"].count, 200);
        assert!(report.features.contains_key("size"));
    }

    #[test]
    fn generated_values_outside_the_predicate_fail_unshrunk() {
        let report = __check_generator(&cfg(), gens::int(5u8..=9), |v| *v < 5, no_metrics);
        assert!(problem(&report).contains("generated value: the predicate returned false"));
        // the generated value that exposed it: the hooks under test do not shrink it
        let shown: u8 = report.counterexample().unwrap().debug.parse().unwrap();
        assert!((5..=9).contains(&shown));
    }

    #[test]
    fn hooks_that_leave_the_predicate_fail() {
        let at_least_one = |v: &u8| *v >= 1;
        let candidate = gens::constant(2u8).with_shrink(|_, visit| visit(0));
        let report = __check_generator(&cfg(), candidate, at_least_one, no_metrics);
        assert!(problem(&report).contains("shrink candidate 0"), "{report}");
        assert_eq!(report.counterexample().unwrap().debug, "2");

        // 3's own candidate is fine; its chain reaches 0 through 2.
        let chain = gens::constant(3u8)
            .with_shrink(|v, visit| {
                match v {
                    3 => visit(2),
                    2 => visit(0),
                    _ => ControlFlow::Continue(()),
                }
            })
            .boxed();
        let report = __check_generator(&cfg(), chain, |v| *v >= 2, no_metrics);
        assert!(problem(&report).contains("shrink chain step 0"), "{report}");
        assert_eq!(report.counterexample().unwrap().debug, "3");

        let mutant = gens::constant(2u8).with_mutate(|_, _| 0);
        let report = __check_generator(&cfg(), mutant, at_least_one, no_metrics);
        assert!(problem(&report).contains("mutant 0"), "{report}");
    }

    #[test]
    fn shrink_chains_must_settle() {
        let cycle = gens::constant(1u8).with_shrink(|v, visit| visit(if *v == 1 { 2 } else { 1 }));
        let report = __check_generator(&cfg(), cycle, |_| true, no_metrics);
        assert!(problem(&report).contains("revisits"), "{report}");

        // A shrinker that grows the value does not move the counterexample.
        let grows = gens::constant(String::new()).with_shrink(|s, visit| visit(format!("{s}a")));
        let report = __check_generator(&cfg(), grows, |_| true, no_metrics);
        assert!(problem(&report).contains("did not settle"), "{report}");
        assert_eq!(report.counterexample().unwrap().debug, "\"\"");
    }

    #[test]
    fn a_panicking_shrinker_fails() {
        let panics = gens::int(0u32..=1000)
            .with_shrink(|v, visit| visit(v.checked_sub(10).expect("ten or more")))
            .boxed();
        let report = __check_generator(&cfg(), panics.clone(), |_| true, no_metrics);
        assert!(problem(&report).contains("the shrinker panicked at "), "{report}");
        assert!(problem(&report).contains("ten or more"), "{report}");
        let report = __check_strategy(&cfg(), panics, |_| true, no_metrics);
        assert!(problem(&report).contains("the shrinker panicked at "), "{report}");
    }

    #[test]
    fn non_finite_metrics_fail() {
        let report = __check_generator(
            &cfg(),
            gens::int(0u8..=9),
            |_| true,
            |_, _| vec![("ratio", f64::NAN)],
        );
        assert!(problem(&report).contains("metric `ratio` is NaN"), "{report}");
    }

    #[test]
    fn a_strategy_may_meet_property_failures_but_not_leave_the_domain() {
        let even = |v: i32| {
            if v % 2 == 0 {
                TestResult::fail("the property found a counterexample")
            } else {
                TestResult::discard("assume: v % 2 == 0")
            }
        };
        __check_strategy(&cfg(), gens::constant(2i32), even, no_metrics).assert_passed();

        let report = __check_strategy(&cfg(), gens::constant(3i32), even, no_metrics);
        assert_eq!(report.status, Status::GaveUp, "{report}");
        assert!(report.discard_reasons.keys().any(|r| r.contains("assume: v % 2 == 0")));

        let leaves = gens::constant(2i32).with_shrink(|_, visit| visit(3));
        let report = __check_strategy(&cfg(), leaves, even, no_metrics);
        assert!(problem(&report).contains("shrink candidate 3: the property discarded it"));
    }

    #[test]
    fn the_property_under_a_strategy_check_does_not_reach_the_check_report() {
        let labelled = |_: i32| {
            crate::label("from the property");
            crate::feature("property feature", 1.0);
            true
        };
        let report = __check_strategy(&cfg(), gens::int(0i32..=9), labelled, |v, _| {
            vec![("v", f64::from(*v))]
        });
        report.assert_passed();
        assert!(report.labels.is_empty(), "{:?}", report.labels);
        assert!(!report.features.contains_key("property feature"));
        assert_eq!(report.features["v"].count, 200);
    }
}
