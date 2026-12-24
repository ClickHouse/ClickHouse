// Unless explicitly stated otherwise all files in this repository are licensed under the MIT License.
// This product includes software developed at Datadog (https://www.datadoghq.com/) Copyright 2026-Present Datadog, Inc.

//! Output for passing tests.

use std::{
    collections::BTreeSet,
    io::Write,
    sync::{
        Mutex,
        PoisonError,
    },
};

use super::Report;

/// Keep advice in the full report. A suite can share a targets file, so a
/// property may miss targets meant for other properties. New warning kinds
/// appear on standard error unless listed here.
const ADVICE: [&str; 8] = [
    "coverage_plateau",
    "coverage_target_missed",
    "coverage_threads",
    "discard_ratio",
    "locate_unavailable",
    "low_distinct_inputs",
    "mutator_inert",
    "slow_generation",
];

/// Properties can share settings, coverage instrumentation and output sinks.
fn shared(kind: &str) -> bool {
    matches!(kind, "config_env" | "observations" | "profraw" | "report_json")
        || kind.starts_with("coverage")
}

/// Shared warnings already shown in this process, including the warning kind.
static SHOWN: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

/// Print from this crate so that `#[ephyra::test]` works in `#![no_std]` crates.
pub fn __print_passed(report: &Report) {
    if report.passed() {
        print!("{report}");
    }
}

pub(super) fn show(report: &Report) {
    if report.health.is_empty() && report.replay.is_none() {
        return;
    }
    let text = text(report, &mut SHOWN.lock().unwrap_or_else(PoisonError::into_inner));
    // Direct writes bypass the test harness's capture. Write the whole block
    // together so parallel tests do not interleave their warnings.
    let _ = std::io::stderr().write_all(text.as_bytes());
}

/// The block for `report`, empty when it has nothing to say. It starts with
/// a line break because the harness may have left a line open.
fn text(report: &Report, shown: &mut BTreeSet<String>) -> String {
    let mut lines = String::new();
    if let Some(replay) = report.replay.as_ref().filter(|replay| !replay.reproduced) {
        lines.push_str(&format!("  replay point {} did not fail\n", replay.point));
    }
    for warning in &report.health {
        let kind = warning.kind.as_str();
        if ADVICE.contains(&kind) {
            continue;
        }
        let line = format!("  warning [{kind}]: {}\n", warning.message);
        if !shared(kind) || shown.insert(line.clone()) {
            lines.push_str(&line);
        }
    }
    if lines.is_empty() {
        return lines;
    }
    format!("\nephyra: `{}` passed, with warnings\n{lines}", report.name)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(name: &str, warnings: &[(&str, &str)]) -> Report {
        let mut report = Report { name: name.to_string(), ..Report::new(1, 100) };
        for (kind, message) in warnings {
            report.warn(kind, *message);
        }
        report
    }

    #[test]
    fn advice_stays_in_the_report() {
        let shown = &mut BTreeSet::new();
        assert_eq!(text(&report("p", &[("coverage_target_missed", "missed")]), shown), "");
        let mixed = [("slow_generation", "slow"), ("cover", "unmet"), ("regressions", "stale")];
        assert_eq!(
            text(&report("a::p", &mixed), shown),
            "\nephyra: `a::p` passed, with warnings\n  warning [cover]: unmet\n  warning [regressions]: stale\n"
        );
    }

    #[test]
    fn problems_that_properties_share_are_shown_once() {
        let shown = &mut BTreeSet::new();
        let warnings = [
            ("config_env", "EPHYRA_TESTS=1_0"),
            ("coverage_filter", "few"),
            ("cover", "unmet"),
            ("report_json", "read only"),
            ("observations", "read only"),
        ];
        let first = text(&report("first", &warnings), shown);
        for (kind, message) in warnings {
            assert!(first.contains(&format!("warning [{kind}]: {message}")), "{first}");
        }
        let second = text(&report("second", &warnings), shown);
        assert_eq!(second, "\nephyra: `second` passed, with warnings\n  warning [cover]: unmet\n");
        let other = text(&report("third", &[("config_env", "EPHYRA_SEED=x")]), shown);
        assert!(other.contains("EPHYRA_SEED=x"), "{other}");
    }
}
