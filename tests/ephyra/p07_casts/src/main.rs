//! p07_casts: type system and conversion laws of ClickHouse, with a Rust reference model.
//!
//!   p07_casts search <seed> <secs> <out>   search, findings in <out>/findings/<sig>/<n>/
//!   p07_casts sample <seed> <n>            print generated cases as SQL
//!   p07_casts repro <case.json>            rerun one finding (exit 1 = same signature)
//!   p07_casts coverage                     feature coverage of the server's query_log
mod case;
mod model;
mod props;
mod ty;

use case::Case;
use chdriver::Ch;
use ephyra::{Config, GenExt, Run, Source};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

pub const N: u32 = 7;

/// SQL string literal of arbitrary bytes
pub fn sqlstr(b: &[u8]) -> String {
    let mut o = String::from("'");
    for &c in b {
        match c {
            b'\'' => o.push_str("\\'"),
            b'\\' => o.push_str("\\\\"),
            0x20..=0x7e => o.push(c as char),
            _ => o.push_str(&format!("\\x{c:02X}")),
        }
    }
    o.push('\'');
    o
}

#[derive(Default, Debug, serde::Serialize)]
pub struct Stats {
    pub cases_by_kind: BTreeMap<String, u64>,
    /// masked difference classes (intended/documented behaviour, counted)
    pub masked: BTreeMap<String, u64>,
    /// expected exceptions by class (not findings)
    pub expected_errors: BTreeMap<String, u64>,
    /// constructs emitted by the generator (type families, formats, ops)
    pub constructs: BTreeMap<String, u64>,
    pub queries: u64,
}

impl Stats {
    pub fn mask(&mut self, k: &str) {
        *self.masked.entry(k.to_string()).or_default() += 1;
    }
    pub fn experr(&mut self, k: &str) {
        *self.expected_errors.entry(k.to_string()).or_default() += 1;
    }
    pub fn construct(&mut self, k: &str) {
        *self.constructs.entry(k.to_string()).or_default() += 1;
    }
}

#[derive(Debug, Clone)]
pub struct Fail {
    /// the check that failed (shrinking keeps it)
    pub sig: String,
    /// refinement from the shrunk case (type family, format, op)
    pub tag: String,
    pub msg: String,
}

impl Fail {
    pub fn full(&self) -> String {
        if self.tag.is_empty() { self.sig.clone() } else { format!("{}__{}", self.sig, self.tag) }
    }
}

thread_local! {
    /// while shrinking: only this signature counts as a failure
    static TARGET: RefCell<Option<String>> = const { RefCell::new(None) };
}

fn property(ctx: &mut props::Ctx, c: &Case) {
    if let Err(f) = props::check(ctx, c) {
        let keep = TARGET.with(|t| t.borrow().as_ref().is_none_or(|s| *s == f.sig));
        if keep {
            panic!("SIG:{}|{}", f.sig, f.msg);
        }
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| case::gen_case(g)).with_shrink(case::shrink_case)
}

fn write_stats(out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn write_finding(out: &str, n: u64, f: &Fail, c: &Case, seed: &str, sql: &str) {
    let dir = format!("{out}/findings/{}/{n}", f.full());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/case.sql"), sql).unwrap();
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&serde_json::json!({"signature": f.full(), "case": c})).unwrap()).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), format!("signature: {}\nseed: {seed}\n\n{}\n", f.full(), f.msg)).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let ch = Ch::new(N);
    ch.ensure_up();
    let ctx = Rc::new(RefCell::new(props::Ctx::new(ch, seed)));
    let mut cases = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last = Instant::now();
    let mut round = 0u64;
    let mut cov = serde_json::Value::Null;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(budget).no_regressions().name("p07");
        config.shrink.timeout_ms = Some(30_000);
        let c2 = ctx.clone();
        let mut run = Run::new(&config, case_gen(), move |c: Case| property(&mut c2.borrow_mut(), &c));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let k = input.value.kind();
            *ctx.borrow_mut().st.cases_by_kind.entry(k.into()).or_default() += 1;
            let tested = run.test(&input);
            if last.elapsed() > Duration::from_secs(3) {
                write_stats(out, cases, &ctx.borrow().st, &sigs, t0, &cov);
                last = Instant::now();
            }
            if tested.failed() {
                failed = true;
                break;
            }
        }
        if !failed {
            continue;
        }
        let orig = run.failure().cloned().unwrap();
        let first = props::check(&mut ctx.borrow_mut(), &orig).err();
        let Some(first) = first else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let count = sigs.get(&first.full()).copied().unwrap_or(0);
        if count >= 3 {
            *sigs.entry(first.full()).or_default() += 1;
            continue;
        }
        TARGET.with(|t| *t.borrow_mut() = Some(first.sig.clone()));
        let shrunk = run.shrink().cloned().unwrap_or(orig.clone());
        TARGET.with(|t| *t.borrow_mut() = None);
        let mut c = shrunk;
        let mut f = props::check(&mut ctx.borrow_mut(), &c).err();
        if f.as_ref().map(|f| &f.sig) != Some(&first.sig) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        // must reproduce once more
        let again = props::check(&mut ctx.borrow_mut(), &c).err().map(|g| g.full());
        if again.as_deref() != Some(f.full().as_str()) {
            *sigs.entry(format!("flaky_{}", f.full())).or_default() += 1;
            continue;
        }
        let n = sigs.entry(f.full()).or_default();
        *n += 1;
        let sql = props::last_script(&ctx.borrow(), &c);
        write_finding(out, *n, &f, &c, &format!("search seed {seed} round {round} (ephyra seed {rseed})"), &sql);
        eprintln!("finding {} ({})", f.full(), n);
        cov = ctx.borrow().ch.feature_coverage();
        write_stats(out, cases, &ctx.borrow().st, &sigs, t0, &cov);
    }
    cov = ctx.borrow().ch.feature_coverage();
    write_stats(out, cases, &ctx.borrow().st, &sigs, t0, &cov);
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).unwrap();
    let v: serde_json::Value = serde_json::from_str(&text).unwrap();
    let sig = v["signature"].as_str().unwrap().to_string();
    let c: Case = serde_json::from_value(v["case"].clone()).unwrap();
    let ch = Ch::new(N);
    ch.ensure_up();
    let mut ctx = props::Ctx::new(ch, 0);
    for attempt in 0..3 {
        match props::check(&mut ctx, &c) {
            Err(f) if f.full() == sig => {
                println!("reproduced {} (attempt {}):\n{}", f.full(), attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.full(), f.msg),
            Ok(()) => println!("passed"),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = case::gen_case(&mut g);
        println!("-- {}\n{}\n", c.kind(), props::script(&c));
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let msg = info.payload().downcast_ref::<String>().map(|s| s.as_str()).unwrap_or("");
        if !msg.starts_with("SIG:") {
            prev(info);
        }
    }));
    match args.get(1).map(|s| s.as_str()) {
        Some("search") => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") => std::process::exit(repro(&args[2])),
        Some("sample") => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        Some("coverage") => println!("{}", Ch::new(N).feature_coverage()),
        _ => {
            eprintln!("usage: p07_casts search <seed> <secs> <out> | sample <seed> <n> | repro <case.json> | coverage");
            std::process::exit(2);
        }
    }
}
