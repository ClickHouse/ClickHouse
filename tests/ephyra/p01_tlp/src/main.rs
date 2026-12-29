//! p01_tlp: Ternary Logic Partitioning (Rigger & Su, OOPSLA 2020) for ClickHouse, driven by ephyra.
//!
//!   p01_tlp search <seed> <secs> <out>
//!   p01_tlp repro <case.json>     (exit 1 reproduces, 0 does not)
//!   p01_tlp sample <seed> <n>

mod gen;

use chdriver::{msg_words, Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

fn db() -> &'static str {
    static DB: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    DB.get_or_init(|| std::env::var("P01_DB").unwrap_or_else(|_| "p01".into()))
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Rendered {
    pub setup: Vec<String>,
    pub settings: Vec<(String, String)>,
    pub checks: Vec<gen::Check>,
}

fn forced() -> &'static Vec<(String, String)> {
    static F: std::sync::OnceLock<Vec<(String, String)>> = std::sync::OnceLock::new();
    F.get_or_init(|| {
        std::env::var("P01_FORCE")
            .unwrap_or_default()
            .split(',')
            .filter_map(|kv| kv.split_once('=').map(|(k, v)| (k.to_string(), v.to_string())))
            .collect()
    })
}

pub fn render(c: &gen::Case) -> Rendered {
    Rendered {
        setup: gen::render_setup(&c.tables),
        settings: {
            // P01_FORCE="k=v,k2=v2": settings forced into every case (e.g. the old analyzer)
            let mut v: Vec<(String, String)> = c.settings.iter().filter(|(k, _)| !forced().iter().any(|(f, _)| f == k)).cloned().collect();
            v.extend(forced().iter().cloned());
            v
        },
        checks: c.queries.iter().map(|q| gen::render_query(&c.tables, q)).collect(),
    }
}

#[derive(Debug, Clone)]
pub struct Fail {
    /// panic-site class
    pub sig: &'static str,
    /// refinement (shape/joins, or the logical error words)
    pub tag: String,
    pub msg: String,
    /// index of the failing check
    pub check: usize,
}

impl Fail {
    pub fn signature(&self) -> String {
        if self.tag.is_empty() { self.sig.to_string() } else { format!("{}__{}", self.sig, self.tag) }
    }
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    checks_compared: u64,
    checks_equal: u64,
    /// the unpartitioned query Q failed with an ordinary exception: no comparison (generator waste)
    q_err: u64,
    /// Q succeeded, the TLP query failed with an ordinary exception (runtime error in p on rows Q never
    /// evaluated it on, short-circuit differences, type errors only p has): masked, not compared
    err_mismatch: u64,
    setup_err: u64,
    /// raw results differed only in the sign of a NaN or zero (`-nan`/`nan`, `-0`/`0`): masked
    masked_float_sign: u64,
    /// mismatch that disappears without convert_query_to_cnf=1 (known issue 112036)
    masked_known_cnf_nan: u64,
    rows_total: u64,
    ms_setup: u64,
    ms_q: u64,
    ms_tlp: u64,
    q_err_kinds: BTreeMap<String, u64>,
    tlp_err_kinds: BTreeMap<String, u64>,
    setup_err_kinds: BTreeMap<String, u64>,
    shape_compared: BTreeMap<String, u64>,
}

fn err_kind(e: &ChErr) -> String {
    match e {
        ChErr::Server { code, msg } => format!("{code}:{}", msg_words(msg)),
        ChErr::Transport(m) => format!("transport:{}", m.chars().take(40).collect::<String>()),
    }
}

fn settings_of(r: &Rendered) -> Vec<(&str, &str)> {
    let mut s: Vec<(&str, &str)> = vec![("database", db())];
    for (k, v) in &r.settings {
        s.push((k.as_str(), v.as_str()));
    }
    s
}

fn bug(ch: &Ch, e: &ChErr, check: usize, what: &str) -> Option<Fail> {
    let sig = ch.bug_signature(e)?;
    let msg = format!("{what}: {}", e.msg().chars().take(3000).collect::<String>());
    if sig == "crash" {
        ch.ensure_up();
        return Some(Fail { sig: "crash", tag: String::new(), msg: format!("{msg}\nserver log: {}", ch.server_log_tail(20)), check });
    }
    if sig == "hang" {
        return Some(Fail { sig: "hang", tag: String::new(), msg, check });
    }
    let tag = sig.trim_start_matches("logical_error__").to_string();
    Some(Fail { sig: "logical_error", tag, msg, check })
}

/// normalize the sign of NaN and zero in TSV fields
fn norm(s: &str) -> Vec<String> {
    let mut v: Vec<String> = s
        .lines()
        .map(|l| {
            l.split('\t')
                .map(|f| match f {
                    "-nan" => "nan",
                    "-0" => "0",
                    f => f,
                })
                .collect::<Vec<_>>()
                .join("\t")
        })
        .collect();
    v.sort();
    v
}

fn show(v: &[String]) -> String {
    let mut s: Vec<String> = v.iter().take(30).cloned().collect();
    if v.len() > 30 {
        s.push(format!("... ({} rows)", v.len()));
    }
    s.join("\n    ")
}

/// multiset difference a - b (first few)
fn diff(a: &[String], b: &[String]) -> Vec<String> {
    let mut m: BTreeMap<&str, i64> = BTreeMap::new();
    for x in a {
        *m.entry(x).or_default() += 1;
    }
    for x in b {
        *m.entry(x).or_default() -= 1;
    }
    m.into_iter().filter(|(_, c)| *c > 0).map(|(k, c)| format!("{k}  (x{c})")).take(10).collect()
}

pub fn check(ch: &Ch, r: &Rendered, st: &mut Stats) -> Result<(), Fail> {
    let t = Instant::now();
    let set = settings_of(r);
    for s in ["DROP TABLE IF EXISTS t0", "DROP TABLE IF EXISTS t1", "DROP TABLE IF EXISTS t2"] {
        if let Err(e) = ch.q_with(s, &[("database", db())]) {
            if let Some(f) = bug(ch, &e, 0, "setup") {
                return Err(f);
            }
        }
    }
    let slow: Option<u128> = std::env::var("P01_SLOW_MS").ok().and_then(|v| v.parse().ok());
    for s in &r.setup {
        let ts = Instant::now();
        let res = ch.q_with(s, &[("database", db())]);
        if slow.is_some_and(|m| ts.elapsed().as_millis() > m) {
            eprintln!("SLOW {:?} {}", ts.elapsed(), s.chars().take(150).collect::<String>());
        }
        if let Err(e) = res {
            if let Some(f) = bug(ch, &e, 0, &format!("setup {s}")) {
                return Err(f);
            }
            st.setup_err += 1;
            *st.setup_err_kinds.entry(err_kind(&e)).or_default() += 1;
            return Ok(());
        }
    }
    st.ms_setup += t.elapsed().as_millis() as u64;
    for (i, c) in r.checks.iter().enumerate() {
        let t = Instant::now();
        let a = ch.q_with(&c.q, &set);
        st.ms_q += t.elapsed().as_millis() as u64;
        let a = match a {
            Ok(a) => a,
            Err(e) => {
                if let Some(f) = bug(ch, &e, i, "Q") {
                    return Err(f);
                }
                st.q_err += 1;
                *st.q_err_kinds.entry(err_kind(&e)).or_default() += 1;
                continue;
            }
        };
        let t = Instant::now();
        let b = ch.q_with(&c.tlp, &set);
        st.ms_tlp += t.elapsed().as_millis() as u64;
        let b = match b {
            Ok(b) => b,
            Err(e) => {
                if let Some(f) = bug(ch, &e, i, "TLP") {
                    return Err(f);
                }
                st.err_mismatch += 1;
                *st.tlp_err_kinds.entry(err_kind(&e)).or_default() += 1;
                continue;
            }
        };
        st.checks_compared += 1;
        *st.shape_compared.entry(c.shape.clone()).or_default() += 1;
        let (na, nb) = (norm(&a), norm(&b));
        st.rows_total += na.len() as u64;
        if na != nb && r.settings.iter().any(|(k, v)| k == "convert_query_to_cnf" && v == "1") {
            // known bug https://github.com/ClickHouse/ClickHouse/issues/112036 (fix reverted, re-land open):
            // CNF rewrites NOT (x < c) to x >= c and drops NaN rows. Exclude narrowly: only when the same
            // check passes without the setting.
            let set2: Vec<(&str, &str)> = set.iter().filter(|(k, _)| *k != "convert_query_to_cnf").cloned().collect();
            if let (Ok(a2), Ok(b2)) = (ch.q_with(&c.q, &set2), ch.q_with(&c.tlp, &set2)) {
                if norm(&a2) == norm(&b2) {
                    st.masked_known_cnf_nan += 1;
                    continue;
                }
            }
        }
        if na == nb {
            st.checks_equal += 1;
            if chdriver::sorted_lines(&a) != chdriver::sorted_lines(&b) {
                st.masked_float_sign += 1;
            }
            continue;
        }
        let msg = format!(
            "TLP mismatch ({}): Q {} rows, TLP {} rows\n  only in Q:\n    {}\n  only in TLP:\n    {}\n  Q rows:\n    {}\n  TLP rows:\n    {}",
            c.shape,
            na.len(),
            nb.len(),
            diff(&na, &nb).join("\n    "),
            diff(&nb, &na).join("\n    "),
            show(&na),
            show(&nb)
        );
        {
            use std::io::Write;
            if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open("mismatches.log") {
                let _ = writeln!(f, "=== settings {:?}\nsetup: {:?}\nQ: {}\nTLP: {}\n{}\n", r.settings, r.setup, c.q, c.tlp, msg);
            }
        }
        let sig = match c.shape.as_str() {
            "where" => "tlp_where",
            "prewhere" => "tlp_prewhere",
            "distinct" => "tlp_distinct",
            "agg" => "tlp_agg",
            "group" => "tlp_group",
            _ => "tlp_having",
        };
        let mut tag = c.tag.clone();
        if r.settings.iter().any(|(k, v)| k == "enable_analyzer" && v == "0") {
            tag.push_str("_oldanalyzer");
        }
        return Err(Fail { sig, tag, msg, check: i });
    }
    Ok(())
}

/// one panic site per class, so shrinking never trades one failure class for another
fn property(ch: &Ch, r: &Rendered, st: &mut Stats) {
    if let Err(f) = check(ch, r, st) {
        match f.sig {
            "crash" => panic!("SIG:crash|{}", f.msg),
            "hang" => panic!("SIG:hang|{}", f.msg),
            "logical_error" => panic!("SIG:logical_error|{}", f.msg),
            "tlp_where" => panic!("SIG:tlp_where|{}", f.msg),
            "tlp_prewhere" => panic!("SIG:tlp_prewhere|{}", f.msg),
            "tlp_distinct" => panic!("SIG:tlp_distinct|{}", f.msg),
            "tlp_agg" => panic!("SIG:tlp_agg|{}", f.msg),
            "tlp_group" => panic!("SIG:tlp_group|{}", f.msg),
            _ => panic!("SIG:tlp_having|{}", f.msg),
        }
    }
}

fn case_gen() -> impl ephyra::Gen<Value = gen::Case> {
    (|g: &mut Source| gen::gen_case(g)).with_shrink(gen::shrink_case)
}

pub fn sql_script(r: &Rendered, only: Option<usize>) -> String {
    let mut s = String::from("CREATE DATABASE IF NOT EXISTS p01_repro;\nUSE p01_repro;\nDROP TABLE IF EXISTS t0;\nDROP TABLE IF EXISTS t1;\nDROP TABLE IF EXISTS t2;\n");
    for x in &r.setup {
        s.push_str(x);
        s.push_str(";\n");
    }
    for (k, v) in &r.settings {
        s.push_str(&format!("SET {k} = '{v}';\n"));
    }
    for (i, c) in r.checks.iter().enumerate() {
        if only.is_some_and(|o| o != i) {
            continue;
        }
        s.push_str(&format!("-- check {i} ({}): Q\n{};\n-- TLP: must return the same multiset\n{};\n", c.shape, c.q, c.tlp));
    }
    s
}

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Rendered,
}

fn write_finding(out: &str, n: u64, f: &Fail, r: &Rendered, seed: &str) {
    let sig = f.signature();
    // keep only the failing check
    let mut r1 = r.clone();
    r1.checks = vec![r.checks[f.check].clone()];
    let dir = format!("{out}/findings/{sig}/{n}");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), format!("signature: {sig}\nseed: {seed}\n\n{}\n", f.msg)).unwrap();
    let cf = CaseFile { signature: sig, case: r1.clone() };
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
    std::fs::write(format!("{dir}/case.sql"), sql_script(&r1, None)).unwrap();
}

fn write_stats(out: &str, cases: u64, failures: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("failures".into(), failures.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    let emitted = gen::EMITTED.with(|e| e.borrow().clone());
    m.insert("constructs_distinct".into(), emitted.len().into());
    m.insert("constructs".into(), serde_json::to_value(&emitted).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn init(ch: &Ch) {
    ch.ensure_up();
    gen::PORT.with(|p| *p.borrow_mut() = ch.tcp_port());
    ch.q(&format!("CREATE DATABASE IF NOT EXISTS {}", db())).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(1));
    init(&ch);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut failures = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_stats = Instant::now();
    let mut round = 0u64;
    let mut cov = serde_json::Value::Null;
    write_stats(out, 0, 0, &st.borrow(), &sigs, t0, &cov);
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("tlp");
        config.shrink.timeout_ms = Some(90_000);
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: gen::Case| {
            let r = render(&c);
            property(&ch2, &r, &mut st2.borrow_mut());
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last_stats.elapsed() > Duration::from_secs(5) {
                write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov);
                last_stats = Instant::now();
            }
            if tested.failed() {
                failed = true;
                break;
            }
        }
        cov = ch.feature_coverage();
        if !failed {
            continue;
        }
        failures += 1;
        let orig = run.failure().cloned().unwrap();
        let mut scratch = Stats::default();
        let Some(first) = check(&ch, &render(&orig), &mut scratch).err() else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let pre = first.signature();
        if sigs.get(&pre).copied().unwrap_or(0) >= 3 && first.sig != "logical_error" {
            // a known class: count without the cost of shrinking
            *sigs.entry(pre).or_default() += 1;
            write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov);
            continue;
        }
        let shrunk = if first.sig == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        let mut r = render(&shrunk);
        let mut f = check(&ch, &r, &mut scratch).err();
        if f.as_ref().map(|f| f.sig) != Some(first.sig) {
            r = render(&orig);
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = check(&ch, &r, &mut scratch).err().map(|g| g.signature());
        if again.as_deref() != Some(f.signature().as_str()) {
            *sigs.entry(format!("flaky_{}", f.sig)).or_default() += 1;
            write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov);
            continue;
        }
        let count = sigs.entry(f.signature()).or_default();
        *count += 1;
        if *count <= 3 {
            write_finding(out, *count, &f, &r, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        }
        write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov);
    }
    cov = ch.feature_coverage();
    write_stats(out, cases, failures, &st.borrow(), &sigs, t0, &cov);
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).unwrap();
    let cf: CaseFile = serde_json::from_str(&text).unwrap();
    let ch = Ch::from_env(1);
    init(&ch);
    for attempt in 0..3 {
        let mut st = Stats::default();
        match check(&ch, &cf.case, &mut st) {
            Err(f) if f.signature() == cf.signature => {
                println!("reproduced {} (attempt {}):\n{}", f.signature(), attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.signature(), f.msg),
            Ok(()) => println!("passed: {st:?}"),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen::gen_case(&mut g);
        println!("{}\n", sql_script(&render(&c), None));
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
        _ => {
            eprintln!("usage: p01_tlp search <seed> <secs> <out> | repro <case.json> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}
