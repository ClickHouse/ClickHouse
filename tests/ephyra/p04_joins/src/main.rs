//! p04_joins: JOIN differential (join_algorithm and JOIN planner toggles) + nested-loop reference model +
//! crash/LOGICAL_ERROR oracle for ClickHouse.
//!
//!   p04_joins search <seed> <seconds> <out>
//!   p04_joins sample <seed> <n>
//!   p04_joins repro <case.sql>     (exit 1 = reproduces a difference/bug, 0 = not)
mod gen;
mod model;

use chdriver::{Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::*;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Fail {
    pub sig: &'static str,
    pub tag: String,
    pub msg: String,
}

impl Fail {
    fn signature(&self) -> String {
        if self.tag.is_empty() {
            self.sig.to_string()
        } else {
            format!("{}__{}", self.sig, self.tag)
        }
    }
}

#[derive(Default)]
pub struct Stats {
    pub c: BTreeMap<String, u64>,
}

impl Stats {
    fn inc(&mut self, k: impl Into<String>) {
        *self.c.entry(k.into()).or_default() += 1;
    }
}

/// error code name from a ClickHouse exception text: the last `(UPPER_CASE)` token
pub fn code_name(msg: &str) -> String {
    let mut best = String::from("UNKNOWN");
    let b = msg.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'(' {
            let mut j = i + 1;
            while j < b.len() && (b[j].is_ascii_uppercase() || b[j] == b'_' || b[j].is_ascii_digit()) {
                j += 1;
            }
            if j < b.len() && b[j] == b')' && j > i + 3 && b[i + 1].is_ascii_uppercase() {
                best = msg[i + 1..j].to_string();
            }
        }
        i += 1;
    }
    best
}

/// variant-only errors that are documented limits of an algorithm or of the configured memory/size limits
const MASKED_VARIANT_ERRORS: &[&str] = &[
    "NOT_IMPLEMENTED",
    "MEMORY_LIMIT_EXCEEDED",
    "TIMEOUT_EXCEEDED",
    "SET_SIZE_LIMIT_EXCEEDED",
    "LIMIT_EXCEEDED",
    "INVALID_JOIN_ON_EXPRESSION",
    "TYPE_MISMATCH",
];

struct Ctx {
    ch: Ch,
    db: String,
}

impl Ctx {
    fn exec(&self, sql: &str) -> Result<String, ChErr> {
        self.ch.q_with(sql, &[("database", &self.db), ("allow_suspicious_low_cardinality_types", "1")])
    }
    fn bug(&self, e: &ChErr, what: &str) -> Option<Fail> {
        let s = self.ch.bug_signature(e)?;
        let tail = if s == "crash" { self.ch.server_log_tail(20) } else { String::new() };
        if s == "crash" {
            self.ch.ensure_up();
        }
        let (sig, tag) = if s == "crash" {
            ("crash", String::new())
        } else if s == "hang" {
            ("hang", String::new())
        } else {
            ("logical_error", s.trim_start_matches("logical_error__").to_string())
        };
        Some(Fail { sig, tag, msg: format!("{what}: {}\n{tail}", e.msg()) })
    }
}

fn count_constructs(c: &Case, st: &mut Stats) {
    for (i, j) in c.q.joins.iter().enumerate() {
        st.inc(format!("cover.join{i}.{:?}_{:?}", j.strict, j.kind));
        match &j.cond {
            Cond::None => st.inc("cover.cond.none"),
            Cond::Using(_) => st.inc("cover.cond.using"),
            Cond::On(d) => {
                st.inc("cover.cond.on");
                if d.len() > 1 {
                    st.inc("cover.cond.or");
                }
                for a in d.iter().flatten() {
                    match a {
                        Atom::Eq(l, r) => {
                            st.inc("cover.atom.eq");
                            if l.fx != Fx::None || r.fx != Fx::None {
                                st.inc("cover.atom.eq_fx");
                            }
                        }
                        Atom::NotDistinct(..) => st.inc("cover.atom.not_distinct"),
                        Atom::Cmp(..) => st.inc("cover.atom.cmp"),
                        Atom::Filt(..) => st.inc("cover.atom.filter"),
                    }
                }
                if d.iter().all(|conj| conj.iter().all(|a| !matches!(a, Atom::Eq(..) | Atom::NotDistinct(..)))) {
                    st.inc("cover.cond.no_equality");
                }
            }
        }
    }
    if c.q.wh.is_some() {
        st.inc("cover.where");
    }
    st.inc(format!("cover.agg.{}", c.agg));
    if c.limit.is_some() {
        st.inc("cover.limit");
    }
    if c.sel != u64::MAX {
        st.inc("cover.sel_subset");
    }
    if c.variant.join_engine {
        st.inc("cover.join_engine");
    }
    if c.dist {
        st.inc("cover.dist");
    }
    if let Some(v) = &c.view {
        let name = format!("{v:?}");
        st.inc(format!("cover.view.{}", name.split(|ch: char| !ch.is_alphanumeric()).next().unwrap_or("")));
    }
    if c.join_use_nulls {
        st.inc("cover.join_use_nulls");
    }
    for t in &c.tables {
        if t.bulk.is_some() {
            st.inc("cover.bulk");
        }
        st.inc(format!("cover.engine.{:?}", t.engine));
        for ty in &t.tys {
            if ty.lc {
                st.inc("cover.type.lc");
            }
            if ty.nullable {
                st.inc("cover.type.nullable");
            }
            if ty.base == Base::Fixed2 {
                st.inc("cover.type.fixed");
            }
        }
        if t.tys[0].base != c.tables[0].tys[0].base {
            st.inc("cover.type.key_mismatch");
        }
    }
    st.inc(format!("cover.algo.{}", c.variant.algo.as_ref().map_or("none", |a| a.name.as_str())));
    for (k, _) in &c.variant.toggles {
        st.inc(format!("cover.toggle.{k}"));
    }
}

struct Res {
    header: Vec<String>,
    rows: Vec<String>,
}

fn parse(s: &str) -> Res {
    let mut lines: Vec<String> = s.lines().map(|l| l.to_string()).collect();
    let header: Vec<String> = lines.drain(..lines.len().min(2)).collect();
    lines.sort();
    Res { header, rows: lines }
}

fn show(r: &Result<String, ChErr>) -> String {
    match r {
        Ok(s) => {
            let n = s.lines().count();
            let head: Vec<&str> = s.lines().take(25).collect();
            format!("{} lines:\n{}", n, head.join("\n"))
        }
        Err(e) => format!("ERROR {}", e.msg().lines().next().unwrap_or("")),
    }
}

fn diff_rows(a: &[String], b: &[String]) -> String {
    let mut only_a = vec![];
    let mut only_b = vec![];
    let (mut i, mut j) = (0, 0);
    while i < a.len() || j < b.len() {
        if j >= b.len() || (i < a.len() && a[i] < b[j]) {
            only_a.push(a[i].clone());
            i += 1;
        } else if i >= a.len() || b[j] < a[i] {
            only_b.push(b[j].clone());
            j += 1;
        } else {
            i += 1;
            j += 1;
        }
    }
    only_a.truncate(15);
    only_b.truncate(15);
    format!("rows {} vs {}; only in first: {:?}; only in second: {:?}", a.len(), b.len(), only_a, only_b)
}

fn check(cx: &Ctx, c: &Case, st: &mut Stats) -> Result<(), Fail> {
    for s in render_setup_case(c) {
        if let Err(e) = cx.exec(&s) {
            if let Some(f) = cx.bug(&e, "setup") {
                return Err(f);
            }
            return Err(Fail { sig: "harness_setup", tag: code_name(e.msg()), msg: format!("{s}: {}", e.msg()) });
        }
    }
    count_constructs(c, st);
    let bq = render_query(c, &base_settings(c), false);
    let vq = render_query(c, &variant_settings(c), true);
    let a = cx.exec(&bq);
    if let Err(e) = &a {
        if let Some(f) = cx.bug(e, "base query") {
            return Err(f);
        }
    }
    let b = cx.exec(&vq);
    if let Err(e) = &b {
        if let Some(f) = cx.bug(e, "variant query") {
            return Err(f);
        }
    }
    let ctx = || format!("base: {bq}\n  -> {}\nvariant: {vq}\n  -> {}", show(&a), show(&b));
    let (a, b) = match (&a, &b) {
        (Err(e), Err(_)) => {
            st.inc("both_err");
            st.inc(format!("both_err.{}", code_name(e.msg())));
            if std::env::var("P04_SHOW_ERR").is_ok_and(|p| e.msg().contains(&p)) {
                eprintln!("ERR {}\n  {bq}\n", e.msg().lines().next().unwrap_or(""));
            }
            return Ok(());
        }
        (Ok(_), Err(e)) => {
            let code = code_name(e.msg());
            if MASKED_VARIANT_ERRORS.contains(&code.as_str()) {
                st.inc(format!("mask.variant_err.{code}"));
                st.inc(format!("mask.variant_err.{code}.{}", variant_tag(c)));
                return Ok(());
            }
            return Err(Fail { sig: "errdiff_variant", tag: code, msg: ctx() });
        }
        (Err(e), Ok(_)) => {
            let code = code_name(e.msg());
            if code == "NOT_IMPLEMENTED" && !c.dist {
                // the default algorithms do not support the JOIN, the variant's do (e.g. ASOF without an
                // equality key: full_sorting_merge only)
                st.inc("mask.base_err.NOT_IMPLEMENTED");
                return Ok(());
            }
            return Err(Fail { sig: "errdiff_base", tag: code, msg: ctx() });
        }
        (Ok(a), Ok(b)) => (parse(a), parse(b)),
    };
    st.inc("both_ok");
    if projection(c).is_none() {
        st.inc("mask.nondeterministic_projection");
        return Ok(());
    }
    if a.header != b.header {
        let using = c.q.joins.iter().any(|j| matches!(j.cond, Cond::Using(_)));
        let merge = c.variant.algo.as_ref().is_some_and(|x| x.name.contains("full_sorting_merge"));
        if using && merge {
            // documented: listing full_sorting_merge makes join-key type inference stricter and can change
            // the result types of USING columns (join_algorithm docs)
            st.inc("mask.using_types_full_sorting_merge");
            return Ok(());
        }
        return Err(Fail { sig: "diff_schema", tag: variant_tag(c), msg: format!("header {:?} vs {:?}\n{}", a.header, b.header, ctx()) });
    }
    if a.rows != b.rows {
        return Err(Fail { sig: "diff_rows", tag: variant_tag(c), msg: format!("{}\n{}", diff_rows(&a.rows, &b.rows), ctx()) });
    }
    if let Some(spec) = model::any_spec(c) {
        st.inc("anycheck.checked");
        let full = Case { full_proj: true, agg: 0, limit: None, sel: u64::MAX, ..c.clone() };
        for (name, q) in [("base", render_query(&full, &base_settings(c), false)), ("variant", render_query(&full, &variant_settings(c), true))] {
            match cx.exec(&q) {
                Ok(out) => {
                    let r = parse(&out);
                    if let Some(v) = model::any_violation(&spec, &r.rows) {
                        return Err(Fail { sig: "any_pick", tag: format!("{}_{}", name, if name == "base" { "default".to_string() } else { variant_tag(c) }), msg: format!("{v}\n{name}: {q}") });
                    }
                }
                Err(e) => {
                    if let Some(f) = cx.bug(&e, "full-projection query") {
                        return Err(f);
                    }
                    st.inc(format!("anycheck.err.{}", code_name(e.msg())));
                }
            }
        }
    }
    match model::model(c) {
        None => st.inc("model.skip"),
        Some(m) => {
            st.inc("model.checked");
            if m != a.rows {
                let j = &c.q.joins[0];
                return Err(Fail {
                    sig: "model_rows",
                    tag: format!("{:?}_{:?}", j.strict, j.kind).to_lowercase(),
                    msg: format!("server vs model: {}\n{}", diff_rows(&a.rows, &m), ctx()),
                });
            }
        }
    }
    Ok(())
}

fn property(cx: &Ctx, c: &Case, st: &mut Stats) {
    if let Err(f) = check(cx, c, st) {
        match f.sig {
            "crash" => panic!("SIG:crash|{}", f.msg),
            "hang" => panic!("SIG:hang|{}", f.msg),
            "logical_error" => panic!("SIG:logical_error|{}", f.msg),
            "harness_setup" => panic!("SIG:harness_setup|{}", f.msg),
            "errdiff_variant" => panic!("SIG:errdiff_variant|{}", f.msg),
            "errdiff_base" => panic!("SIG:errdiff_base|{}", f.msg),
            "diff_schema" => panic!("SIG:diff_schema|{}", f.msg),
            "diff_rows" => panic!("SIG:diff_rows|{}", f.msg),
            "model_rows" => panic!("SIG:model_rows|{}", f.msg),
            "any_pick" => panic!("SIG:any_pick|{}", f.msg),
            _ => panic!("SIG:other|{}", f.msg),
        }
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g)).with_shrink(shrink_case)
}

fn sql_script(c: &Case) -> String {
    let mut s = String::from("SET allow_suspicious_low_cardinality_types = 1;\n");
    for x in render_setup_case(c) {
        s.push_str(&x);
        s.push_str(";\n");
    }
    s.push_str("-- BASE\n");
    s.push_str(&render_query(c, &base_settings(c), false));
    s.push_str(";\n-- VARIANT\n");
    s.push_str(&render_query(c, &variant_settings(c), true));
    s.push_str(";\n");
    s
}

fn write_finding(out: &str, n: u64, f: &Fail, c: &Case, seed: &str) {
    let dir = format!("{out}/findings/{}/{n}", f.signature());
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/case.sql"), sql_script(c)).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), format!("signature: {}\nseed: {seed}\n\n{}\n\ncase: {c:#?}\n", f.signature(), f.msg)).unwrap();
    if f.sig == "model_rows" {
        if let Some(m) = model::model(c) {
            std::fs::write(format!("{dir}/expected.tsv"), m.join("\n") + "\n").unwrap();
        }
    }
}

fn write_stats(out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: Option<&serde_json::Value>) {
    let el = t0.elapsed().as_secs_f64();
    let mut m = serde_json::Map::new();
    m.insert("cases".into(), cases.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("failures".into(), sigs.values().sum::<u64>().into());
    m.insert("counters".into(), serde_json::to_value(&st.c).unwrap());
    if let Some(c) = cov {
        m.insert("feature_coverage".into(), c.clone());
    }
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&serde_json::Value::Object(m)).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Ch::from_env(4);
    ch.ensure_up();
    let db = format!("p04_s{}", seed % 100000);
    gen::TCP_PORT.store(ch.tcp_port(), std::sync::atomic::Ordering::Relaxed);
    ch.q(&format!("CREATE DATABASE IF NOT EXISTS {db}")).unwrap();
    let cx = Rc::new(Ctx { ch, db });
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last = Instant::now();
    let mut round = 0u64;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("joindiff");
        config.shrink.timeout_ms = Some(60_000);
        let (cx2, st2) = (cx.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| {
            property(&cx2, &c, &mut st2.borrow_mut());
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last.elapsed() > Duration::from_secs(2) {
                write_stats(out, cases, &st.borrow(), &sigs, t0, None);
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
        let mut scratch = Stats::default();
        let Some(first) = check(&cx, &orig, &mut scratch).err() else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let pre = first.signature();
        if sigs.get(&pre).copied().unwrap_or(0) >= 3 {
            *sigs.entry(pre).or_default() += 1;
            continue;
        }
        let shrunk = if first.sig == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        let mut c = shrunk;
        let mut f = check(&cx, &c, &mut scratch).err();
        if f.as_ref().map(|f| f.sig) != Some(first.sig) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = check(&cx, &c, &mut scratch).err().map(|g| g.signature());
        if again.as_deref() != Some(f.signature().as_str()) {
            *sigs.entry(format!("flaky_{}", f.sig)).or_default() += 1;
            continue;
        }
        let n = sigs.entry(f.signature()).or_default();
        *n += 1;
        if *n <= 3 {
            write_finding(out, *n, &f, &c, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        }
        write_stats(out, cases, &st.borrow(), &sigs, t0, None);
    }
    let cov = cx.ch.feature_coverage();
    write_stats(out, cases, &st.borrow(), &sigs, t0, Some(&cov));
    println!("done: {cases} cases, failures {sigs:?}");
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).expect("read case.sql");
    let mut setup = vec![];
    let mut base = None;
    let mut variant = None;
    let mut section = 0;
    let mut cur = String::new();
    for line in text.lines() {
        if line.starts_with("-- BASE") {
            section = 1;
            continue;
        }
        if line.starts_with("-- VARIANT") {
            section = 2;
            continue;
        }
        if line.starts_with("--") {
            continue;
        }
        cur.push_str(line);
        cur.push('\n');
        if line.trim_end().ends_with(';') {
            let s = cur.trim().trim_end_matches(';').to_string();
            cur.clear();
            match section {
                0 => setup.push(s),
                1 => base = Some(s),
                _ => variant = Some(s),
            }
        }
    }
    let ch = Ch::from_env(4);
    ch.ensure_up();
    ch.q("CREATE DATABASE IF NOT EXISTS p04_repro").unwrap();
    let cx = Ctx { ch, db: "p04_repro".into() };
    for s in &setup {
        if s.starts_with("SET ") {
            continue;
        }
        if let Err(e) = cx.exec(s) {
            println!("setup error: {s}: {}", e.msg());
            return if cx.bug(&e, "setup").is_some() { 1 } else { 2 };
        }
    }
    let expected = std::path::Path::new(path).with_file_name("expected.tsv");
    let expected: Option<Vec<String>> = std::fs::read_to_string(expected).ok().map(|s| {
        let mut v: Vec<String> = s.lines().map(|l| l.to_string()).collect();
        v.sort();
        v
    });
    let mut rc = 0;
    let a = base.as_ref().map(|q| cx.exec(q));
    let b = variant.as_ref().map(|q| cx.exec(q));
    for (name, r) in [("base", &a), ("variant", &b)] {
        if let Some(Err(e)) = r {
            println!("{name}: ERROR {}", e.msg().lines().next().unwrap_or(""));
            if cx.bug(e, name).is_some() {
                rc = 1;
            }
        }
    }
    if let (Some(Ok(a)), Some(Ok(b))) = (&a, &b) {
        let (a, b) = (parse(a), parse(b));
        if a.header != b.header {
            println!("schema differs: {:?} vs {:?}", a.header, b.header);
            rc = 1;
        }
        if a.rows != b.rows {
            println!("base vs variant: {}", diff_rows(&a.rows, &b.rows));
            rc = 1;
        } else {
            println!("base and variant agree ({} rows)", a.rows.len());
        }
    } else if matches!((&a, &b), (Some(Ok(_)), Some(Err(_))) | (Some(Err(_)), Some(Ok(_)))) {
        rc = 1;
    }
    if let (Some(exp), Some(Ok(a))) = (&expected, &a) {
        let a = parse(a);
        if *exp != a.rows {
            println!("base vs model: {}", diff_rows(&a.rows, exp));
            rc = 1;
        } else {
            println!("base agrees with the model");
        }
    }
    rc
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        println!("-- case {i} valid={} model={}\n{}", valid(&c), model::model(&c).is_some(), sql_script(&c));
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
            eprintln!("usage: p04_joins search <seed> <secs> <out> | sample <seed> <n> | repro <case.sql>");
            std::process::exit(2);
        }
    }
}
