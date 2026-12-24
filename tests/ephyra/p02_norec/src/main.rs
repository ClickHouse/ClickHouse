//! p02_norec: NoREC (Rigger & Su, FSE 2020) for ClickHouse MergeTree filtering.
//!
//!   p02_norec search <seed> <seconds> <out>   search; findings in <out>/findings/<sig>/<n>/
//!   p02_norec sample <seed> <n>               print generated cases as SQL
//!   p02_norec repro <case.json>               rerun a finding on a fresh table (exit 1 = reproduces)
//!
//! Property: for a table T, predicate p, `SELECT count() FROM T WHERE p` equals
//! `SELECT sum(if(p, 1, 0)) FROM T` (and the same for row hashes, LIMIT, GROUP BY, PREWHERE).
mod gen;

use chdriver::{Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::Case;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct Fail {
    pub sig: String,
    pub msg: String,
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    checks: u64,
    queries: u64,
    both_ok: u64,
    /// optimized result has rows (count > 0) vs nothing
    sel_nonzero: u64,
    sel_zero: u64,
    /// both queries error: not compared (classes)
    both_err: BTreeMap<String, u64>,
    /// one side errors, the other does not (classes): examples saved in <out>/errmismatch/
    err_mismatch: BTreeMap<String, u64>,
    /// result differences of known, triaged bugs (not reported again)
    masked: BTreeMap<String, u64>,
    /// setup statement failed: case skipped (classes)
    setup_err: BTreeMap<String, u64>,
    /// generator-side feature counters
    features: BTreeMap<String, u64>,
    ms_setup: u64,
    ms_queries: u64,
}

fn bump(m: &mut BTreeMap<String, u64>, k: impl Into<String>) {
    *m.entry(k.into()).or_default() += 1;
}

/// toggles tried, in order, to name the optimization a wrong result depends on
const LOCALIZE: &[(&str, &str, &str)] = &[
    ("qcc", "use_query_condition_cache", "0"),
    ("skip_index", "use_skip_indexes", "0"),
    ("skip_index_on_read", "use_skip_indexes_on_data_read", "0"),
    ("text_direct_read", "query_plan_direct_read_from_text_index", "0"),
    ("primary_key", "use_primary_key", "0"),
    ("partition_pruning", "use_partition_pruning", "0"),
    ("partition_minmax_pk", "use_partition_minmax_for_primary_key_pruning", "0"),
    ("lightweight_pk", "use_lightweight_primary_key_index_analysis", "0"),
    ("prewhere", "optimize_move_to_prewhere", "0"),
    ("plan_prewhere", "query_plan_optimize_prewhere", "0"),
    ("implicit_projection", "optimize_use_implicit_projections", "0"),
    ("trivial_count", "optimize_trivial_count_query", "0"),
    ("text_count", "query_plan_optimize_count_from_text_index", "0"),
    ("filter_push_down", "query_plan_filter_push_down", "0"),
    ("common_expr", "optimize_extract_common_expressions", "0"),
    ("and_chain", "optimize_and_compare_chain", "0"),
    ("multi_prewhere_steps", "enable_multiple_prewhere_read_steps", "0"),
    ("cnf", "convert_query_to_cnf", "0"),
    ("old_analyzer", "enable_analyzer", "0"),
    ("new_analyzer", "enable_analyzer", "1"),
];

fn err_class(e: &ChErr) -> String {
    match e {
        ChErr::Server { code, msg } => format!("{code}_{}", chdriver::msg_words(msg)),
        ChErr::Transport(m) => format!("transport_{}", chdriver::msg_words(m)),
    }
}

struct Ctx<'a> {
    ch: &'a Ch,
    st: &'a mut Stats,
    out: Option<&'a str>,
}

impl Ctx<'_> {
    fn q(&mut self, sql: &str) -> Result<String, Fail> {
        self.st.queries += 1;
        match self.ch.q(sql) {
            Ok(s) => Ok(s),
            Err(e) => {
                if let Some(sig) = self.ch.bug_signature(&e) {
                    let tail = if sig == "crash" { self.ch.server_log_tail(10) } else { String::new() };
                    self.ch.ensure_up();
                    return Err(Fail { sig, msg: format!("{sql}\n  -> {}\n{tail}", e.msg()) });
                }
                if matches!(e, ChErr::Transport(_)) {
                    self.ch.ensure_up();
                }
                Err(Fail { sig: String::new(), msg: format!("{}\u{1}{}", err_class(&e), e.msg()) })
            }
        }
    }
}

/// an ordinary error (empty sig) -> its class; a bug -> propagate
fn ordinary(r: Result<String, Fail>) -> Result<Result<String, String>, Fail> {
    match r {
        Ok(s) => Ok(Ok(s)),
        Err(f) if f.sig.is_empty() => Ok(Err(f.msg)),
        Err(f) => Err(f),
    }
}

fn with_setting(base: &[(String, String)], k: &str, v: &str) -> Vec<(String, String)> {
    let mut s: Vec<(String, String)> = base.iter().filter(|(x, _)| x != k).cloned().collect();
    s.push((k.into(), v.into()));
    s
}

fn shape_name(s: gen::Shape) -> &'static str {
    match s {
        gen::Shape::Count => "count",
        gen::Shape::Hash => "hash",
        gen::Shape::Limit(_) => "limit",
        gen::Shape::GroupBy => "groupby",
    }
}

fn check_one(cx: &mut Ctx, c: &Case, k: &gen::Check, round: u32) -> Result<(), Fail> {
    compare(cx, c, k, round, &c.settings, k.twice, "norec")?;
    if let Some(i) = k.second {
        // the same check again with one semantics-relevant setting changed (both sides): the query condition
        // cache and other caches filled by the first run must not leak into it
        let (key, val) = gen::SECOND[i as usize % gen::SECOND.len()];
        let s2 = with_setting(&c.settings, key, val);
        compare(cx, c, k, round, &s2, false, "norec2")?;
    }
    Ok(())
}

fn compare(cx: &mut Ctx, c: &Case, k: &gen::Check, round: u32, settings: &[(String, String)], twice: bool, oracle: &str) -> Result<(), Fail> {
    let tcp = cx.ch.tcp_port();
    let set = gen::settings_sql(settings);
    let (opt, refq) = gen::render_check(k, &c.table, tcp, &set);
    let opt = format!("/*opt*/ {opt}");
    let refq = format!("/*ref*/ {refq}");
    cx.st.checks += 1;
    let o1 = ordinary(cx.q(&opt))?;
    let o2 = if twice { Some(ordinary(cx.q(&opt))?) } else { None };
    let r = ordinary(cx.q(&refq))?;
    let r = match (&o1, r) {
        (Err(a), Err(_)) => {
            bump(&mut cx.st.both_err, a.split('\u{1}').next().unwrap_or(""));
            return Ok(());
        }
        (Ok(_), Ok(r)) => r,
        (o, r) => {
            let (side, e) = match (o, &r) {
                (Err(e), _) => ("opt", e.clone()),
                (_, Err(e)) => ("ref", e.clone()),
                _ => unreachable!(),
            };
            let class = format!("{side}_{}", e.split('\u{1}').next().unwrap_or(""));
            if let Some(out) = cx.out {
                let p = format!("{out}/errmismatch/{class}.sql");
                if !std::path::Path::new(&p).exists() {
                    let _ = std::fs::create_dir_all(format!("{out}/errmismatch"));
                    let _ = std::fs::write(&p, format!("{}\n-- round {round}\n{opt};\n{refq};\n-- {}\n", script_setup(c, round), e.replace('\u{1}', " | ")));
                }
            }
            // codes that mean a broken plan (missing column), not a user error: a finding when the other side works
            let code = e.split('_').next().unwrap_or("");
            let mut leaves = vec![];
            k.pred.leaves(&mut leaves);
            if side == "ref" && code == "8" && k.from == gen::From::Remote && leaves.iter().any(|l| matches!(l, gen::Leaf::IntBetween(..))) {
                // known (triaged): constant-folded BETWEEN inside an aggregate over remote() -> THERE_IS_NO_COLUMN
                bump(&mut cx.st.masked, "remote_between_header");
                return Ok(());
            }
            if matches!(code, "8" | "10" | "47") {
                return Err(Fail {
                    sig: format!("errdiff__{side}_{code}"),
                    // (oracle: errdiff, from the {oracle} run)
                    msg: format!("round {round}: only the {side} query fails\n  optimized: {opt}\n  reference: {refq}\n  error: {}", e.replace('\u{1}', " | ")),
                });
            }
            bump(&mut cx.st.err_mismatch, class);
            return Ok(());
        }
    };
    let o1 = o1.unwrap();
    cx.st.both_ok += 1;
    if o1.trim() == "0" || o1.trim().is_empty() || o1.starts_with("0\t") {
        cx.st.sel_zero += 1;
    } else {
        cx.st.sel_nonzero += 1;
    }
    let bad1 = o1 != r;
    let bad2 = matches!(&o2, Some(Ok(x)) if *x != r);
    if !bad1 && !bad2 {
        return Ok(());
    }
    // known (triaged) bug, excluded narrowly: through merge(), hasToken-family functions lose the tokenizer of
    // the text index of their argument (splitByNonAlpha instead) outside the pushed-down filter
    let mut leaves = vec![];
    k.pred.leaves(&mut leaves);
    if let Some(p) = &k.pre {
        p.leaves(&mut leaves);
    }
    if k.from == gen::From::Merge && leaves.iter().any(|l| matches!(l, gen::Leaf::Token(..) | gen::Leaf::Text(..))) {
        bump(&mut cx.st.masked, "merge_text_index_tokenizer");
        return Ok(());
    }
    // localize: which single optimization toggle makes the optimized query agree
    let mut tag = "none".to_string();
    for (name, key, val) in LOCALIZE {
        let s = with_setting(settings, key, val);
        let (o, _) = gen::render_check(k, &c.table, tcp, &gen::settings_sql(&s));
        if let Ok(Ok(x)) = ordinary(cx.q(&format!("/*loc*/ {o}"))) {
            if x == r {
                tag = name.to_string();
                break;
            }
        }
    }
    if tag == "cnf" && (opt.contains("f ") || opt.contains("toFloat64") || opt.contains("isNaN")) {
        // known (triaged): convert_query_to_cnf pushes NOT into a Float64 comparison (NOT (f >= c) -> f < c), wrong for NaN
        bump(&mut cx.st.masked, "cnf_not_float_nan");
        return Ok(());
    }
    Err(Fail {
        sig: format!("{oracle}__{tag}"),
        msg: format!(
            "round {round}, shape {}, {}\n  optimized: {opt}\n  -> {:?}{}\n  reference: {refq}\n  -> {:?}",
            shape_name(k.shape),
            if bad1 { "first run differs" } else { "only the repeated run differs" },
            o1.trim(),
            match &o2 {
                Some(Ok(x)) => format!(" (repeated run: {:?})", x.trim()),
                _ => String::new(),
            },
            r.trim()
        ),
    })
}

fn count_features(c: &Case, st: &mut Stats) {
    let f = &mut st.features;
    for ix in &c.table.indexes {
        bump(f, format!("index_{:?}", ix.kind));
    }
    bump(f, format!("partition_{:?}", c.table.partition));
    bump(f, format!("keys_{}", c.table.order_by.len()));
    bump(f, format!("gran_{}", c.table.gran));
    if c.table.stats {
        bump(f, "column_statistics");
    }
    for (bit, name) in [(1u8, "sparse"), (2, "auto_minmax"), (4, "adaptive_granularity"), (8, "delete_as_update")] {
        if c.table.extra & bit != 0 {
            bump(f, format!("table_{name}"));
        }
    }
    for op in c.ops1.iter().chain(c.ops2.iter()) {
        let n = format!("{op:?}");
        bump(f, format!("op_{}", n.split(|ch: char| !ch.is_alphanumeric()).next().unwrap_or("")));
    }
    if !c.ops2.is_empty() {
        bump(f, "two_rounds");
    }
    for (k, _) in &c.settings {
        bump(f, format!("set_{k}"));
    }
    for k in &c.checks {
        bump(f, format!("from_{:?}", k.from));
        bump(f, format!("shape_{}", shape_name(k.shape)));
        if k.pre.is_some() {
            bump(f, "prewhere");
        }
        if k.fin && c.table.engine == 1 && k.from == gen::From::T {
            bump(f, "final");
        }
        if let Some(i) = k.second {
            bump(f, format!("second_{}", gen::SECOND[i as usize % gen::SECOND.len()].0));
        }
        let mut ls = vec![];
        k.pred.leaves(&mut ls);
        for l in ls {
            bump(f, format!("leaf_{}", l.kind()));
        }
    }
}

pub fn run_case(ch: &Ch, c: &Case, st: &mut Stats, out: Option<&str>) -> Result<(), Fail> {
    count_features(c, st);
    let t = Instant::now();
    let mut cx = Ctx { ch, st, out };
    let (s1, s2) = gen::render_setup(c);
    for s in &s1 {
        if let Err(e) = ordinary(cx.q(s))? {
            bump(&mut cx.st.setup_err, e.split('\u{1}').next().unwrap_or("").to_string());
            if std::env::var("P02_SHOW_SETUP").is_ok() {
                eprintln!("SETUP ERR {s}\n  {}", e.replace('\u{1}', " | ").lines().next().unwrap_or(""));
            }
            return Ok(());
        }
    }
    cx.st.ms_setup += t.elapsed().as_millis() as u64;
    let t = Instant::now();
    for k in &c.checks {
        check_one(&mut cx, c, k, 1)?;
    }
    if !s2.is_empty() {
        for s in &s2 {
            if let Err(e) = ordinary(cx.q(s))? {
                bump(&mut cx.st.setup_err, format!("ops2_{}", e.split('\u{1}').next().unwrap_or("")));
                return Ok(());
            }
        }
        for k in &c.checks {
            check_one(&mut cx, c, k, 2)?;
        }
    }
    cx.st.ms_queries += t.elapsed().as_millis() as u64;
    Ok(())
}

fn script_setup(c: &Case, upto_round: u32) -> String {
    let (s1, s2) = gen::render_setup(c);
    let mut s = String::new();
    for x in &s1 {
        s.push_str(x);
        s.push_str(";\n");
    }
    if upto_round >= 2 {
        s.push_str("-- second phase\n");
        for x in &s2 {
            s.push_str(x);
            s.push_str(";\n");
        }
    }
    s
}

fn sql_script(c: &Case, tcp: u32) -> String {
    let (s1, s2) = gen::render_setup(c);
    let set = gen::settings_sql(&c.settings);
    let mut s = String::from("-- setup\n");
    for x in &s1 {
        s.push_str(x);
        s.push_str(";\n");
    }
    let checks = |s: &mut String| {
        for k in &c.checks {
            let (o, r) = gen::render_check(k, &c.table, tcp, &set);
            s.push_str(&format!("-- optimized{}:\n{o};\n", if k.twice { " (run twice)" } else { "" }));
            if k.twice {
                s.push_str(&format!("{o};\n"));
            }
            s.push_str(&format!("-- reference:\n{r};\n"));
            if let Some(i) = k.second {
                let (key, val) = gen::SECOND[i as usize % gen::SECOND.len()];
                let s2 = gen::settings_sql(&with_setting(&c.settings, key, val));
                let (o, r) = gen::render_check(k, &c.table, tcp, &s2);
                s.push_str(&format!("-- optimized, second run with {key} = {val}:\n{o};\n-- reference, second run:\n{r};\n"));
            }
        }
    };
    checks(&mut s);
    if !s2.is_empty() {
        s.push_str("-- second phase\n");
        for x in &s2 {
            s.push_str(x);
            s.push_str(";\n");
        }
        checks(&mut s);
    }
    s
}

fn property(ch: &Ch, c: &Case, st: &mut Stats, out: Option<&str>) {
    if let Err(f) = run_case(ch, c, st, out) {
        ephyra::signature(f.sig.clone());
        panic!("SIG:{}|{}", f.sig, f.msg);
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen::gen_case(g)).with_shrink(gen::shrink_case)
}

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Case,
}

fn write_finding(out: &str, n: u64, f: &Fail, c: &Case, tcp: u32, seed: &str) {
    let dir = format!("{out}/findings/{}/{n}", f.sig);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), format!("signature: {}\nseed: {seed}\n\n{}\n", f.sig, f.msg)).unwrap();
    let cf = CaseFile { signature: f.sig.clone(), case: c.clone() };
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
    std::fs::write(format!("{dir}/case.sql"), sql_script(c, tcp)).unwrap();
}

fn write_stats(out: &str, cases: u64, failures: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, extra: Option<&serde_json::Value>) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("failures".into(), failures.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    if let Some(x) = extra {
        m.insert("server_side".into(), x.clone());
    }
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

/// how often the optimized queries actually pruned, from the server's query_log
fn server_side(ch: &Ch, since: u64) -> serde_json::Value {
    let _ = ch.q("SYSTEM FLUSH LOGS query_log");
    let sql = format!(
        "SELECT count() AS opt_queries, \
         countIf(ProfileEvents['SelectedMarks'] < ProfileEvents['SelectedMarksTotal']) AS pruned_marks, \
         countIf(ProfileEvents['SelectedParts'] < ProfileEvents['SelectedPartsTotal']) AS pruned_parts, \
         countIf(ProfileEvents['QueryConditionCacheHits'] > 0) AS qcc_hits, \
         countIf(ProfileEvents['RowsReadByPrewhereReaders'] > 0) AS prewhere_used \
         FROM system.query_log WHERE type = 'QueryFinish' AND event_time >= {since} AND query LIKE '/*opt*/%' FORMAT JSONEachRow"
    );
    let mut v: serde_json::Value = ch.q(&sql).ok().and_then(|s| serde_json::from_str(s.trim()).ok()).unwrap_or(serde_json::Value::Null);
    if let Some(m) = v.as_object_mut() {
        m.insert("feature_coverage".into(), ch.feature_coverage());
    }
    v
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(2));
    ch.ensure_up();
    let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_secs();
    let tcp = ch.tcp_port();
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut failures = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_stats = Instant::now();
    let mut round = 0u64;
    let out_s = out.to_string();
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("norec");
        config.shrink.timeout_ms = Some(120_000);
        config.shrink.max_steps = 600;
        let (ch2, st2, o2) = (ch.clone(), st.clone(), out_s.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| {
            property(&ch2, &c, &mut st2.borrow_mut(), Some(&o2));
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last_stats.elapsed() > Duration::from_secs(5) {
                write_stats(out, cases, failures, &st.borrow(), &sigs, t0, None);
                last_stats = Instant::now();
            }
            if tested.failed() {
                failed = true;
                break;
            }
        }
        if !failed {
            continue;
        }
        failures += 1;
        let orig = run.failure().cloned().unwrap();
        let mut scratch = Stats::default();
        let first = run_case(&ch, &orig, &mut scratch, None).err();
        let Some(first) = first else {
            bump(&mut sigs, "flaky");
            continue;
        };
        if sigs.get(&first.sig).copied().unwrap_or(0) >= 3 {
            bump(&mut sigs, first.sig.clone());
            continue;
        }
        let ts = Instant::now();
        let shrunk = if first.sig == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        eprintln!("shrunk {} in {:?}", first.sig, ts.elapsed());
        let mut c = shrunk;
        let mut f = run_case(&ch, &c, &mut scratch, None).err();
        if f.as_ref().map(|f| f.sig.clone()) != Some(first.sig.clone()) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = run_case(&ch, &c, &mut scratch, None).err().map(|g| g.sig);
        if again.as_deref() != Some(f.sig.as_str()) {
            bump(&mut sigs, format!("flaky_{}", f.sig));
            continue;
        }
        let count = sigs.entry(f.sig.clone()).or_default();
        *count += 1;
        if *count <= 3 {
            write_finding(out, *count, &f, &c, tcp, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        }
        write_stats(out, cases, failures, &st.borrow(), &sigs, t0, None);
    }
    let extra = server_side(&ch, since);
    write_stats(out, cases, failures, &st.borrow(), &sigs, t0, Some(&extra));
}

fn repro(path: &str) -> i32 {
    let Ok(text) = std::fs::read_to_string(path) else { return 2 };
    let Ok(cf) = serde_json::from_str::<CaseFile>(&text) else { return 2 };
    let ch = Ch::from_env(2);
    ch.ensure_up();
    for attempt in 0..3 {
        let mut st = Stats::default();
        match run_case(&ch, &cf.case, &mut st, None) {
            Err(f) if f.sig == cf.signature => {
                println!("reproduced {} (attempt {}): {}", f.sig, attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.sig, f.msg),
            Ok(()) => println!("passed: setup_err {:?} both_err {:?} err_mismatch {:?}", st.setup_err, st.both_err, st.err_mismatch),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen::gen_case(&mut g);
        println!("{}\n", sql_script(&c, 19102));
    }
}

/// run n generated cases without the ephyra runner and print the stats (generator health check)
fn dry(seed: u64, n: u64) {
    let ch = Ch::from_env(2);
    ch.ensure_up();
    let mut st = Stats::default();
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen::gen_case(&mut g);
        if let Err(f) = run_case(&ch, &c, &mut st, None) {
            println!("FAIL {} {}\n{}", f.sig, f.msg, sql_script(&c, 19102));
        }
    }
    println!("{}", serde_json::to_string_pretty(&st).unwrap());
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
        Some("dry") => dry(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p02_norec search <seed> <secs> <out> | repro <case.json> | sample <seed> <n> | dry <seed> <n>");
            std::process::exit(2);
        }
    }
}
