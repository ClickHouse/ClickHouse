//! p15_mv_dict: property-based tests of ClickHouse materialized views (incremental and refreshable) and
//! dictionaries, with Ephyra. Server number 15 (HTTP 18115, TCP 19115).
//!
//!   p15_mv_dict search <seed> <secs> <out>
//!   p15_mv_dict sample <seed> <n>
//!   p15_mv_dict repro <case.sql>     (exit 1 = still fails, 0 = does not)
//!
//! Properties and their sources of truth:
//! 1. `mv_incremental`: an incremental materialized view processes each inserted block, so the target of a
//!    non-aggregating view (filter, projection, `ARRAY JOIN`, `JOIN` with a static table) equals the view's `SELECT`
//!    over all inserted rows as a multiset, and an `AggregatingMergeTree`/`SummingMergeTree` target finalized with
//!    `-Merge` + `GROUP BY` or `FINAL` equals the plain aggregate over all inserted rows. Varied: number and size of
//!    inserts, block splitting (`max_insert_block_size`, `min_insert_block_size_rows`, `max_block_size`),
//!    `INSERT ... SELECT` vs `VALUES` vs async inserts, `parallel_view_processing`, chains (a view over a view's
//!    target), several views per source, `TO` vs inner tables, `MergeTree`/`ReplacingMergeTree`/`Null`/`Memory` sources,
//!    and retried inserts that must be deduplicated in the source and (with
//!    `deduplicate_blocks_in_dependent_materialized_views = 1`) in every view target.
//!    Sources: docs/reference/statements/create/view.mdx, docs/concepts/features/operations/insert/
//!    deduplicating-inserts-on-retries.mdx ("Enable both if you want full deduplication").
//! 2. `mv_refreshable`: after `SYSTEM REFRESH VIEW` + `SYSTEM WAIT VIEW`, a replace-mode view holds its `SELECT` over
//!    the source at that refresh, an `APPEND` view the union of the results of all refreshes, an `APPEND INCREMENTAL`
//!    view the union of the `SELECT` over the rows committed between refreshes; a `DEPENDS ON` view holds its `SELECT`
//!    over the dependency's contents. Source: docs/reference/statements/create/view.mdx (Refreshable Materialized View).
//! 3. `dict_*`: for a dictionary with a ClickHouse table source and each layout, `dictGet`, `dictGetOrDefault`,
//!    `dictGetOrNull`, `dictHas` and `dictGet` with a tuple of attributes equal a `LEFT JOIN` with the source table
//!    with the documented defaults (`DEFAULT` of the attribute, else the type default; NULL key gives NULL); for
//!    `range_hashed` the matching row is chosen in Rust by the documented `range_lookup_strategy` rules;
//!    `dictGetChildren`/`dictGetDescendants(.., 1)` equal the keys whose parent is the key. A `JOIN` with the
//!    dictionary (by name, `dictionary()`, `Dictionary` engine) with `join_algorithm = 'direct'` equals the hash join.
//!    After the source changes and `SYSTEM RELOAD DICTIONARY`, all of these follow the new source.
//!    Sources: docs/reference/functions/regular-functions/ext-dict-functions.mdx,
//!    docs/reference/statements/create/dictionary/{attributes,layouts/*}.mdx.
//! 4. Always: no `LOGICAL_ERROR`, no crash, no hang.
//!
//! Environment: `CH_SERVER` (server number, default 15), `EPHYRA_HOME`, `EPHYRA_SRV`, `CLICKHOUSE_BIN` (read by the
//! shared driver), `P15_DB` (database name, default `p15_mv_dict`). There is no cross-version property, so
//! `CLICKHOUSE_PREV_BIN` is not read.
mod dict;
mod gen;
mod mv;

use chdriver::{Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::*;
use serde::Serialize;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

pub const SERVER: u32 = 15;

/// database name: `P15_DB` (default `p15_mv_dict`)
pub fn db() -> &'static str {
    static D: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    D.get_or_init(|| std::env::var("P15_DB").unwrap_or_else(|_| "p15_mv_dict".into()))
}

#[derive(Default, Serialize, Debug)]
pub struct Stats {
    pub discards: BTreeMap<String, u64>,
    pub masked: BTreeMap<String, u64>,
    pub checks: BTreeMap<String, u64>,
    pub constructs: BTreeMap<String, u64>,
    pub skipped: BTreeMap<String, u64>,
}

impl Stats {
    pub fn inc(m: &mut BTreeMap<String, u64>, k: impl Into<String>) { *m.entry(k.into()).or_default() += 1; }
}

#[derive(Debug, Clone)]
pub struct Fail {
    pub sig: String,
    pub msg: String,
    pub script: String,
}

/// the case is not applicable (an unsupported combination): counted, not a failure
pub struct Discard;

pub enum Stop {
    Fail(Fail),
    Discard,
}

impl From<Fail> for Stop {
    fn from(f: Fail) -> Stop { Stop::Fail(f) }
}

pub struct Ctx<'a> {
    pub ch: &'a Ch,
    pub st: &'a mut Stats,
    pub log: Vec<String>,
    pub prop: &'static str,
    /// mask a difference that is only the sign of a zero field (cache layouts: an absent key that reuses the cell of
    /// a key with the value `-0.` returns `-0` instead of `0`; not observable with any other value)
    pub zero_sign_mask: bool,
}

/// errors that are resource limits rather than wrong behaviour
fn resource_error(e: &ChErr) -> bool {
    matches!(e.code(), Some(241) | Some(159) | Some(160) | Some(396) | Some(202))
}

impl Ctx<'_> {
    /// run one statement; a crash, hang or `LOGICAL_ERROR` is a failure, other errors are returned
    pub fn q(&mut self, sql: &str) -> Result<Result<String, ChErr>, Fail> {
        self.log.push(sql.to_string());
        let r = self.ch.q(sql);
        if let Err(e) = &r {
            if let Some(sig) = self.ch.bug_signature(e) {
                if sig == "crash" {
                    let tail = self.ch.server_log_tail(30);
                    self.ch.ensure_up();
                    return Err(self.fail(&format!("{}__crash", self.prop), &format!("{}\n{tail}", e.msg())));
                }
                return Err(self.fail(&format!("{}__{sig}", self.prop), e.msg()));
            }
        }
        Ok(r)
    }

    pub fn script(&self) -> String { self.log.iter().map(|s| format!("{s};\n")).collect() }

    pub fn fail(&self, sig: &str, msg: &str) -> Fail { Fail { sig: sig.to_string(), msg: msg.chars().take(4000).collect(), script: self.script() } }

    /// setup statement: an error makes the case not applicable (counted by `what` and the error words)
    pub fn setup(&mut self, sql: &str, what: &str) -> Result<String, Stop> {
        match self.q(sql)? {
            Ok(r) => Ok(r),
            Err(e) => {
                Stats::inc(&mut self.st.discards, format!("{what}__{}", chdriver::msg_words(e.msg())));
                Err(Stop::Discard)
            }
        }
    }

    /// a statement of the scenario that must succeed: an error is a failure `<prop>__error__<what>__<words>`
    pub fn must(&mut self, sql: &str, what: &str) -> Result<String, Stop> {
        match self.q(sql)? {
            Ok(r) => Ok(r),
            Err(e) if resource_error(&e) => {
                Stats::inc(&mut self.st.masked, format!("resource__{what}"));
                Err(Stop::Discard)
            }
            Err(e) => Err(Stop::Fail(self.fail(&format!("{}__error__{what}__{}", self.prop, chdriver::msg_words(e.msg())), e.msg()))),
        }
    }

    /// `got_sql` must return the same text as `exp_sql`
    pub fn check(&mut self, name: &str, exp_sql: &str, got_sql: &str) -> Result<(), Stop> {
        let exp = match self.q(exp_sql)? {
            Ok(r) => r,
            Err(e) => {
                Stats::inc(&mut self.st.skipped, format!("oracle__{name}__{}", chdriver::msg_words(e.msg())));
                return Ok(());
            }
        };
        self.check_text(name, &exp, exp_sql, got_sql)
    }

    pub fn check_text(&mut self, name: &str, exp: &str, exp_sql: &str, got_sql: &str) -> Result<(), Stop> {
        Stats::inc(&mut self.st.checks, name);
        let got = match self.q(got_sql)? {
            Ok(r) => r,
            Err(e) if resource_error(&e) => {
                Stats::inc(&mut self.st.masked, format!("resource__{name}"));
                return Ok(());
            }
            Err(e) => {
                let words = chdriver::msg_words(e.msg());
                return Err(Stop::Fail(self.fail(
                    &format!("{}__error__{name}__{words}", self.prop),
                    &format!("expected:\n{exp}\nerror: {}\nquery: {got_sql}", e.msg()),
                )));
            }
        };
        if got != exp && self.zero_sign_mask {
            let norm = |t: &str| -> String {
                t.lines().map(|l| l.split('\t').map(|x| if x == "-0" { "0" } else { x }).collect::<Vec<_>>().join("\t")).collect::<Vec<_>>().join("\n")
            };
            if norm(&got) == norm(exp) {
                Stats::inc(&mut self.st.masked, format!("cache_negative_zero_default__{name}"));
                return Ok(());
            }
        }
        if got != exp {
            let mut f = self.fail(
                &format!("{}__diff__{name}", self.prop),
                &format!("expected:\n{exp}\nactual:\n{got}\nexpected query: {exp_sql}\nactual query: {got_sql}"),
            );
            f.script.push_str(&format!("-- expected (from the query before the last one):\n{}", comment(exp)));
            f.script.push_str(&format!("-- actual:\n{}", comment(&got)));
            return Err(Stop::Fail(f));
        }
        Ok(())
    }
}

pub fn comment(s: &str) -> String { s.lines().map(|l| format!("--   {l}\n")).collect() }

pub fn run_case(ch: &Ch, c: &Case, st: &mut Stats) -> Result<(), Fail> {
    let zero_sign_mask = matches!(c, Case::Dict(d) if layout_cache(d.layout));
    let mut cx = Ctx { ch, st, log: Vec::new(), prop: c.prop(), zero_sign_mask };
    let r = match c {
        Case::Mv(m) => mv::run_mv(&mut cx, m),
        Case::Rmv(r) => mv::run_rmv(&mut cx, r),
        Case::Dict(d) => dict::run_dict(&mut cx, d),
    };
    // clean up: the next case starts from a fresh database anyway, but a long run must not grow
    let _ = ch.q(&format!("DROP DATABASE IF EXISTS {} SYNC", db()));
    match r {
        Ok(()) => Ok(()),
        Err(Stop::Discard) => Ok(()),
        Err(Stop::Fail(f)) => Err(f),
    }
}

// ---------------------------------------------------------------- property and search

thread_local! {
    /// while shrinking: the signature being shrunk; other failures count as passes so shrinking cannot drift
    static TARGET: RefCell<Option<String>> = const { RefCell::new(None) };
}

fn property(ch: &Ch, c: &Case, st: &mut Stats) {
    if let Err(f) = run_case(ch, c, st) {
        if TARGET.with(|t| t.borrow().as_ref().is_some_and(|s| *s != f.sig)) {
            return;
        }
        panic!("SIG:{}|{}", f.sig, f.msg);
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g)).with_shrink(|c: &Case, visit: &mut dyn FnMut(Case) -> std::ops::ControlFlow<()>| {
        for x in shrink_case(c) {
            visit(x)?;
        }
        std::ops::ControlFlow::Continue(())
    })
}

const CASE_TAG: &str = "-- p15-case: ";

fn write_finding(out: &str, f: &Fail, c: &Case, seed: &str) {
    let head = format!("-- signature: {}\n-- {seed}\n{CASE_TAG}{}\n", f.sig, serde_json::to_string(c).unwrap());
    chdriver::save_finding(std::path::Path::new(out), &f.sig, &format!("{head}{}", f.script), &f.msg);
}

fn write_stats(out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("discarded".into(), st.discards.values().sum::<u64>().into());
    m.insert("masked_total".into(), st.masked.values().sum::<u64>().into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn construct_stats(c: &Case, st: &mut Stats) {
    let k = &mut st.constructs;
    match c {
        Case::Mv(m) => {
            Stats::inc(k, format!("mv_src_engine_{}", m.src_engine));
            for d in &m.mvs {
                Stats::inc(k, format!("mv_kind_{}", d.kind.name()));
                Stats::inc(k, if d.to_table { "mv_to_table" } else { "mv_inner_table" });
            }
            if m.chain.is_some() { Stats::inc(k, "mv_chain"); }
            for i in &m.inserts {
                Stats::inc(k, format!("mv_insert_method_{}", i.method));
                if i.retry { Stats::inc(k, "mv_insert_retry"); }
                if i.parallel_view { Stats::inc(k, "mv_parallel_view"); }
                if i.max_insert_block_size.is_some() || i.max_block_size.is_some() { Stats::inc(k, "mv_small_blocks"); }
            }
        }
        Case::Rmv(r) => {
            Stats::inc(k, format!("rmv_mode_{}", r.mode));
            Stats::inc(k, format!("rmv_kind_{}", r.kind.name()));
            if r.dep.is_some() { Stats::inc(k, "rmv_depends_on"); }
            if r.empty { Stats::inc(k, "rmv_empty"); }
        }
        Case::Dict(d) => {
            Stats::inc(k, format!("dict_layout_{}", LAYOUTS[d.layout as usize]));
            for a in &d.attrs { Stats::inc(k, format!("dict_attr_{}", ATYPES[a.ty as usize])); }
            if d.hier { Stats::inc(k, "dict_hierarchical"); }
            if d.phase2.is_some() { Stats::inc(k, "dict_reload"); }
            if d.has_null_keys() { Stats::inc(k, "dict_null_keys"); }
        }
    }
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(SERVER));
    ch.ensure_up();
    if let Err(e) = ch.q("SELECT 1") {
        eprintln!("server does not answer: {}", e.msg());
        std::process::exit(2);
    }
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last = Instant::now();
    let mut round = 0u64;
    let nullcov = serde_json::Value::Null;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(left.min(Duration::from_secs(120))).no_regressions().name("p15_mv_dict");
        config.shrink.timeout_ms = Some(90_000);
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| property(&ch2, &c, &mut st2.borrow_mut()));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            construct_stats(&input.value, &mut st.borrow_mut());
            let tested = run.test(&input);
            if last.elapsed() > Duration::from_secs(5) {
                write_stats(out, cases, &st.borrow(), &sigs, t0, &nullcov);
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
        let Err(first) = run_case(&ch, &orig, &mut scratch) else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let n = sigs.get(&first.sig).copied().unwrap_or(0);
        if n >= 5 {
            *sigs.entry(first.sig.clone()).or_default() += 1;
            continue;
        }
        TARGET.with(|t| *t.borrow_mut() = Some(first.sig.clone()));
        let shrunk = if first.sig.ends_with("hang") { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        TARGET.with(|t| *t.borrow_mut() = None);
        let (mut c, mut f) = (shrunk.clone(), run_case(&ch, &shrunk, &mut scratch).err());
        if f.as_ref().map(|f| &f.sig) != Some(&first.sig) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = run_case(&ch, &c, &mut scratch).err().map(|g| g.sig);
        if again.as_deref() != Some(f.sig.as_str()) {
            *sigs.entry(format!("flaky_{}", f.sig)).or_default() += 1;
            continue;
        }
        *sigs.entry(f.sig.clone()).or_default() += 1;
        write_finding(out, &f, &c, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        eprintln!("FINDING {} ({} cases)", f.sig, cases);
    }
    let cov = ch.feature_coverage();
    write_stats(out, cases, &st.borrow(), &sigs, t0, &cov);
    eprintln!("done: {cases} cases, {} signatures", sigs.len());
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).unwrap();
    let Some(line) = text.lines().find(|l| l.starts_with(CASE_TAG)) else {
        eprintln!("{path}: no `{CASE_TAG}` line");
        return 2;
    };
    let sig = text.lines().find_map(|l| l.strip_prefix("-- signature: ")).unwrap_or("").to_string();
    let c: Case = serde_json::from_str(&line[CASE_TAG.len()..]).unwrap();
    let ch = Ch::from_env(SERVER);
    ch.ensure_up();
    for attempt in 0..3 {
        let mut st = Stats::default();
        match run_case(&ch, &c, &mut st) {
            Err(f) if f.sig == sig || sig.is_empty() => {
                println!("reproduced {} (attempt {}):\n{}", f.sig, attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.sig, f.msg),
            Ok(()) => println!("passed (discards {:?})", st.discards),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        println!("-- case {i}: {}", serde_json::to_string(&c).unwrap());
        for s in match &c {
            Case::Mv(m) => mv::mv_ddl_preview(m),
            Case::Rmv(r) => mv::rmv_ddl_preview(r),
            Case::Dict(d) => dict::dict_ddl_preview(d),
        } {
            println!("{};", s.chars().take(600).collect::<String>());
        }
        println!();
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
        Some("search") if args.len() == 5 => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") if args.len() == 3 => std::process::exit(repro(&args[2])),
        Some("sample") if args.len() == 4 => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p15_mv_dict search <seed> <secs> <out> | repro <case.sql> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}
