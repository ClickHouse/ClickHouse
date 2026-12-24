//! p03_optdiff: optimizer-toggle differential + crash/LOGICAL_ERROR oracle for ClickHouse.
//!
//!   p03_optdiff search <seed> <seconds> <out>   search, findings in <out>/findings/<sig>/<n>/
//!   p03_optdiff sample <seed> <n>               print generated cases
//!   p03_optdiff repro <case.json>               exit 1 = reproduces, 0 = does not, 2 = cannot decide
//!   p03_optdiff check-settings                  verify that every variant setting can be set

mod gen;

use chdriver::{Ch, ChErr, LOGICAL_ERROR};
use ephyra::{Config, GenExt, Run, Source};
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

const SERVER: u32 = 3;

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct Rendered {
    pub setup: Vec<String>,
    /// settings for both runs
    pub base: Vec<(String, String)>,
    pub query: String,
    /// settings of the variant run (on top of base)
    pub variant: Vec<(String, String)>,
    /// top-level ORDER BY over every output column: compare in order
    pub ordered: bool,
}

pub fn render(c: &gen::Case, tcp: u32) -> Rendered {
    let variant = gen::variant_settings(&c.variant);
    let base: Vec<(String, String)> = c
        .base
        .iter()
        .map(|&i| (gen::BASES[i].0.to_string(), gen::BASES[i].1.to_string()))
        .filter(|(n, _)| !variant.iter().any(|v| &v.0 == n))
        .collect();
    Rendered { setup: gen::render_setup(&c.tables), base, query: gen::render_q(&c.query, tcp), variant, ordered: c.query.order.is_some() }
}

/// settings of every query (both runs)
const COMMON: &[(&str, &str)] = &[("max_execution_time", "15"), ("max_result_rows", "200000"), ("max_rows_to_read", "50000000")];

/// error codes that depend on resources or time, not on semantics
const RESOURCE_CODES: &[i32] = &[159, 241, 396, 158, 307, 191, 394, 160, 202, 209, 210];

#[derive(Debug, Clone)]
pub struct Fail {
    pub sig: &'static str,
    pub tag: Option<String>,
    pub msg: String,
}

impl Fail {
    pub fn signature(&self) -> String {
        match &self.tag {
            Some(t) => format!("{}_{}", self.sig, t),
            None => self.sig.to_string(),
        }
    }
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    both_ok: u64,
    both_err: u64,
    setup_err: u64,
    /// default ok, variant hit a resource/time limit (slower plan): not compared
    variant_resource: u64,
    /// one side errors with an old-analyzer (`enable_analyzer=0`) variant: the old analyzer rejects many
    /// queries the new one accepts (documented as legacy; not compared)
    err_old_analyzer: u64,
    /// one side errors with NOT_IMPLEMENTED / INVALID_JOIN_ON_EXPRESSION and the variant or base selects a
    /// join algorithm or join planning mode: algorithms support different join kinds and ON conditions
    /// (docs/en/operations/settings: `join_algorithm`; `allow_block_nested_loop_join` off rejects non-equi ON)
    err_join_unsupported: u64,
    /// variant with parallel replicas / the cascades optimizer fails with NOT_IMPLEMENTED or UNSUPPORTED_METHOD
    err_experimental_unsupported: u64,
    /// column names differ under an analyzer toggle (names are analyzer-specific): names not compared
    names_old_analyzer: u64,
    big_results: u64,
    /// both-ok results with no rows (a weak comparison)
    empty_results: u64,
    /// sampled cases where `EXPLAIN actions = 1` was compared between default and variant
    plan_checked: u64,
    /// ... and the variant changed the plan (the toggled setting did something visible in the plan)
    plan_changed: u64,
    /// single-setting variants: tag -> [checked, changed]
    plan_by_setting: BTreeMap<String, [u64; 2]>,
    ordered_compares: u64,
    ms_setup: u64,
    ms_default: u64,
    ms_variant: u64,
    err_kinds: BTreeMap<String, u64>,
    setup_err_kinds: BTreeMap<String, u64>,
    /// generator-side coverage: constructs in the rendered queries
    constructs: BTreeMap<String, u64>,
    /// how often each setting was part of a variant
    variant_settings: BTreeMap<String, u64>,
}

fn code_of(e: &ChErr) -> i32 {
    e.code().unwrap_or(-1)
}

fn first_line(s: &str) -> String {
    s.lines().next().unwrap_or("").chars().take(300).collect()
}

// crash / hang / LOGICAL_ERROR
thread_local! {
    /// table name -> statements that created it (see `check`)
    static TABLE_CACHE: RefCell<std::collections::HashMap<String, String>> = RefCell::new(Default::default());
}

pub fn forget_tables() {
    TABLE_CACHE.with(|c| c.borrow_mut().clear());
}

fn bug(ch: &Ch, e: &ChErr, what: &str) -> Option<Fail> {
    match ch.bug_signature(e)? {
        s if s == "crash" => {
            forget_tables();
            let tail = ch.server_log_tail(30);
            ch.ensure_up();
            Some(Fail { sig: "crash", tag: None, msg: format!("server died during {what}: {}\n{tail}", e.msg()) })
        }
        s if s == "hang" => Some(Fail { sig: "hang", tag: None, msg: format!("{what}: {}", e.msg()) }),
        s => Some(Fail { sig: "logical_error", tag: Some(s.trim_start_matches("logical_error__").to_string()), msg: format!("{what}: {}", first_line(e.msg())) }),
    }
}

fn show_err(msg: &str, sql: &str) {
    if let Ok(p) = std::env::var("P03_SHOW_ERR") {
        if msg.contains(&p) {
            eprintln!("ERR {}\n  SQL: {}\n", first_line(msg), sql);
        }
    }
}

fn variant_tag(r: &Rendered) -> String {
    if r.variant.iter().any(|(n, _)| n == "enable_parallel_replicas") && r.variant.len() == 4 {
        return "enable_parallel_replicas".into();
    }
    if r.variant.len() != 1 {
        return "multi".into();
    }
    let (n, v) = &r.variant[0];
    let multi_valued = gen::SETTINGS.iter().any(|s| s.0 == n && s.1.len() > 1);
    if multi_valued { format!("{n}={v}") } else { n.clone() }
}

const JOIN_SETTINGS: &[&str] = &["join_algorithm", "allow_block_nested_loop_join", "query_plan_use_new_logical_join_step", "allow_general_join_planning", "allow_experimental_join_right_table_sorting"];

fn join_unsupported(r: &Rendered, e: &ChErr) -> bool {
    matches!(code_of(e), 48 | 403) && r.variant.iter().chain(r.base.iter()).any(|(n, _)| JOIN_SETTINGS.contains(&n.as_str()))
}

/// the variant turns on parallel replicas or the cascades optimizer and fails with NOT_IMPLEMENTED /
/// UNSUPPORTED_METHOD: both document unsupported query shapes (they are experimental or fall back by
/// throwing)
fn experimental_unsupported(r: &Rendered, e: &ChErr) -> bool {
    matches!(code_of(e), 48 | 1) && r.variant.iter().any(|(n, _)| n == "enable_parallel_replicas" || n == "enable_cascades_optimizer")
}

fn old_analyzer(r: &Rendered) -> bool {
    r.variant.iter().chain(r.base.iter()).any(|(n, v)| n == "enable_analyzer" && v == "0")
}

fn variant_old_analyzer(r: &Rendered) -> bool {
    r.variant.iter().any(|(n, v)| n == "enable_analyzer" && v == "0")
}

struct Res {
    names: String,
    types: String,
    rows: Vec<String>,
}

fn parse(out: &str) -> Res {
    let mut it = out.split('\n');
    let names = it.next().unwrap_or("").to_string();
    let types = it.next().unwrap_or("").to_string();
    let rows: Vec<String> = it.map(|s| s.to_string()).collect();
    Res { names, types, rows }
}

fn show(r: &Res) -> String {
    let mut s = format!("{} rows; names {}; types {}", r.rows.len().saturating_sub(1), r.names, r.types);
    for x in r.rows.iter().take(15) {
        s.push_str("\n    ");
        s.push_str(x);
    }
    s
}

fn params<'a>(common: &'a [(String, String)], base: &'a [(String, String)], extra: &'a [(String, String)]) -> Vec<(&'a str, &'a str)> {
    common.iter().chain(base.iter()).chain(extra.iter()).map(|(a, b)| (a.as_str(), b.as_str())).collect()
}

/// one database per search process (`P03_DB`, default `p03`): processes on the same server must not
/// share tables
pub fn db_name() -> String {
    std::env::var("P03_DB").unwrap_or_else(|_| "p03".into())
}

fn common() -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = COMMON.iter().map(|(a, b)| (a.to_string(), b.to_string())).collect();
    v.push(("database".into(), db_name()));
    v
}

pub fn check(ch: &Ch, r: &Rendered, st: &mut Stats) -> Result<(), Fail> {
    let t = Instant::now();
    let db = &db_name();
    let _ = ch.q(&format!("CREATE DATABASE IF NOT EXISTS {db}"));
    let cm = common();
    // per-table statement groups (each starts with its DROP); a table whose statements are unchanged
    // since the previous case is kept (shrinking mostly changes the query only)
    let mut groups: Vec<Vec<&String>> = vec![];
    for s in &r.setup {
        if s.starts_with("DROP TABLE") || groups.is_empty() {
            groups.push(vec![]);
        }
        groups.last_mut().unwrap().push(s);
    }
    let mut todo: Vec<Vec<&String>> = vec![];
    TABLE_CACHE.with(|c| {
        let mut c = c.borrow_mut();
        for g in &groups {
            let name = g[0].trim_end_matches(" SYNC").rsplit(' ').next().unwrap_or("").to_string();
            let key = g.iter().map(|s| s.as_str()).collect::<Vec<_>>().join(";");
            if c.get(&name) != Some(&key) {
                c.insert(name, key);
                todo.push(g.clone());
            }
        }
    });
    // tables are independent: create them concurrently (an insert of a few rows costs ~18 ms)
    let errs: Vec<(ChErr, String)> = std::thread::scope(|sc| {
        let hs: Vec<_> = todo
            .iter()
            .map(|g| {
                sc.spawn(move || {
                    for s in g {
                        if let Err(e) = ch.q_with(s, &[("database", db), ("mutations_sync", "2")]) {
                            return Some((e, s.to_string()));
                        }
                    }
                    None
                })
            })
            .collect();
        hs.into_iter().filter_map(|h| h.join().unwrap()).collect()
    });
    if let Some((e, s)) = errs.into_iter().next() {
        let s = &s;
        {
            TABLE_CACHE.with(|c| c.borrow_mut().clear());
            if let Some(f) = bug(ch, &e, "setup") {
                return Err(f);
            }
            st.setup_err += 1;
            show_err(e.msg(), s);
            *st.setup_err_kinds.entry(chdriver::msg_words(e.msg())).or_default() += 1;
            return Ok(());
        }
    }
    st.ms_setup += t.elapsed().as_millis() as u64;
    let q = format!("{} FORMAT TSVWithNamesAndTypes", r.query);
    let t = Instant::now();
    let a = ch.q_with(&q, &params(&cm, &r.base, &[]));
    st.ms_default += t.elapsed().as_millis() as u64;
    if let Err(e) = &a {
        if let Some(f) = bug(ch, e, "the default-settings query") {
            return Err(f);
        }
    }
    let t = Instant::now();
    let b = ch.q_with(&q, &params(&cm, &r.base, &r.variant));
    st.ms_variant += t.elapsed().as_millis() as u64;
    if let Err(e) = &b {
        if let Some(f) = bug(ch, e, "the variant query") {
            return Err(Fail { tag: f.tag.map(|x| format!("{x}__{}", variant_tag(r))).or(Some(variant_tag(r))), ..f });
        }
    }
    let tag = variant_tag(r);
    let (a, b) = match (a, b) {
        (Err(ea), Err(_)) => {
            st.both_err += 1;
            show_err(ea.msg(), &r.query);
            *st.err_kinds.entry(format!("{}:{}", code_of(&ea), chdriver::msg_words(ea.msg()))).or_default() += 1;
            return Ok(());
        }
        (Ok(a), Ok(b)) => (a, b),
        (Ok(_), Err(eb)) => {
            if experimental_unsupported(r, &eb) {
                st.err_experimental_unsupported += 1;
                return Ok(());
            }
            if join_unsupported(r, &eb) {
                st.err_join_unsupported += 1;
                return Ok(());
            }
            if RESOURCE_CODES.contains(&code_of(&eb)) {
                st.variant_resource += 1;
                return Ok(());
            }
            if variant_old_analyzer(r) {
                st.err_old_analyzer += 1;
                return Ok(());
            }
            return Err(Fail {
                sig: "errdiff__variant",
                tag: Some(format!("{}_{}", code_of(&eb), tag)),
                msg: format!("default succeeds, variant {:?} fails: {}", r.variant, first_line(eb.msg())),
            });
        }
        (Err(ea), Ok(_)) => {
            if join_unsupported(r, &ea) {
                st.err_join_unsupported += 1;
                return Ok(());
            }
            if RESOURCE_CODES.contains(&code_of(&ea)) {
                st.variant_resource += 1;
                return Ok(());
            }
            if variant_old_analyzer(r) {
                st.err_old_analyzer += 1;
                return Ok(());
            }
            return Err(Fail {
                sig: "errdiff__default",
                tag: Some(format!("{}_{}", code_of(&ea), tag)),
                msg: format!("default fails, variant {:?} succeeds: {}", r.variant, first_line(ea.msg())),
            });
        }
    };
    st.both_ok += 1;
    let (ra, rb) = (parse(&a), parse(&b));
    if ra.rows.iter().all(|x| x.is_empty()) {
        st.empty_results += 1;
    }
    if st.both_ok % 3 == 0 {
        let ex = format!("EXPLAIN actions = 1 {}", r.query);
        if let (Ok(pa), Ok(pb)) = (ch.q_with(&ex, &params(&cm, &r.base, &[])), ch.q_with(&ex, &params(&cm, &r.base, &r.variant))) {
            st.plan_checked += 1;
            let changed = pa != pb;
            if changed {
                st.plan_changed += 1;
            }
            if r.variant.len() == 1 {
                let e = st.plan_by_setting.entry(tag.clone()).or_default();
                e[0] += 1;
                if changed {
                    e[1] += 1;
                }
            }
        }
    }
    if ra.rows.len() > 10000 {
        st.big_results += 1;
    }
    let ctx = || format!("variant {:?}, base {:?}\n  default: {}\n  variant: {}", r.variant, r.base, show(&ra), show(&rb));
    if ra.names != rb.names && !old_analyzer(r) {
        return Err(Fail { sig: "optdiff__schema", tag: Some(tag), msg: format!("column names differ; {}", ctx()) });
    }
    if ra.names != rb.names {
        st.names_old_analyzer += 1;
    }
    if ra.types != rb.types {
        return Err(Fail { sig: "optdiff__types", tag: Some(tag), msg: format!("column types differ; {}", ctx()) });
    }
    let same = if r.ordered {
        st.ordered_compares += 1;
        ra.rows == rb.rows
    } else {
        let mut x = ra.rows.clone();
        let mut y = rb.rows.clone();
        x.sort();
        y.sort();
        x == y
    };
    if !same {
        return Err(Fail { sig: "optdiff__rows", tag: Some(tag), msg: format!("rows differ ({}); {}", if r.ordered { "ordered" } else { "multiset" }, ctx()) });
    }
    Ok(())
}

fn count_constructs(r: &Rendered, st: &mut Stats) {
    let q = &r.query;
    let mut c = |k: &str, on: bool| {
        if on {
            *st.constructs.entry(k.to_string()).or_default() += 1;
        }
    };
    for j in ["INNER JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "CROSS JOIN", "SEMI JOIN", "ANTI JOIN"] {
        c(j, q.contains(j));
    }
    c("window", q.contains(" OVER ("));
    c("window_rows_frame", q.contains("ROWS BETWEEN"));
    c("group_by", q.contains("GROUP BY"));
    c("rollup", q.contains("WITH ROLLUP"));
    c("cube", q.contains("WITH CUBE"));
    c("totals", q.contains("WITH TOTALS"));
    c("grouping_sets", q.contains("GROUPING SETS"));
    c("having", q.contains("HAVING"));
    c("union", q.contains("UNION"));
    c("intersect", q.contains("INTERSECT"));
    c("except", q.contains("EXCEPT"));
    c("array_join", q.contains("ARRAY JOIN"));
    c("arrayJoin_fn", q.contains("arrayJoin("));
    c("in_subquery", q.contains("IN (SELECT") || q.contains("IN (WITH"));
    c("exists", q.contains("EXISTS ("));
    c("scalar_subquery", q.contains("((SELECT"));
    c("cte", q.starts_with("WITH "));
    c("remote", q.contains("remote("));
    c("limit_by", q.contains(" BY o0"));
    c("limit", q.contains(" LIMIT "));
    c("order_by", q.contains(" ORDER BY "));
    c("distinct", q.contains("DISTINCT"));
    c("where", q.contains(" WHERE "));
    c("derived_table", q.contains("FROM (SELECT") || q.contains("JOIN (SELECT"));
    let s = r.setup.join(";");
    c("projection", s.contains("PROJECTION"));
    c("skip_index", s.contains("INDEX i0"));
    c("mergetree", s.contains("MergeTree"));
    c("partitioned", s.contains("PARTITION BY"));
    c("lightweight_delete", s.contains("DELETE FROM"));
    c("lightweight_update", s.contains("UPDATE t"));
    c("big_table", s.contains("numbers(70000)"));
    c("multi_part", s.matches("INSERT INTO").count() > r.setup.iter().filter(|x| x.starts_with("CREATE")).count());
    c("base_settings", !r.base.is_empty());
    c("order_by_id", q.contains(".c0 ASC LIMIT") || q.contains(".c0 DESC LIMIT"));
    c("count_star", q.contains("count()") || q.contains("count(*)") || q.contains("count(1)"));
    c("sum_if_shape", q.contains("sum(if("));
    c("uniq", q.contains("uniq"));
    c("final", q.contains(" FINAL"));
    c("qualify", q.contains(" QUALIFY "));
    c("prewhere", q.contains(" PREWHERE "));
    c("with_ties", q.contains("WITH TIES"));
    c("null_safe_eq", q.contains("<=>") || q.contains("isNotDistinctFrom"));
    c("not_exists", q.contains("NOT EXISTS"));
    c("combinator_ornull_resample_foreach", q.contains("OrNull(") || q.contains("Resample(") || q.contains("ForEach(") || q.contains("State("));
    c("replacing_mt", s.contains("ReplacingMergeTree"));
    for (n, _) in &r.variant {
        *st.variant_settings.entry(n.clone()).or_default() += 1;
    }
}

fn property(ch: &Ch, r: &Rendered, st: &mut Stats) {
    if let Err(f) = check(ch, r, st) {
        let m = format!("{}|{}", f.signature(), f.msg);
        match f.sig {
            "crash" => panic!("SIG:crash|{m}"),
            "hang" => panic!("SIG:hang|{m}"),
            "logical_error" => panic!("SIG:logical_error|{m}"),
            "optdiff__schema" => panic!("SIG:optdiff__schema|{m}"),
            "optdiff__types" => panic!("SIG:optdiff__types|{m}"),
            "optdiff__rows" => panic!("SIG:optdiff__rows|{m}"),
            "errdiff__variant" => panic!("SIG:errdiff__variant|{m}"),
            "errdiff__default" => panic!("SIG:errdiff__default|{m}"),
            _ => panic!("SIG:harness|{m}"),
        }
    }
}

fn remote_ok() -> bool {
    std::env::var("P03_REMOTE").map(|v| v != "0").unwrap_or(true)
}

fn case_gen(tcp: u32) -> impl ephyra::Gen<Value = gen::Case> {
    let ro = remote_ok();
    (move |g: &mut Source| gen::gen_case(g, tcp, ro)).with_shrink(gen::shrink_case)
}

fn sql_script(r: &Rendered) -> String {
    let db = db_name();
    let mut s = format!("CREATE DATABASE IF NOT EXISTS {db};\nUSE {db};\nSET mutations_sync = 2;\n");
    for x in &r.setup {
        s.push_str(x);
        s.push_str(";\n");
    }
    for (n, v) in COMMON.iter() {
        s.push_str(&format!("SET {n} = {v};\n"));
    }
    for (n, v) in &r.base {
        s.push_str(&format!("SET {n} = '{v}';\n"));
    }
    s.push_str("-- default settings:\n");
    s.push_str(&r.query);
    s.push_str(";\n-- variant:\n");
    for (n, v) in &r.variant {
        s.push_str(&format!("SET {n} = '{v}';\n"));
    }
    s.push_str(&r.query);
    s.push_str(";\n");
    s
}

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Rendered,
}

fn write_finding(out: &str, n: usize, f: &Fail, r: &Rendered, seed: &str) {
    let sig = f.signature();
    let dir = format!("{out}/findings/{sig}/{n}");
    std::fs::create_dir_all(&dir).unwrap();
    let fj = serde_json::json!({"signature": sig, "message": f.msg, "seed": seed});
    std::fs::write(format!("{dir}/finding.json"), serde_json::to_string_pretty(&fj).unwrap()).unwrap();
    let cf = CaseFile { signature: sig.clone(), case: r.clone() };
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
    std::fs::write(format!("{dir}/case.sql"), sql_script(r)).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), &f.msg).unwrap();
}

fn write_stats(ch: Option<&Ch>, out: &str, cases: u64, failures: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("failures".into(), failures.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    if let Some(ch) = ch {
        m.insert("feature_coverage".into(), ch.feature_coverage());
    }
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(SERVER));
    ch.ensure_up();
    let tcp = ch.tcp_port();
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut failures = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_stats = Instant::now();
    let mut round = 0u64;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("optdiff");
        config.shrink.timeout_ms = Some(90_000);
        config.shrink.max_steps = 1500;
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(tcp), move |c: gen::Case| {
            let r = render(&c, tcp);
            count_constructs(&r, &mut st2.borrow_mut());
            property(&ch2, &r, &mut st2.borrow_mut());
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if last_stats.elapsed() > Duration::from_secs(5) {
                write_stats(None, out, cases, failures, &st.borrow(), &sigs, t0);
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
        let Some(first) = check(&ch, &render(&orig, tcp), &mut scratch).err() else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let pre = first.signature();
        let capped = sigs.get(&pre).copied().unwrap_or(0) >= 3 && first.tag.as_deref().map(|t| !t.ends_with("multi")).unwrap_or(true);
        if capped {
            *sigs.entry(pre).or_default() += 1;
            continue;
        }
        let shrunk = if first.sig == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        let mut r = render(&shrunk, tcp);
        let mut f = check(&ch, &r, &mut scratch).err();
        if f.as_ref().map(|f| f.sig) != Some(first.sig) {
            r = render(&orig, tcp);
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = check(&ch, &r, &mut scratch).err().map(|g| g.signature());
        if again.as_deref() != Some(f.signature().as_str()) {
            *sigs.entry(format!("flaky_{}", f.sig)).or_default() += 1;
            continue;
        }
        let count = sigs.entry(f.signature()).or_default();
        *count += 1;
        eprintln!("[{:>5}s] finding {} (#{})", t0.elapsed().as_secs(), f.signature(), count);
        if *count <= 3 {
            write_finding(out, *count as usize, &f, &r, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        }
        write_stats(None, out, cases, failures, &st.borrow(), &sigs, t0);
    }
    write_stats(Some(&ch), out, cases, failures, &st.borrow(), &sigs, t0);
}

fn repro(path: &str) -> i32 {
    let Ok(text) = std::fs::read_to_string(path) else { return 2 };
    let Ok(cf) = serde_json::from_str::<CaseFile>(&text) else { return 2 };
    let ch = Ch::from_env(SERVER);
    ch.ensure_up();
    for attempt in 0..3 {
        forget_tables();
        let mut st = Stats::default();
        match check(&ch, &cf.case, &mut st) {
            Err(f) if f.signature() == cf.signature => {
                println!("reproduced {} (attempt {}): {}", f.signature(), attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.signature(), f.msg),
            Ok(()) => println!("passed: both_ok={} both_err={} setup_err={} {:?}", st.both_ok, st.both_err, st.setup_err, st.err_kinds),
        }
    }
    0
}

fn check_settings() {
    let ch = Ch::from_env(SERVER);
    for (n, vs) in gen::SETTINGS.iter().map(|(n, v)| (*n, *v)).chain(gen::BASES.iter().map(|(n, v)| (*n, std::slice::from_ref(v)))) {
        for v in vs {
            if let Err(e) = ch.q_with("SELECT 1", &[(n, v)]) {
                println!("BAD {n}={v}: {}", first_line(e.msg()));
            }
        }
    }
    println!("checked {} settings", gen::SETTINGS.len());
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(|s| s.as_str()) {
        Some("search") => {
            let seed: u64 = args[2].parse().unwrap();
            let secs: u64 = args[3].parse().unwrap();
            search(seed, secs, &args[4]);
        }
        Some("sample") => {
            let seed: u64 = args[2].parse().unwrap();
            let n: usize = args[3].parse().unwrap();
            for i in 0..n {
                let mut src = Source::new(seed.wrapping_add(i as u64), 8);
                let c = gen::gen_case(&mut src, 19100 + SERVER, true);
                let r = render(&c, 19100 + SERVER);
                println!("---- case {i}\n{}", sql_script(&r));
            }
        }
        Some("repro") => std::process::exit(repro(&args[2])),
        Some("check-settings") => check_settings(),
        _ => {
            eprintln!("usage: p03_optdiff search <seed> <secs> <out> | sample <seed> <n> | repro <case.json> | check-settings");
            std::process::exit(2);
        }
    }
}

#[allow(dead_code)]
fn _unused(_: i32) -> i32 {
    LOGICAL_ERROR
}
