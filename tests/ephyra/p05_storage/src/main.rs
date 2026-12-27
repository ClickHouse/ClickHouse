//! p05_storage: physical-layout equivalence for MergeTree.
//! The same rows go into a `Memory` reference table and into MergeTree variants with generated physical
//! design (keys, partitions, skip/text indexes, projections, codecs, part formats, serialization versions);
//! the same writes (inserts, OPTIMIZE FINAL, lightweight/heavy DELETE, lightweight UPDATE, DETACH/ATTACH)
//! are applied; read queries must return the same multiset (or the same list for a total ORDER BY).
mod gen;

use chdriver::{msg_words, Ch, ChErr};
use ephyra::prelude::*;
use ephyra::Run;
use gen::*;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// database per search process (two concurrent searches must not share tables)
static DB_NAME: std::sync::OnceLock<String> = std::sync::OnceLock::new();
fn db() -> &'static str {
    DB_NAME.get_or_init(|| std::env::var("P5_DB").unwrap_or_else(|_| "p5".into()))
}

#[derive(Default, Serialize, Clone)]
struct Stats {
    executed: u64,
    discards: BTreeMap<String, u64>,
    pairs_compared: u64,
    pairs_both_error: BTreeMap<String, u64>,
    pairs_skipped_replacing_nonfinal: u64,
    constructs: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
}

impl Stats {
    fn bump(m: &mut BTreeMap<String, u64>, k: impl Into<String>) {
        *m.entry(k.into()).or_default() += 1;
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Fail {
    sig: String,
    msg: String,
    /// the statements of the failing comparison (for case.sql)
    query: Vec<String>,
}

enum Outcome {
    Pass,
    Discard(String),
}

fn settings_clause(s: &[(String, String)]) -> String {
    if s.is_empty() {
        return String::new();
    }
    let v: Vec<String> = s
        .iter()
        .map(|(k, v)| if v.parse::<f64>().is_ok() { format!("{k} = {v}") } else { format!("{k} = '{v}'") })
        .collect();
    format!(" SETTINGS {}", v.join(", "))
}

/// Environment workaround: CREATE TABLE with any projection is rejected when the server's
/// background_pool_size * ratio is below the default (not the <merge_tree>-configured) free-entry
/// thresholds (projections sanity-check default MergeTreeSettings). Raise the pool after every start.
fn ensure_up(ch: &Ch) {
    if ch.alive() {
        return;
    }
    ch.ensure_up();
    let cfg = chdriver::home().join(format!("srv/{}/config.xml", ch.n));
    if let Ok(t) = std::fs::read_to_string(&cfg) {
        let t2 = t.replace("<background_pool_size>4</background_pool_size>", "<background_pool_size>13</background_pool_size>");
        if t2 != t {
            std::fs::write(&cfg, t2).unwrap();
        }
    }
    for _ in 0..60 {
        if ch.q("SELECT value FROM system.server_settings WHERE name = 'background_pool_size'").map(|v| v.trim() == "13").unwrap_or(false) {
            return;
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

fn run(ch: &Ch, sql: &str) -> Result<String, ChErr> {
    ch.q_with(sql, &[("database", db()), ("allow_suspicious_indices", "1")])
}

fn fail_of(ch: &Ch, e: &ChErr, sql: &str) -> Option<Fail> {
    ch.bug_signature(e).map(|sig| {
        if sig == "crash" {
            ensure_up(ch);
        }
        Fail { sig, msg: format!("{}\n-- statement: {sql}", e.msg()), query: vec![sql.to_string()] }
    })
}

fn err_words(e: &ChErr) -> String {
    format!("{}_{}", e.code().unwrap_or(-1), msg_words(e.msg()))
}

fn count_constructs(c: &Case, st: &mut Stats) {
    let m = &mut st.constructs;
    for col in &c.cols {
        Stats::bump(m, format!("type:{}", col.kind.sql_type()));
        if col.dens > 0 {
            Stats::bump(m, "sparse_density");
        }
    }
    for l in &c.variants {
        Stats::bump(m, if l.replacing { "engine:Replacing" } else { "engine:MergeTree" });
        Stats::bump(m, format!("order_by_len:{}", l.order_by.len()));
        if l.order_by.iter().any(|k| k.desc) {
            Stats::bump(m, "order_by_desc");
        }
        if l.pk_len.is_some() {
            Stats::bump(m, "primary_key_prefix");
        }
        if l.partition.is_some() {
            Stats::bump(m, "partition");
        }
        for i in &l.indexes {
            let t = i.typ.split('(').next().unwrap_or("").to_string();
            Stats::bump(m, format!("index:{t}"));
            if i.typ.starts_with("text") {
                Stats::bump(m, format!("index:{}", i.typ));
            }
        }
        for p in &l.projs {
            Stats::bump(
                m,
                if p.agg.is_some() {
                    "proj:agg"
                } else if p.body.s.contains("_part_offset") {
                    "proj:part_offset"
                } else {
                    "proj:normal"
                },
            );
        }
        for (_, cd) in &l.codecs {
            Stats::bump(m, format!("codec:{}", cd.split(|c| c == '(' || c == ',').next().unwrap_or("")));
        }
        for (k, v) in &l.settings {
            Stats::bump(m, format!("mt:{k}={v}"));
        }
    }
    for op in &c.ops {
        Stats::bump(
            m,
            match op {
                Op::Insert(Batch::Rows { .. }) => "op:insert_rows",
                Op::Insert(Batch::Bulk { .. }) => "op:insert_bulk",
                Op::Optimize => "op:optimize_final",
                Op::Delete(_) => "op:lightweight_delete",
                Op::MutDelete(_) => "op:alter_delete",
                Op::Update { .. } => "op:lightweight_update",
                Op::Reattach => "op:detach_attach",
                Op::Check(_) => "op:interleaved_check",
                Op::AddIndex { materialize: true, .. } => "op:add_index_materialized",
                Op::AddIndex { .. } => "op:add_index",
                Op::AddProj { materialize: true, .. } => "op:add_projection_materialized",
                Op::AddProj { .. } => "op:add_projection",
                Op::Modify { .. } => "op:modify_column",
            },
        );
    }
    for q in &c.queries {
        Stats::bump(
            m,
            match q.shape {
                Shape::Plain => "q:plain",
                Shape::Count => "q:count",
                Shape::Agg { .. } => "q:agg",
                Shape::Ordered { .. } => "q:ordered",
            },
        );
        if q.fin {
            Stats::bump(m, "q:final");
        }
        if q.pre.is_some() {
            Stats::bump(m, "q:prewhere");
        }
    }
}

/// the oracle. Err = a failure with a signature; Ok(Discard) = not applicable.
fn check(ch: &Ch, c: &Case, st: &mut Stats) -> Result<Outcome, Fail> {
    if !c.valid() {
        return Ok(Outcome::Discard("invalid_after_shrink".into()));
    }
    ensure_up(&ch);
    let _ = ch.q(&format!("CREATE DATABASE IF NOT EXISTS {}", db()));
    for t in [REF.to_string(), vname(0), vname(1), vname(2)] {
        if let Err(e) = run(ch, &format!("DROP TABLE IF EXISTS {t} SYNC")) {
            if let Some(f) = fail_of(ch, &e, "DROP") {
                return Err(f);
            }
        }
    }
    let mut setup: Vec<String> = vec![render_create(c, REF, None)];
    for (i, l) in c.variants.iter().enumerate() {
        setup.push(render_create(c, &vname(i), Some(l)));
    }
    for (i, s) in setup.iter().enumerate() {
        if let Err(e) = run(ch, s) {
            if let Some(f) = fail_of(ch, &e, s) {
                return Err(f);
            }
            return Ok(Outcome::Discard(format!("{}create_rejected__{}", if i == 0 { "ref_" } else { "" }, err_words(&e))));
        }
    }
    let ins = settings_clause(&c.insert_settings);
    for op in &c.ops {
        if let Op::Check(q) = op {
            compare_query(ch, c, q, st, "_midway")?;
            continue;
        }
        for i in 0..c.variants.len() {
            for s in render_op(c, op, &vname(i), false) {
                let s = if matches!(op, Op::Insert(_)) { format!("{s}{ins}") } else { s };
                // INSERT ... SETTINGS must precede VALUES/SELECT: use the setting-free text when rows
                let s = if matches!(op, Op::Insert(_)) { fix_insert_settings(&s, &ins) } else { s };
                if let Err(e) = run(ch, &s) {
                    if let Some(f) = fail_of(ch, &e, &s) {
                        return Err(f);
                    }
                    return Ok(Outcome::Discard(format!("op_rejected__{}", err_words(&e))));
                }
            }
        }
        for s in render_op(c, op, REF, true) {
            if let Err(e) = run(ch, &s) {
                if let Some(f) = fail_of(ch, &e, &s) {
                    return Err(f);
                }
                return Ok(Outcome::Discard(format!("ref_op_rejected__{}", err_words(&e))));
            }
        }
    }
    st.executed += 1;
    count_constructs(c, st);
    for q in &c.queries {
        compare_query(ch, c, q, st, "")?;
    }
    Ok(Outcome::Pass)
}

fn compare_query(ch: &Ch, c: &Case, q: &Query, st: &mut Stats, when: &str) -> Result<(), Fail> {
    {
        for (i, l) in c.variants.iter().enumerate() {
            if l.replacing && !q.fin {
                st.pairs_skipped_replacing_nonfinal += 1;
                continue;
            }
            let use_final = l.replacing && q.fin;
            let mut settings = q.settings.clone();
            if use_final && q.pre.is_some() {
                // PREWHERE before FINAL depends on the merge state (docs: apply_prewhere_after_final)
                settings.retain(|(k, _)| k != "apply_prewhere_after_final");
                settings.push(("apply_prewhere_after_final".into(), "1".into()));
                Stats::bump(&mut st.masked, "forced_apply_prewhere_after_final");
            }
            let mt_sql = format!("{}{}", render_query(q, &vname(i), use_final, false), settings_clause(&settings));
            let ref_from = if use_final { ref_final_source(l) } else { REF.to_string() };
            let ref_sql = render_query(q, &ref_from, false, true);
            let a = run(ch, &ref_sql);
            let b = run(ch, &mt_sql);
            let stmts = vec![ref_sql.clone(), mt_sql.clone()];
            // known F4/F6: patch parts v2 store sort-key subcolumns; reading them from a Compact patch part
            // without substream marks fails (INCORRECT_DATA or LOGICAL_ERROR). Masked narrowly so the search
            // can find other bugs.
            if let Err(e) = &b {
                let subcol_key = l.order_by.iter().any(|k| k.t.s.contains('.') || k.t.s.contains('['));
                let no_marks = l.settings.iter().any(|(k, v)| k == "write_marks_for_substreams_in_compact_parts" && v == "0");
                if e.msg().contains("/patch-") && subcol_key && no_marks {
                    Stats::bump(&mut st.masked, "known_F4_patch_part_v2_subcolumn_sort_key");
                    continue;
                }
            }
            for r in [&a, &b] {
                if let Err(e) = r {
                    if let Some(mut f) = fail_of(ch, e, if std::ptr::eq(r, &a) { &ref_sql } else { &mt_sql }) {
                        f.query = stmts.clone();
                        return Err(f);
                    }
                }
            }
            let shape = match q.shape {
                Shape::Plain => "plain",
                Shape::Count => "count",
                Shape::Agg { .. } => "agg",
                Shape::Ordered { .. } => "ordered",
            };
            let fin = if use_final { "_final" } else { "" };
            match (a, b) {
                (Err(ea), Err(eb)) => {
                    Stats::bump(&mut st.pairs_both_error, err_words(&ea));
                    let _ = eb;
                }
                (Ok(_), Err(e)) if e.msg().contains("Invalid version for Object structure serialization") => {
                    Stats::bump(&mut st.masked, "known_F4_patch_part_json_key_compact_no_substream_marks");
                }
                (Ok(_), Err(e)) if e.msg().contains("cannot be extracted from a column in memory") => {
                    Stats::bump(&mut st.masked, "known_F5_sparse_nullable_null_subcolumn_compact_no_substream_marks");
                }
                (Ok(_), Err(e)) => {
                    return Err(Fail {
                        sig: format!("errdiv{when}__mt_only__{}", err_words(&e)),
                        msg: format!("reference succeeded, MergeTree failed: {}", e.msg()),
                        query: stmts,
                    })
                }
                (Err(e), Ok(_)) => {
                    return Err(Fail {
                        sig: format!("errdiv{when}__ref_only__{}", err_words(&e)),
                        msg: format!("MergeTree succeeded, reference failed: {}", e.msg()),
                        query: stmts,
                    })
                }
                (Ok(ra), Ok(rb)) => {
                    st.pairs_compared += 1;
                    let same = if matches!(q.shape, Shape::Ordered { .. }) { ra == rb } else { chdriver::sorted_lines(&ra) == chdriver::sorted_lines(&rb) };
                    if !same {
                        // documented: hasToken/hasPhrase without a tokenizer argument use the tokenizer
                        // of a text index on the column (docs: string-search-functions, textindexes)
                        let non_default_text_index = c.variants.iter().any(|l| l.indexes.iter().any(|ix| ix.typ.starts_with("text") && !ix.typ.contains("splitByNonAlpha")))
                            || c.ops.iter().any(|o| matches!(o, Op::AddIndex { ix, .. } if ix.typ.starts_with("text") && !ix.typ.contains("splitByNonAlpha")));
                        let uses_index_tokenizer = mt_sql.contains("hasToken(") || hasphrase_without_tokenizer(&mt_sql);
                        if non_default_text_index && uses_index_tokenizer {
                            Stats::bump(&mut st.masked, "hasToken_hasPhrase_with_non_default_text_index");
                            continue;
                        }
                        return Err(Fail {
                            sig: format!("diff{when}__{shape}{fin}"),
                            msg: format!("results differ\n-- reference ({} rows):\n{}\n-- mergetree ({} rows):\n{}", ra.lines().count(), trunc(&ra), rb.lines().count(), trunc(&rb)),
                            query: stmts,
                        });
                    }
                }
            }
        }
    }
    Ok(())
}

fn hasphrase_without_tokenizer(sql: &str) -> bool {
    // hasPhrase(e, 'w w') vs hasPhrase(e, 'w w', 'tok'): look for a call closing right after the phrase
    sql.match_indices("hasPhrase(").any(|(i, _)| {
        let rest = &sql[i..];
        let Some(q1) = rest.find('\'') else { return true };
        let Some(q2) = rest[q1 + 1..].find('\'') else { return true };
        rest[q1 + 1 + q2 + 1..].trim_start().starts_with(')')
    })
}

/// `INSERT ... VALUES ... SETTINGS x` is not valid: settings go before VALUES/SELECT
fn fix_insert_settings(s: &str, ins: &str) -> String {
    if ins.is_empty() {
        return s.to_string();
    }
    let base = &s[..s.len() - ins.len()];
    for kw in [" VALUES ", " SELECT "] {
        if let Some(p) = base.find(kw) {
            return format!("{}{}{}", &base[..p], ins, &base[p..]);
        }
    }
    base.to_string()
}

fn trunc(s: &str) -> String {
    if s.len() > 3000 {
        format!("{}...[truncated]", &s[..s.char_indices().take_while(|(i, _)| *i < 3000).last().map(|(i, _)| i).unwrap_or(0)])
    } else {
        s.to_string()
    }
}

fn case_script(c: &Case, f: Option<&Fail>) -> String {
    let mut s = format!("-- p05_storage case (ClickHouse server N=5); run: clickhouse client --port 19105 --multiquery < case.sql\nCREATE DATABASE IF NOT EXISTS {db};\nUSE {db};\nSET allow_suspicious_indices = 1;\n", db = db());
    for t in [REF.to_string(), vname(0), vname(1)] {
        s.push_str(&format!("DROP TABLE IF EXISTS {t} SYNC;\n"));
    }
    s.push_str(&format!("{};\n", render_create(c, REF, None)));
    for (i, l) in c.variants.iter().enumerate() {
        s.push_str(&format!("{};\n", render_create(c, &vname(i), Some(l))));
    }
    let ins = settings_clause(&c.insert_settings);
    for op in &c.ops {
        if let Op::Check(q) = op {
            for (i, l) in c.variants.iter().enumerate() {
                if l.replacing && !q.fin {
                    continue;
                }
                let fin = l.replacing && q.fin;
                s.push_str(&format!("-- midway check\n{};\n", render_query(q, &vname(i), fin, false) + &settings_clause(&q.settings)));
            }
            continue;
        }
        for i in 0..c.variants.len() {
            for x in render_op(c, op, &vname(i), false) {
                let x = if matches!(op, Op::Insert(_)) { fix_insert_settings(&format!("{x}{ins}"), &ins) } else { x };
                s.push_str(&format!("{x};\n"));
            }
        }
        for x in render_op(c, op, REF, true) {
            s.push_str(&format!("{x};\n"));
        }
    }
    match f {
        Some(f) => {
            s.push_str("-- failing comparison: reference, then MergeTree\n");
            for x in &f.query {
                s.push_str(&format!("{x};\n"));
            }
        }
        None => {
            for q in &c.queries {
                for (i, l) in c.variants.iter().enumerate() {
                    let fin = l.replacing && q.fin;
                    s.push_str(&format!("{};\n", render_query(q, &vname(i), fin, false) + &settings_clause(&q.settings)));
                }
            }
        }
    }
    s
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g)).with_shrink(shrink_case)
}

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Case,
}

fn write_finding(out: &str, f: &Fail, c: &Case, seed: &str) {
    let base = format!("{out}/findings/{}", f.sig);
    std::fs::create_dir_all(&base).unwrap();
    let k = std::fs::read_dir(&base).map(|d| d.count()).unwrap_or(0);
    let dir = format!("{base}/{k}");
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(format!("{dir}/case.sql"), case_script(c, Some(f))).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), format!("signature: {}\nseed: {seed}\n\n{}\n", f.sig, f.msg)).unwrap();
    let cf = CaseFile { signature: f.sig.clone(), case: c.clone() };
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
}

fn write_stats(out: &str, cases: u64, discards: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("cases".into(), cases.into());
    m.insert("discarded".into(), discards.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 100.0).round() / 100.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    if std::env::var("P5_DB").is_err() {
        let _ = DB_NAME.set(format!("p5_s{seed}"));
    }
    let ch = Rc::new(Ch::from_env(5));
    ensure_up(&ch);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    // while shrinking, only this signature counts as "the same failure"
    let target: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
    let last_fail: Rc<RefCell<Option<Fail>>> = Rc::new(RefCell::new(None));
    let (mut cases, mut discards) = (0u64, 0u64);
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut last_stats = Instant::now();
    let mut round = 0u64;
    let mut cov = serde_json::Value::Null;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let round_budget = left.min(Duration::from_secs(120));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(round_budget).no_regressions().name("layout_equiv");
        config.shrink.timeout_ms = Some(120_000);
        config.max_size = 30;
        config.max_discard_ratio = 1000.0;
        let (ch2, st2, tg2, lf2) = (ch.clone(), st.clone(), target.clone(), last_fail.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| -> TestResult {
            let mut scratch = Stats::default();
            let shrinking = tg2.borrow().is_some();
            let r = if shrinking { check(&ch2, &c, &mut scratch) } else { check(&ch2, &c, &mut st2.borrow_mut()) };
            match r {
                Ok(Outcome::Pass) => TestResult::Pass,
                Ok(Outcome::Discard(why)) => {
                    if !shrinking {
                        Stats::bump(&mut st2.borrow_mut().discards, why.clone());
                    }
                    TestResult::Discard(why)
                }
                Err(f) => {
                    let want = tg2.borrow().clone();
                    if let Some(w) = want {
                        if w != f.sig {
                            return TestResult::Pass;
                        }
                    }
                    let s = f.sig.clone();
                    *lf2.borrow_mut() = Some(f);
                    TestResult::Fail(s)
                }
            }
        });
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
            let tested = run.test(&input);
            if tested.discarded() {
                discards += 1;
            }
            if last_stats.elapsed() > Duration::from_secs(10) {
                cov = ch.feature_coverage();
                write_stats(out, cases, discards, &st.borrow(), &sigs, t0, &cov);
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
        let orig = run.failure().cloned().unwrap();
        let first = last_fail.borrow().clone().unwrap();
        let count = sigs.get(&first.sig).copied().unwrap_or(0);
        if count >= 3 {
            *sigs.entry(first.sig.clone()).or_default() += 1;
            continue;
        }
        *target.borrow_mut() = Some(first.sig.clone());
        let shrunk = if first.sig == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        // confirm on the shrunk case, twice (fresh tables each time)
        let mut scratch = Stats::default();
        let mut final_case = shrunk.clone();
        let mut f = check(&ch, &shrunk, &mut scratch).err();
        if f.as_ref().map(|x| &x.sig) != Some(&first.sig) {
            final_case = orig.clone();
            f = check(&ch, &orig, &mut scratch).err();
        }
        *target.borrow_mut() = None;
        let Some(f) = f.filter(|x| x.sig == first.sig) else {
            Stats::bump(&mut sigs, format!("flaky__{}", first.sig));
            continue;
        };
        let again = check(&ch, &final_case, &mut scratch).err().map(|g| g.sig);
        if again.as_deref() != Some(f.sig.as_str()) {
            Stats::bump(&mut sigs, format!("flaky__{}", f.sig));
            continue;
        }
        *sigs.entry(f.sig.clone()).or_default() += 1;
        write_finding(out, &f, &final_case, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        write_stats(out, cases, discards, &st.borrow(), &sigs, t0, &cov);
    }
    cov = ch.feature_coverage();
    write_stats(out, cases, discards, &st.borrow(), &sigs, t0, &cov);
    println!("{}", std::fs::read_to_string(format!("{out}/stats.json")).unwrap());
}

fn repro(path: &str) -> i32 {
    let Ok(text) = std::fs::read_to_string(path) else { return 2 };
    let Ok(cf) = serde_json::from_str::<CaseFile>(&text) else { return 2 };
    let ch = Ch::from_env(5);
    for attempt in 0..3 {
        let mut st = Stats::default();
        match check(&ch, &cf.case, &mut st) {
            Err(f) if f.sig == cf.signature => {
                println!("reproduced {} (attempt {}):\n{}", f.sig, attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.sig, f.msg),
            Ok(Outcome::Pass) => println!("passed"),
            Ok(Outcome::Discard(w)) => println!("discarded: {w}"),
        }
    }
    0
}

fn sample(seed: u64, n: u64, exec: bool) {
    let ch = Ch::from_env(5);
    let mut st = Stats::default();
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        println!("{}", case_script(&c, None));
        if exec {
            match check(&ch, &c, &mut st) {
                Ok(Outcome::Pass) => println!("-- => pass\n"),
                Ok(Outcome::Discard(w)) => println!("-- => discard {w}\n"),
                Err(f) => println!("-- => FAIL {}\n{}\n", f.sig, f.msg),
            }
        }
    }
    if exec {
        println!("{}", serde_json::to_string_pretty(&st).unwrap());
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(|s| s.as_str()) {
        Some("search") => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") => std::process::exit(repro(&args[2])),
        Some("sample") => sample(args[2].parse().unwrap(), args[3].parse().unwrap(), args.get(4).map(|s| s == "exec").unwrap_or(false)),
        _ => {
            eprintln!("usage: p05_storage search <seed> <secs> <out> | repro <case.json> | sample <seed> <n> [exec]");
            std::process::exit(2);
        }
    }
}
