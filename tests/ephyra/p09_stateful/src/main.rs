//! p09_stateful: stateful model-based testing of MergeTree-family tables.
//!
//!   p09_stateful search <seed> <seconds> <out>
//!   p09_stateful repro <case.json>        (exit 1 = same failure class reproduces, 0 = not)
//!   p09_stateful sample <seed> <n>        (print the statements of generated cases, dry run)
//!
//! A case is a table configuration plus a sequence of operations. Each operation is executed on
//! ClickHouse and on an in-memory model; after every step the table is read in several ways and
//! compared with the model.
mod gen;
mod model;

use chdriver::{msg_words, sorted_lines, Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::*;
use model::*;
use serde::Serialize;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

const DB: &str = "p9";
const T: &str = "p9.t";
const T2: &str = "p9.t2";

#[derive(Clone, Copy)]
pub enum VK {
    S(&'static [(&'static str, &'static str)]),
    Remote,
    FinalSetting,
    MergeTf,
}

pub const VARIANTS: &[(&str, VK)] = &[
    ("mbs1", VK::S(&[("max_block_size", "1")])),
    ("mbs3_t1", VK::S(&[("max_block_size", "3"), ("max_threads", "1")])),
    ("threads8", VK::S(&[("max_threads", "8")])),
    ("no_prewhere", VK::S(&[("optimize_move_to_prewhere", "0")])),
    ("patch_join_buckets", VK::S(&[("apply_patch_parts_join_cache_buckets", "4")])),
    ("qcc", VK::S(&[("use_query_condition_cache", "1"), ("max_block_size", "2")])),
    ("final_no_merge_across", VK::S(&[("do_not_merge_across_partitions_select_final", "1")])),
    ("final_no_split", VK::S(&[("split_parts_ranges_into_intersecting_and_non_intersecting_final", "0")])),
    ("final_no_layers", VK::S(&[("split_intersecting_parts_ranges_into_layers_final", "0")])),
    ("final_no_vertical", VK::S(&[("enable_vertical_final", "0")])),
    ("final_threads1", VK::S(&[("max_final_threads", "1"), ("max_threads", "1")])),
    ("lazy_final", VK::S(&[("query_plan_optimize_lazy_final", "1"), ("min_filtered_ratio_for_lazy_final", "0")])),
    ("remote2", VK::Remote),
    ("final_setting", VK::FinalSetting),
    ("merge_tf", VK::MergeTf),
    ("no_trivial_count_pr", VK::S(&[("optimize_trivial_count_query", "0"), ("allow_experimental_parallel_reading_from_replicas", "0")])),
];

#[derive(Debug, Clone)]
pub struct Fail {
    pub class: &'static str,
    pub sig: String,
    pub msg: String,
    pub script: String,
}

#[derive(Default, Debug, Serialize)]
pub struct Stats {
    /// cases drawn by the search (cases = all executions, including shrinking and reproduction)
    search_cases: u64,
    cases: u64,
    steps: u64,
    statements: u64,
    reads: u64,
    ops: BTreeMap<String, u64>,
    noops: BTreeMap<String, u64>,
    checks: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
    engines: BTreeMap<String, u64>,
    max_rows: u64,
    ms_ops: u64,
    ms_reads: u64,
}

fn bump(m: &mut BTreeMap<String, u64>, k: &str) {
    *m.entry(k.to_string()).or_default() += 1;
}

fn lit(v: &Val) -> String {
    match v {
        Val::I(x) => x.to_string(),
        Val::S(s) => format!("'{s}'"),
        Val::N => "NULL".into(),
    }
}

fn val_for(ty: Ty, seed: u32, j: usize) -> Val {
    let h = (seed as i64).wrapping_mul(31).wrapping_add(j as i64 * 7);
    match ty {
        Ty::I64 | Ty::I32 => Val::I(h % 41 - 20),
        Ty::NI64 => {
            if (seed as usize + j) % 4 == 0 {
                Val::N
            } else {
                Val::I(h % 41 - 20)
            }
        }
        Ty::Str | Ty::LcStr => Val::S(format!("s{}", h % 21)),
    }
}

fn def_from(spec: DefSpec, ty: Ty, e: Engine) -> Def {
    if e == Engine::Summing {
        return if spec.kind == 0 { Def::None } else { Def::Const(Val::I(0)) };
    }
    match spec.kind {
        0 => Def::None,
        1 => Def::Const(if ty.is_str() { Val::S(format!("d{}", spec.c)) } else { Val::I(spec.c) }),
        2 => Def::KMul(spec.c, ty.is_str()),
        _ => {
            if ty == Ty::NI64 {
                Def::Const(Val::N)
            } else {
                Def::None
            }
        }
    }
}

fn and3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(false), _) | (_, Some(false)) => Some(false),
        (Some(true), Some(true)) => Some(true),
        _ => None,
    }
}
fn or3(a: Option<bool>, b: Option<bool>) -> Option<bool> {
    match (a, b) {
        (Some(true), _) | (_, Some(true)) => Some(true),
        (Some(false), Some(false)) => Some(false),
        _ => None,
    }
}

/// multiset difference report
fn diff(actual: &[String], expected: &[String]) -> String {
    let mut a: BTreeMap<&str, i64> = BTreeMap::new();
    for l in actual {
        *a.entry(l).or_default() += 1;
    }
    for l in expected {
        *a.entry(l).or_default() -= 1;
    }
    let extra: Vec<String> = a.iter().filter(|(_, c)| **c > 0).map(|(l, c)| format!("  + {l} (x{c})")).take(12).collect();
    let missing: Vec<String> = a.iter().filter(|(_, c)| **c < 0).map(|(l, c)| format!("  - {l} (x{})", -c)).take(12).collect();
    format!("actual {} rows, expected {} rows\nunexpected:\n{}\nmissing:\n{}", actual.len(), expected.len(), extra.join("\n"), missing.join("\n"))
}

/// multiset containment: every line of `small` is in `big` (with multiplicity)
fn contains(big: &[String], small: &[String]) -> bool {
    let mut a: BTreeMap<&str, i64> = BTreeMap::new();
    for l in big {
        *a.entry(l).or_default() += 1;
    }
    for l in small {
        let c = a.entry(l).or_default();
        *c -= 1;
        if *c < 0 {
            return false;
        }
    }
    true
}

struct Ex<'a> {
    ch: Option<&'a Ch>,
    m: Model,
    cfg: Cfg,
    log: Vec<String>,
    st: &'a mut Stats,
    merges_stopped: bool,
    /// executed inserts: sql, rows, dedup id, collapse-on-insert, schema signature
    inserts: Vec<(String, Vec<Row>, Option<String>, bool, String)>,
    sel_counter: i32,
    /// names of dropped / renamed-away columns (AddColumn may reuse them)
    freed: Vec<String>,
    /// names whose old data survives in detached parts (see AddColumn)
    stale: std::collections::HashSet<String>,
    step: usize,
    last_op: &'static str,
}

impl<'a> Ex<'a> {
    fn script(&self) -> String {
        let mut s = String::from("-- p09_stateful case (ClickHouse 27.1 master); statements in order\n");
        s.push_str(&format!("CREATE DATABASE IF NOT EXISTS {DB};\n"));
        for l in &self.log {
            s.push_str(l);
            s.push_str(";\n");
        }
        s
    }

    fn classify(&mut self, e: &ChErr, class: &'static str, sql: &str) -> Fail {
        let ch = self.ch.unwrap();
        let script = self.script();
        match ch.bug_signature(e) {
            Some(s) if s == "crash" => {
                let tail = ch.server_log_tail(30);
                ch.ensure_up();
                Fail { class: "crash", sig: "crash".into(), msg: format!("server died on: {sql}\n{tail}"), script }
            }
            Some(s) if s == "hang" => Fail { class: "hang", sig: "hang".into(), msg: format!("no answer: {sql}"), script },
            Some(s) => Fail { class: "logical_error", sig: s, msg: format!("{sql}\n{}", e.msg()), script },
            None => {
                let code = e.code().unwrap_or(-1);
                // environment limits, not semantics: count and stop the case
                if [252, 241, 159, 202].contains(&code) {
                    return Fail { class: "masked", sig: format!("masked_code_{code}"), msg: e.msg().to_string(), script };
                }
                Fail { class, sig: format!("{class}__{}__{}", self.last_op, msg_words(e.msg())), msg: format!("{sql}\n{}", e.msg()), script }
            }
        }
    }

    fn exec(&mut self, sql: String) -> Result<String, Fail> {
        self.log.push(sql.clone());
        self.st.statements += 1;
        let Some(ch) = self.ch else { return Ok(String::new()) };
        let t = Instant::now();
        let r = ch.q(&sql);
        self.st.ms_ops += t.elapsed().as_millis() as u64;
        match r {
            Ok(s) => Ok(s),
            Err(e) => Err(self.classify(&e, "op_error", &sql)),
        }
    }

    /// partition commands refuse to run while the partition has unapplied patch parts (code 344,
    /// SUPPORT_IS_DISABLED, the message says to run APPLY PATCHES first): do that and retry
    fn exec_patch_guarded(&mut self, sql: String, table: &str, p: u8) -> Result<String, Fail> {
        match self.exec(sql.clone()) {
            Err(f) if f.class == "op_error" && f.msg.contains("unapplied patch parts") => {
                bump(&mut self.st.masked, &format!("patch_guard_{}", self.last_op));
                self.log.pop();
                self.exec(format!("ALTER TABLE {table} APPLY PATCHES IN PARTITION ID '{p}' SETTINGS mutations_sync = 2"))?;
                self.exec(sql)
            }
            r => r,
        }
    }

    fn read(&mut self, sql: &str) -> Result<Option<String>, Fail> {
        self.st.reads += 1;
        let Some(ch) = self.ch else { return Ok(None) };
        let t = Instant::now();
        let r = ch.q(sql);
        self.st.ms_reads += t.elapsed().as_millis() as u64;
        match r {
            Ok(s) => Ok(Some(s)),
            Err(e) if e.code() == Some(10) && sql.contains("query_plan_optimize_lazy_final = 1") => {
                // finding 1 (triaged): lazy FINAL over a level-0 part with a patch part loses its columns
                bump(&mut self.st.masked, "known_lazy_final_not_found_column");
                Ok(None)
            }
            Err(e) => Err(self.classify(&e, "read_error", sql)),
        }
    }

    fn fail(&self, class: &'static str, sql: &str, detail: String) -> Fail {
        let mut script = self.script();
        script.push_str(&format!("-- failing check ({class}) after step {} ({}):\n{sql};\n", self.step, self.last_op));
        for l in detail.lines() {
            script.push_str(&format!("-- {l}\n"));
        }
        Fail { class, sig: format!("{class}__{}__{}", self.m.engine.name(), self.last_op), msg: format!("{sql}\n{detail}"), script }
    }

    /// compare a read with the expected multiset of lines
    fn cmp(&mut self, class: &'static str, sql: &str, expected: Vec<String>) -> Result<(), Fail> {
        bump(&mut self.st.checks, class);
        let Some(a) = self.read(sql)? else { return Ok(()) };
        let a = sorted_lines(&a);
        if a != expected {
            // known bug https://github.com/ClickHouse/ClickHouse/issues/133310: with a skip index, FINAL on
            // SummingMergeTree drops keys whose summed value passes the filter while no single row does
            if self.m.engine == Engine::Summing && self.cfg.skip_index && sql.contains(" WHERE ") && sql.contains(" FINAL") {
                bump(&mut self.st.masked, "known_133310_summing_final_skip_index");
                return Ok(());
            }
            let d = diff(&a, &expected);
            return Err(self.fail(class, sql, d));
        }
        Ok(())
    }

    fn fin(&self) -> &'static str {
        if self.m.engine == Engine::Merge { "" } else { " FINAL" }
    }

    fn ensure_merges(&mut self) -> Result<(), Fail> {
        if self.merges_stopped {
            self.exec(format!("SYSTEM START MERGES {T}"))?;
            self.merges_stopped = false;
        }
        Ok(())
    }

    fn ex_col(&self, j: usize) -> Option<usize> {
        if self.m.cols.is_empty() { None } else { Some(j % self.m.cols.len()) }
    }

    fn pred_sql(&self, p: &Pred) -> String {
        match p {
            Pred::True => "1".into(),
            Pred::KMod(m, r) => format!("k % {m} = {r}"),
            Pred::KIn(v) => format!("k IN ({})", v.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(", ")),
            Pred::KLt(c) => format!("k < {c}"),
            Pred::PEq(x) => format!("p = {x}"),
            Pred::VLt(c) => format!("v < {c}"),
            Pred::VMod(m, r) => format!("v % {m} = {r}"),
            Pred::ExEq(j, x) => match self.ex_col(*j) {
                None => "0".into(),
                Some(j) => {
                    let c = &self.m.cols[j];
                    if c.ty.is_str() { format!("{} = 's{x}'", c.name) } else { format!("{} = {x}", c.name) }
                }
            },
            Pred::ExNull(j) => match self.ex_col(*j) {
                None => "0".into(),
                Some(j) => format!("isNull({})", self.m.cols[j].name),
            },
            Pred::Not(a) => format!("NOT ({})", self.pred_sql(a)),
            Pred::And(a, b) => format!("({}) AND ({})", self.pred_sql(a), self.pred_sql(b)),
            Pred::Or(a, b) => format!("({}) OR ({})", self.pred_sql(a), self.pred_sql(b)),
        }
    }

    fn pred_eval(&self, p: &Pred, r: &Row) -> Option<bool> {
        match p {
            Pred::True => Some(true),
            Pred::KMod(m, rr) => Some(r.k % m == *rr),
            Pred::KIn(v) => Some(v.contains(&r.k)),
            Pred::KLt(c) => Some(r.k < *c),
            Pred::PEq(x) => Some(r.p == *x),
            Pred::VLt(c) => Some(r.v < *c),
            Pred::VMod(m, rr) => Some(r.v % m == *rr),
            Pred::ExEq(j, x) => match self.ex_col(*j) {
                None => Some(false),
                Some(j) => match self.m.cell(r, j) {
                    Val::N => None,
                    Val::I(y) => Some(y == *x),
                    Val::S(s) => Some(s == format!("s{x}")),
                },
            },
            Pred::ExNull(j) => match self.ex_col(*j) {
                None => Some(false),
                Some(j) => Some(self.m.cell(r, j) == Val::N),
            },
            Pred::Not(a) => self.pred_eval(a, r).map(|b| !b),
            Pred::And(a, b) => and3(self.pred_eval(a, r), self.pred_eval(b, r)),
            Pred::Or(a, b) => or3(self.pred_eval(a, r), self.pred_eval(b, r)),
        }
    }

    /// updatable column: 0 = v, else an extra column
    fn upd_target(&self, col: usize) -> (String, Ty, Option<usize>) {
        let n = 1 + self.m.cols.len();
        match col % n {
            0 => ("v".into(), Ty::I64, None),
            i => (self.m.cols[i - 1].name.clone(), self.m.cols[i - 1].ty, Some(i - 1)),
        }
    }

    fn uexpr_sql(e: UExpr, name: &str, ty: Ty) -> String {
        if ty.is_str() {
            match e {
                UExpr::Const(c) => format!("'u{c}'"),
                UExpr::SelfAdd(_) => format!("concat({name}, 'x')"),
                UExpr::Mul(_) => format!("concat({name}, 'y')"),
                UExpr::KMul(m) => format!("toString(k * {m})"),
                UExpr::NullConst => "''".into(),
            }
        } else {
            match e {
                UExpr::Const(c) => c.to_string(),
                UExpr::SelfAdd(c) => format!("{name} + {c}"),
                UExpr::Mul(c) => format!("{name} * {c}"),
                UExpr::KMul(m) => format!("k * {m}"),
                UExpr::NullConst => if ty == Ty::NI64 { "NULL".into() } else { "0".into() },
            }
        }
    }

    fn uexpr_eval(e: UExpr, ty: Ty, cur: &Val, k: i32) -> Val {
        if ty.is_str() {
            let s = match cur {
                Val::S(s) => s.clone(),
                other => other.tsv(),
            };
            return Val::S(match e {
                UExpr::Const(c) => format!("u{c}"),
                UExpr::SelfAdd(_) => format!("{s}x"),
                UExpr::Mul(_) => format!("{s}y"),
                UExpr::KMul(m) => (k as i64 * m).to_string(),
                UExpr::NullConst => String::new(),
            });
        }
        let r = match (e, cur) {
            (UExpr::Const(c), _) => Val::I(c),
            (UExpr::SelfAdd(_) | UExpr::Mul(_), Val::N) => Val::N,
            (UExpr::SelfAdd(c), v) => Val::I(v.int().wrapping_add(c)),
            (UExpr::Mul(c), v) => Val::I(v.int().wrapping_mul(c)),
            (UExpr::KMul(m), _) => Val::I(k as i64 * m),
            (UExpr::NullConst, _) => if ty == Ty::NI64 { Val::N } else { Val::I(0) },
        };
        ty.conv(&r)
    }

    /// apply `SET col = e WHERE pred [IN PARTITION part]` to a set of rows
    fn update_rows(&self, rows: &mut [Row], col: usize, e: UExpr, pred: &Pred, part: Option<u8>) {
        let (_, ty, idx) = self.upd_target(col);
        let hits: Vec<bool> = rows.iter().map(|r| part.map_or(true, |p| r.p == p) && self.pred_eval(pred, r) == Some(true)).collect();
        for (r, hit) in rows.iter_mut().zip(hits) {
            if !hit {
                continue;
            }
            match idx {
                None => r.v = Self::uexpr_eval(e, Ty::I64, &Val::I(r.v), r.k).int(),
                Some(j) => {
                    let cur = self.m.cell(r, j);
                    r.ex[j] = Some(Self::uexpr_eval(e, ty, &cur, r.k));
                }
            }
        }
    }

    fn schema_sig(&self) -> String {
        format!("{:?}", self.m.cols)
    }

    fn row_values(&self, r: &Row, with_extras: bool) -> String {
        let mut f = vec![r.k.to_string(), r.p.to_string(), r.v.to_string()];
        match self.m.engine {
            Engine::Replacing => {
                f.push(r.ver.to_string());
                f.push(r.del.to_string());
            }
            Engine::Collapsing => f.push(r.sign.to_string()),
            _ => {}
        }
        if with_extras {
            for j in 0..self.m.cols.len() {
                f.push(lit(&self.m.cell(r, j)));
            }
        }
        format!("({})", f.join(", "))
    }

    fn insert_cols(&self, with_extras: bool) -> String {
        let mut v: Vec<String> = self.m.base_cols().iter().map(|s| s.to_string()).collect();
        if with_extras {
            v.extend(self.m.cols.iter().map(|c| c.name.clone()));
        }
        v.join(", ")
    }

    /// rows of an insert, resolved against the current state (key de-duplication for the
    /// replacing/collapsing engines, the collapsing state/cancel protocol, extra column values)
    fn build_rows(&self, specs: &[RowSpec], omit: bool, force_p: Option<u8>, protocol: bool) -> Vec<Row> {
        let mut seen = std::collections::HashSet::new();
        let mut out = vec![];
        for rs in specs {
            let p = force_p.unwrap_or(rs.p);
            let k = rs.k;
            if matches!(self.m.engine, Engine::Replacing | Engine::Collapsing) && !seen.insert((p, k)) {
                continue;
            }
            let mut r = Row {
                k,
                p,
                v: rs.v,
                ver: rs.ver,
                del: if self.m.engine == Engine::Replacing { rs.del as u8 } else { 0 },
                sign: 1,
                seq: 0,
                ex: vec![],
            };
            let mut state = None;
            if self.m.engine == Engine::Collapsing && protocol {
                state = self.m.collapsing_state(p, k);
                if let Some(s) = &state {
                    r.v = s.v;
                    r.sign = -1;
                }
            }
            for (j, c) in self.m.cols.iter().enumerate() {
                let v = if omit {
                    c.def.value(c.ty, k)
                } else if let Some(s) = &state {
                    self.m.cell(s, j)
                } else {
                    val_for(c.ty, rs.seed, j)
                };
                r.ex.push(Some(v));
            }
            out.push(r);
        }
        out
    }

    fn create(&mut self) -> Result<(), Fail> {
        let e = self.cfg.engine;
        for (ty, d) in self.cfg.init_extras.clone() {
            let name = format!("c{}", self.m.next_col);
            self.m.next_col += 1;
            self.m.cols.push(Col { name, ty, def: def_from(d, ty, e) });
        }
        let mut cols = vec!["k Int32".to_string(), "p UInt8".into(), "v Int64".into()];
        match e {
            Engine::Replacing => {
                cols.push("ver UInt32".into());
                cols.push("del UInt8".into());
            }
            Engine::Collapsing => cols.push("sign Int8".into()),
            _ => {}
        }
        for c in &self.m.cols {
            cols.push(format!("{} {}{}", c.name, c.ty.sql(), c.def.sql()));
        }
        if self.cfg.skip_index {
            cols.push("INDEX iv_minmax v TYPE minmax GRANULARITY 1".into());
            cols.push("INDEX iv_set v TYPE set(8) GRANULARITY 1".into());
        }
        let engine = match e {
            Engine::Merge => "MergeTree",
            Engine::Replacing => "ReplacingMergeTree(ver, del)",
            Engine::Summing => "SummingMergeTree",
            Engine::Collapsing => "CollapsingMergeTree(sign)",
        };
        let mut settings = vec![format!("index_granularity = {}", self.cfg.gran), format!("min_bytes_for_wide_part = {}", if self.cfg.wide { 0 } else { 1_000_000_000 })];
        if self.cfg.block_cols {
            settings.push("enable_block_number_column = 1".into());
            settings.push("enable_block_offset_column = 1".into());
        }
        if self.cfg.window {
            settings.push("non_replicated_deduplication_window = 1000".into());
        }
        if self.cfg.cleanup {
            settings.push("allow_experimental_replacing_merge_with_cleanup = 1".into());
        }
        self.exec(format!("DROP TABLE IF EXISTS {T} SYNC"))?;
        self.exec(format!("DROP TABLE IF EXISTS {T2} SYNC"))?;
        self.exec(format!(
            "CREATE TABLE {T} ({}) ENGINE = {engine} PARTITION BY p ORDER BY (p, k) SETTINGS {}",
            cols.join(", "),
            settings.join(", ")
        ))?;
        if self.cfg.stop_merges {
            self.exec(format!("SYSTEM STOP MERGES {T}"))?;
            self.merges_stopped = true;
        }
        Ok(())
    }

    fn wait_mutations(&mut self) -> Result<(), Fail> {
        let Some(ch) = self.ch else { return Ok(()) };
        let sql = format!("SELECT count(), any(latest_fail_reason) FROM system.mutations WHERE database = '{DB}' AND table = 't' AND NOT is_done");
        let t0 = Instant::now();
        loop {
            let r = ch.q(&sql).map_err(|e| self.classify(&e, "read_error", &sql))?;
            let mut it = r.trim().split('\t');
            let n: u64 = it.next().unwrap_or("0").parse().unwrap_or(0);
            let reason = it.next().unwrap_or("").to_string();
            if n == 0 {
                return Ok(());
            }
            if !reason.is_empty() {
                let mut f = self.fail("mutation_failed", &sql, reason.clone());
                f.sig = format!("mutation_failed__{}__{}", self.last_op, msg_words(&reason));
                return Err(f);
            }
            if t0.elapsed() > Duration::from_secs(30) {
                return Err(self.fail("hang", &sql, "mutation not done after 30 s".into()));
            }
            std::thread::sleep(Duration::from_millis(30));
        }
    }

    fn apply(&mut self, op: &Op) -> Result<(), Fail> {
        let e = self.m.engine;
        let noop = |s: &mut Self| bump(&mut s.st.noops, op.kind());
        match op {
            Op::Insert(ins) => {
                let rows = self.build_rows(&ins.rows, ins.omit, None, true);
                let cols = self.insert_cols(!ins.omit);
                let vals: Vec<String> = rows.iter().map(|r| self.row_values(r, !ins.omit)).collect();
                let vals = vals.join(", ");
                let mut set = vec![];
                if ins.async_ {
                    set.push("async_insert = 1, wait_for_async_insert = 1, async_insert_busy_timeout_min_ms = 5, async_insert_busy_timeout_max_ms = 20".to_string());
                }
                if let Some(t) = ins.token {
                    set.push(format!("insert_deduplication_token = 'tok{t}'"));
                }
                if !ins.ooi {
                    set.push("optimize_on_insert = 0".into());
                }
                let set = if set.is_empty() { String::new() } else { format!(" SETTINGS {}", set.join(", ")) };
                let sql = format!("INSERT INTO {T} ({cols}){set} VALUES {vals}");
                let id = match ins.token {
                    Some(t) => format!("tok{t}"),
                    None => format!("v|{cols}|{vals}"),
                };
                if self.dedup_uncertain_hit(&rows, &Some(id.clone())) {
                    return Ok(());
                }
                self.exec(sql.clone())?;
                self.m.insert(rows.clone(), Some(id.clone()), ins.ooi);
                let sig = self.schema_sig();
                self.inserts.push((sql, rows, Some(id), ins.ooi, sig));
            }
            Op::InsertSelect { n, kmod, a, order_all, token, small_blocks, ooi } => {
                self.sel_counter += 1;
                let base = 100_000 * self.sel_counter;
                let small = *small_blocks && !self.cfg.window;
                let mut rows = Vec::with_capacity(*n as usize);
                for i in 0..*n as i64 {
                    let k = if e == Engine::Collapsing { base + i as i32 } else { (i % *kmod as i64) as i32 };
                    let v = if e == Engine::Summing { (i * a) % 97 + 1 } else { (i * a) % 97 - 48 };
                    let mut r = Row { k, p: (i % 3) as u8, v, ver: 0, del: 0, sign: 1, seq: 0, ex: vec![] };
                    if e == Engine::Replacing {
                        r.ver = i as u32;
                        r.del = (i % 11 == 0) as u8;
                    }
                    for c in &self.m.cols {
                        r.ex.push(Some(c.def.value(c.ty, k)));
                    }
                    rows.push(r);
                }
                let kexpr = if e == Engine::Collapsing { format!("toInt32({base} + number)") } else { format!("toInt32(number % {kmod})") };
                let vexpr = if e == Engine::Summing { format!("toInt64(number * {a} % 97) + 1") } else { format!("toInt64(number * {a} % 97) - 48") };
                let mut sel = vec![kexpr, "toUInt8(number % 3)".into(), vexpr];
                match e {
                    Engine::Replacing => {
                        sel.push("toUInt32(number)".into());
                        sel.push("toUInt8(number % 11 = 0)".into());
                    }
                    Engine::Collapsing => sel.push("toInt8(1)".into()),
                    _ => {}
                }
                let mut set = vec![];
                if small {
                    set.push("max_block_size = 4000, min_insert_block_size_rows = 4000, min_insert_block_size_bytes = 0".to_string());
                }
                if let Some(t) = token {
                    set.push(format!("insert_deduplication_token = 'tok{t}'"));
                }
                if !ooi {
                    set.push("optimize_on_insert = 0".into());
                }
                let set = if set.is_empty() { String::new() } else { format!(" SETTINGS {}", set.join(", ")) };
                let cols = self.insert_cols(false);
                let sql = format!(
                    "INSERT INTO {T} ({cols}){set} SELECT {} FROM numbers({n}){}",
                    sel.join(", "),
                    if *order_all { " ORDER BY ALL" } else { "" }
                );
                // INSERT SELECT is deduplicated only when stable (ORDER BY ALL) or with a token
                // (docs: deduplicate_insert_select = enable_when_possible)
                let id = match (token, order_all) {
                    (Some(t), _) => Some(format!("tok{t}")),
                    (None, true) => {
                        let mut sorted = rows.clone();
                        sorted.sort_by_key(|r| (r.k, r.p, r.v, r.ver, r.del, r.sign));
                        let vals: Vec<String> = sorted.iter().map(|r| self.row_values(r, false)).collect();
                        Some(format!("v|{cols}|{}", vals.join(", ")))
                    }
                    (None, false) => None,
                };
                if self.dedup_uncertain_hit(&rows, &id) {
                    return Ok(());
                }
                self.exec(sql.clone())?;
                let collapse = *ooi && !small;
                self.m.insert(rows.clone(), id.clone(), collapse);
                let sig = self.schema_sig();
                self.inserts.push((sql, rows, id, collapse, sig));
            }
            Op::Burst(specs) => {
                for rs in specs {
                    let rows = self.build_rows(std::slice::from_ref(rs), false, None, true);
                    let cols = self.insert_cols(true);
                    let vals = self.row_values(&rows[0], true);
                    let sql = format!("INSERT INTO {T} ({cols}) VALUES {vals}");
                    let id = Some(format!("v|{cols}|{vals}"));
                    if self.dedup_uncertain_hit(&rows, &id) {
                        continue;
                    }
                    self.exec(sql)?;
                    self.m.insert(rows, id, true);
                }
            }
            Op::RepeatInsert(j) => {
                if self.inserts.is_empty() || e == Engine::Collapsing {
                    noop(self);
                    return Ok(());
                }
                let (sql, rows, id, collapse, sig) = self.inserts[j % self.inserts.len()].clone();
                if sig != self.schema_sig() {
                    noop(self);
                    return Ok(());
                }
                if self.dedup_uncertain_hit(&rows, &id) {
                    return Ok(());
                }
                self.exec(sql)?;
                self.m.insert(rows, id, collapse);
            }
            Op::LwDelete { pred, lw, part } => {
                let patch = *lw && self.cfg.block_cols && e != Engine::Summing;
                if !patch {
                    self.ensure_merges()?;
                }
                let inp = part.map(|p| format!(" IN PARTITION {p}")).unwrap_or_default();
                let set = if *lw { " SETTINGS lightweight_delete_mode = 'lightweight_update'" } else { "" };
                self.exec(format!("DELETE FROM {T}{inp} WHERE {}{set}", self.pred_sql(pred)))?;
                let keep: Vec<bool> = self.m.rows.iter().map(|r| !(part.map_or(true, |p| r.p == p) && self.pred_eval(pred, r) == Some(true))).collect();
                let mut it = keep.into_iter();
                self.m.rows.retain(|_| it.next().unwrap());
            }
            Op::LwUpdate { col, e: ue, pred, part, col2 } => {
                if !self.cfg.block_cols || e == Engine::Summing {
                    noop(self);
                    return Ok(());
                }
                let mut sets = vec![(*col, *ue)];
                if let Some((c2, e2)) = col2 {
                    if self.upd_target(*c2).0 != self.upd_target(*col).0 {
                        sets.push((*c2, *e2));
                    }
                }
                let assigns: Vec<String> = sets
                    .iter()
                    .map(|(c, ue)| {
                        let (name, ty, _) = self.upd_target(*c);
                        format!("{name} = {}", Self::uexpr_sql(*ue, &name, ty))
                    })
                    .collect();
                let inp = part.map(|p| format!(" IN PARTITION {p}")).unwrap_or_default();
                self.exec(format!("UPDATE {T} SET {}{inp} WHERE {}", assigns.join(", "), self.pred_sql(pred)))?;
                // all assignments see the old row
                let old = self.m.rows.clone();
                let mut rows = std::mem::take(&mut self.m.rows);
                for (c, ue) in &sets {
                    let mut upd = old.clone();
                    self.update_rows(&mut upd, *c, *ue, pred, *part);
                    let (_, _, idx) = self.upd_target(*c);
                    for (r, u) in rows.iter_mut().zip(upd) {
                        match idx {
                            None => r.v = u.v,
                            Some(j) => r.ex[j] = u.ex[j].clone(),
                        }
                    }
                }
                self.m.rows = rows;
            }
            Op::AlterUpdate { col, e: ue, pred, sync, lw, part } => {
                self.ensure_merges()?;
                let (name, ty, _) = self.upd_target(*col);
                let inp = part.map(|p| format!(" IN PARTITION {p}")).unwrap_or_default();
                let mut set = vec![format!("mutations_sync = {}", if *sync { 2 } else { 0 })];
                if *lw {
                    set.push("alter_update_mode = 'lightweight'".into());
                }
                self.exec(format!(
                    "ALTER TABLE {T} UPDATE {name} = {}{inp} WHERE {} SETTINGS {}",
                    Self::uexpr_sql(*ue, &name, ty),
                    self.pred_sql(pred),
                    set.join(", ")
                ))?;
                let mut rows = std::mem::take(&mut self.m.rows);
                self.update_rows(&mut rows, *col, *ue, pred, *part);
                self.m.rows = rows;
                if !*sync {
                    self.check_onfly()?;
                    self.wait_mutations()?;
                }
            }
            Op::AlterDelete { pred, sync, part } => {
                self.ensure_merges()?;
                let inp = part.map(|p| format!(" IN PARTITION {p}")).unwrap_or_default();
                self.exec(format!("ALTER TABLE {T} DELETE{inp} WHERE {} SETTINGS mutations_sync = {}", self.pred_sql(pred), if *sync { 2 } else { 0 }))?;
                let keep: Vec<bool> = self.m.rows.iter().map(|r| !(part.map_or(true, |p| r.p == p) && self.pred_eval(pred, r) == Some(true))).collect();
                let mut it = keep.into_iter();
                self.m.rows.retain(|_| it.next().unwrap());
                if !*sync {
                    self.check_onfly()?;
                    self.wait_mutations()?;
                }
            }
            Op::Optimize { part, dedup } => {
                self.ensure_merges()?;
                let dd = *dedup && e == Engine::Merge;
                let cleanup = *dedup && e == Engine::Replacing && self.cfg.cleanup;
                let pp = part.map(|p| format!(" PARTITION {p}")).unwrap_or_default();
                // a no-op OPTIMIZE is silent by default (docs: "If OPTIMIZE does not perform a merge for any
                // reason, it does not notify the client"): make it visible and keep the model unchanged then
                match self.exec(format!("OPTIMIZE TABLE {T}{pp} FINAL{}{} SETTINGS optimize_throw_if_noop = 1", if dd { " DEDUPLICATE" } else { "" }, if cleanup { " CLEANUP" } else { "" })) {
                    Err(f) if f.class == "op_error" && f.msg.contains("CANNOT_ASSIGN_OPTIMIZE") => {
                        bump(&mut self.st.masked, &format!("optimize_noop__{}", msg_words(f.msg.lines().nth(1).unwrap_or(""))));
                        return Ok(());
                    }
                    r => {
                        r?;
                    }
                }
                let (inside, mut rest): (Vec<Row>, Vec<Row>) = std::mem::take(&mut self.m.rows).into_iter().partition(|r| part.map_or(true, |p| r.p == p));
                let mut merged = self.m.collapse(&inside);
                if cleanup {
                    merged.retain(|r| r.del == 0);
                }
                if dd {
                    let mut seen = std::collections::HashSet::new();
                    merged.retain(|r| seen.insert(self.m.render(r)));
                }
                rest.extend(merged);
                self.m.rows = rest;
                if part.is_none() && e != Engine::Merge {
                    // one part per partition now: the raw (non-FINAL) rows are exactly the merged rows
                    let sql = format!("SELECT {} FROM {T}", self.m.col_list());
                    let exp = self.m.lines(&self.m.rows);
                    self.cmp("mismatch_raw", &sql, exp)?;
                }
            }
            Op::Truncate => {
                self.exec(format!("TRUNCATE TABLE {T}"))?;
                self.m.rows.clear();
                self.m.drop_dedup(None);
            }
            Op::DetachPartition(p) => {
                self.exec_patch_guarded(format!("ALTER TABLE {T} DETACH PARTITION {p}"), T, *p)?;
                let (out, keep): (Vec<Row>, Vec<Row>) = std::mem::take(&mut self.m.rows).into_iter().partition(|r| r.p == *p);
                self.m.rows = keep;
                self.m.detached.extend(out);
                self.m.drop_dedup(Some(*p));
            }
            Op::AttachPartition(p) => {
                self.exec(format!("ALTER TABLE {T} ATTACH PARTITION {p}"))?;
                let (back, keep): (Vec<Row>, Vec<Row>) = std::mem::take(&mut self.m.detached).into_iter().partition(|r| r.p == *p);
                self.m.detached = keep;
                let back = self.m.reseq(back);
                self.m.rows.extend(back);
            }
            Op::DropPartition(p) => {
                self.exec_patch_guarded(format!("ALTER TABLE {T} DROP PARTITION {p}"), T, *p)?;
                self.m.rows.retain(|r| r.p != *p);
                self.m.drop_dedup(Some(*p));
            }
            Op::DropDetached(p) => {
                self.exec(format!("ALTER TABLE {T} DROP DETACHED PARTITION {p} SETTINGS allow_drop_detached = 1"))?;
                self.m.detached.retain(|r| r.p != *p);
            }
            Op::ReplaceFrom { p, rows: specs, attach, upd } => {
                let mut rows = self.build_rows(specs, false, Some(*p), false);
                self.exec(format!("DROP TABLE IF EXISTS {T2} SYNC"))?;
                self.exec(format!("CREATE TABLE {T2} AS {T}"))?;
                let vals: Vec<String> = rows.iter().map(|r| self.row_values(r, true)).collect();
                self.exec(format!("INSERT INTO {T2} ({}) VALUES {}", self.insert_cols(true), vals.join(", ")))?;
                for (i, r) in rows.iter_mut().enumerate() {
                    r.seq = i as u64;
                }
                if e != Engine::Merge {
                    rows = self.m.collapse(&rows);
                }
                if let (Some(ue), true, false) = (upd, self.cfg.block_cols, e == Engine::Summing) {
                    self.exec(format!("UPDATE {T2} SET v = {} WHERE 1", Self::uexpr_sql(*ue, "v", Ty::I64)))?;
                    self.update_rows(&mut rows, 0, *ue, &Pred::True, None);
                }
                self.exec_patch_guarded(format!("ALTER TABLE {T} {} PARTITION {p} FROM {T2}", if *attach { "ATTACH" } else { "REPLACE" }), T2, *p)?;
                self.exec(format!("DROP TABLE {T2} SYNC"))?;
                if !*attach {
                    self.m.rows.retain(|r| r.p != *p);
                    self.m.drop_dedup(Some(*p));
                }
                let rows = self.m.reseq(rows);
                self.m.rows.extend(rows);
            }
            Op::MoveRoundTrip(p) => {
                self.exec(format!("DROP TABLE IF EXISTS {T2} SYNC"))?;
                self.exec(format!("CREATE TABLE {T2} AS {T}"))?;
                self.exec_patch_guarded(format!("ALTER TABLE {T} MOVE PARTITION {p} TO TABLE {T2}"), T, *p)?;
                let (moved, keep): (Vec<Row>, Vec<Row>) = std::mem::take(&mut self.m.rows).into_iter().partition(|r| r.p == *p);
                self.m.rows = keep;
                self.m.drop_dedup(Some(*p));
                let mut tmp = self.m.clone();
                tmp.rows = moved.clone();
                let exp = tmp.lines(&tmp.final_view());
                let sql = format!("SELECT {} FROM {T2}{} ORDER BY ALL", self.m.col_list(), self.fin());
                self.cmp("mismatch_t2", &sql, exp)?;
                self.exec_patch_guarded(format!("ALTER TABLE {T2} MOVE PARTITION {p} TO TABLE {T}"), T2, *p)?;
                self.exec(format!("DROP TABLE {T2} SYNC"))?;
                let moved = self.m.reseq(moved);
                self.m.rows.extend(moved);
            }
            Op::AddColumn { ty, def, reuse } => {
                // known bug https://github.com/ClickHouse/ClickHouse/issues/135269: a part detached while its
                // column was dropped (or renamed away) still carries the old data under that name, and a later
                // ADD COLUMN of the same name re-exposes it: do not reuse such names
                let stale = matches!((reuse, self.freed.last()), (true, Some(n)) if self.stale.contains(n));
                if stale {
                    bump(&mut self.st.masked, "known_135269_readd_name_of_column_dropped_with_detached_parts");
                }
                let name = match (reuse, self.freed.last()) {
                    (true, Some(n)) if !stale && !self.m.cols.iter().any(|c| &c.name == n) => n.clone(),
                    _ => {
                        self.m.next_col += 1;
                        format!("c{}", self.m.next_col - 1)
                    }
                };
                let d = def_from(*def, *ty, e);
                self.exec(format!("ALTER TABLE {T} ADD COLUMN {name} {}{}", ty.sql(), d.sql()))?;
                self.m.cols.push(Col { name, ty: *ty, def: d });
                for r in self.m.rows.iter_mut().chain(self.m.detached.iter_mut()) {
                    r.ex.push(None);
                }
            }
            Op::DropColumn(j) => {
                let Some(j) = self.ex_col(*j) else {
                    noop(self);
                    return Ok(());
                };
                self.ensure_merges()?;
                self.exec(format!("ALTER TABLE {T} DROP COLUMN {}", self.m.cols[j].name))?;
                let c = self.m.cols.remove(j);
                if !self.m.detached.is_empty() {
                    self.stale.insert(c.name.clone());
                }
                self.freed.push(c.name);
                for r in self.m.rows.iter_mut().chain(self.m.detached.iter_mut()) {
                    r.ex.remove(j);
                }
            }
            Op::RenameColumn(j) => {
                let Some(j) = self.ex_col(*j) else {
                    noop(self);
                    return Ok(());
                };
                self.ensure_merges()?;
                let new = format!("c{}", self.m.next_col);
                self.m.next_col += 1;
                let old = std::mem::replace(&mut self.m.cols[j].name, new.clone());
                self.exec(format!("ALTER TABLE {T} RENAME COLUMN {old} TO {new}"))?;
                if !self.m.detached.is_empty() {
                    self.stale.insert(old.clone());
                }
                self.freed.push(old);
                // known bug https://github.com/ClickHouse/ClickHouse/issues/123956: a part detached before
                // RENAME COLUMN loses that column's data on re-attach (it reads the default)
                if self.m.detached.iter().any(|r| r.ex[j].is_some()) {
                    bump(&mut self.st.masked, "known_123956_rename_with_detached_parts");
                    for r in self.m.detached.iter_mut() {
                        r.ex[j] = None;
                    }
                }
            }
            Op::ModifyType(j, sel) => {
                let Some(j) = self.ex_col(*j) else {
                    noop(self);
                    return Ok(());
                };
                let targets = self.m.cols[j].ty.targets(e == Engine::Summing);
                if targets.is_empty() {
                    noop(self);
                    return Ok(());
                }
                let t = targets[sel % targets.len()];
                self.ensure_merges()?;
                self.exec(format!("ALTER TABLE {T} MODIFY COLUMN {} {}", self.m.cols[j].name, t.sql()))?;
                // the type-change mutation reads never-stored values as the old type's default and converts
                // them ("values are converted as if the toType functions were applied"): materialize them in
                // active parts; detached parts are not mutated
                let old_vals: Vec<Val> = self.m.rows.iter().map(|r| self.m.cell(r, j)).collect();
                for (r, v) in self.m.rows.iter_mut().zip(old_vals) {
                    r.ex[j] = Some(t.conv(&v));
                }
                self.m.cols[j].ty = t;
                for r in self.m.detached.iter_mut() {
                    if let Some(v) = &r.ex[j] {
                        r.ex[j] = Some(t.conv(v));
                    }
                }
            }
            Op::ModifyDefault(j, spec) => {
                let Some(j) = self.ex_col(*j) else {
                    noop(self);
                    return Ok(());
                };
                let d = def_from(*spec, self.m.cols[j].ty, e);
                if e == Engine::Summing || d == self.m.cols[j].def {
                    noop(self);
                    return Ok(());
                }
                // values never stored follow the default expression on read: materialize them first
                // (docs: "If only the default expression is changed, the query changes metadata only")
                if self.m.rows.iter().any(|r| r.ex[j].is_none()) {
                    if self.m.cols[j].def != Def::None {
                        self.ensure_merges()?;
                        self.exec(format!("ALTER TABLE {T} MATERIALIZE COLUMN {} SETTINGS mutations_sync = 2", self.m.cols[j].name))?;
                        self.materialize(j);
                    } else {
                        noop(self);
                        return Ok(());
                    }
                }
                let name = self.m.cols[j].name.clone();
                if d == Def::None {
                    self.exec(format!("ALTER TABLE {T} MODIFY COLUMN {name} REMOVE DEFAULT"))?;
                } else {
                    self.exec(format!("ALTER TABLE {T} MODIFY COLUMN {name}{}", d.sql()))?;
                }
                self.m.cols[j].def = d;
            }
            Op::MaterializeColumn(j) => {
                let Some(j) = self.ex_col(*j) else {
                    noop(self);
                    return Ok(());
                };
                if self.m.cols[j].def == Def::None {
                    noop(self);
                    return Ok(());
                }
                self.ensure_merges()?;
                self.exec(format!("ALTER TABLE {T} MATERIALIZE COLUMN {} SETTINGS mutations_sync = 2", self.m.cols[j].name))?;
                self.materialize(j);
            }
            Op::ClearColumn(j, p) => {
                let Some(j) = self.ex_col(*j) else {
                    noop(self);
                    return Ok(());
                };
                self.ensure_merges()?;
                self.exec(format!("ALTER TABLE {T} CLEAR COLUMN {} IN PARTITION {p} SETTINGS mutations_sync = 2", self.m.cols[j].name))?;
                for r in self.m.rows.iter_mut() {
                    if r.p == *p {
                        r.ex[j] = None;
                    }
                }
            }
            Op::DetachTable => {
                self.exec(format!("DETACH TABLE {T}"))?;
                self.exec(format!("ATTACH TABLE {T}"))?;
                self.merges_stopped = false;
            }
            Op::StopMerges => {
                self.exec(format!("SYSTEM STOP MERGES {T}"))?;
                self.merges_stopped = true;
            }
            Op::StartMerges => {
                self.exec(format!("SYSTEM START MERGES {T}"))?;
                self.merges_stopped = false;
            }
            Op::ApplyPatches => {
                if !self.cfg.block_cols {
                    noop(self);
                    return Ok(());
                }
                self.ensure_merges()?;
                self.exec(format!("ALTER TABLE {T} APPLY PATCHES SETTINGS mutations_sync = 2"))?;
            }
            Op::ApplyDeletedMask => {
                self.ensure_merges()?;
                self.exec(format!("ALTER TABLE {T} APPLY DELETED MASK SETTINGS mutations_sync = 2"))?;
            }
        }
        Ok(())
    }

    /// an insert that would hit an uncertain deduplication entry (see Model::dedup_uncertain) is skipped
    fn dedup_uncertain_hit(&mut self, rows: &[Row], id: &Option<String>) -> bool {
        let Some(id) = id else { return false };
        if !self.m.window {
            return false;
        }
        let hit = rows.iter().any(|r| self.m.dedup_uncertain(id, r.p));
        if hit {
            bump(&mut self.st.masked, "skip_insert_hitting_dedup_entry_of_emptied_block");
        }
        hit
    }

    fn materialize(&mut self, j: usize) {
        let vals: Vec<Option<Val>> = self.m.rows.iter().map(|r| Some(self.m.cell(r, j))).collect();
        for (r, v) in self.m.rows.iter_mut().zip(vals) {
            r.ex[j] = v;
        }
    }

    /// right after an asynchronous mutation: `apply_mutations_on_fly = 1` must show its effect
    fn check_onfly(&mut self) -> Result<(), Fail> {
        let sql = format!("SELECT {} FROM {T}{} ORDER BY ALL SETTINGS apply_mutations_on_fly = 1", self.m.col_list(), self.fin());
        let exp = self.m.lines(&self.m.final_view());
        self.cmp("mismatch_onfly", &sql, exp)
    }

    fn variant_sql(&self, base_from: &str, rest: &str, cols: &str, v: VK) -> Option<(String, u64)> {
        let fin = self.fin();
        Some(match v {
            VK::S(s) => {
                let set: Vec<String> = s.iter().map(|(k, v)| format!("{k} = {v}")).collect();
                (format!("SELECT {cols} FROM {base_from}{fin}{rest} SETTINGS {}", set.join(", ")), 1)
            }
            VK::Remote => {
                let port = self.ch.map(|c| c.tcp_port()).unwrap_or(19109);
                (format!("SELECT {cols} FROM remote('127.0.0.{{1,2}}:{port}', {DB}, t){fin}{rest}"), 2)
            }
            VK::FinalSetting => {
                if self.m.engine == Engine::Merge {
                    return None;
                }
                (format!("SELECT {cols} FROM {base_from}{rest} SETTINGS final = 1"), 1)
            }
            VK::MergeTf => (format!("SELECT {cols} FROM merge('{DB}', '^t$'){fin}{rest}"), 1),
        })
    }

    fn check(&mut self) -> Result<(), Fail> {
        self.st.steps += 1;
        let cols = self.m.col_list();
        let fin = self.fin();
        let view = self.m.final_view();
        self.st.max_rows = self.st.max_rows.max(view.len() as u64);
        let exp = self.m.lines(&view);
        // 1. full contents
        let sql = format!("SELECT {cols} FROM {T}{fin} ORDER BY ALL");
        self.cmp("mismatch_main", &sql, exp.clone())?;
        // 1b. CHECK TABLE: parts (and patch parts) must be consistent
        let sql = format!("CHECK TABLE {T} SETTINGS check_query_single_value_result = 1");
        // CHECK TABLE reads all data: at the end of a case, and every 5th step on small tables
        let check_now = self.last_op == "final_reattach" || (self.step % 5 == 0 && self.m.rows.len() < 2000);
        if check_now {
            bump(&mut self.st.checks, "check_table");
        }
        if let Some(a) = if check_now { self.read(&sql)? } else { None } {
            if a.trim() != "1" {
                let detail = self.read(&format!("CHECK TABLE {T} SETTINGS check_query_single_value_result = 0"))?.unwrap_or_default();
                return Err(self.fail("check_table", &sql, detail));
            }
        }
        // 1c. a column subset: patches and defaults of one updatable column, without the others
        let n = 1 + self.m.cols.len();
        let (cname, _, cidx) = self.upd_target(self.step * 7 % n);
        let sql = format!("SELECT p, k, {cname} FROM {T}{fin} ORDER BY ALL");
        let mut lines: Vec<String> = view
            .iter()
            .map(|r| format!("{}\t{}\t{}", r.p, r.k, match cidx { None => r.v.to_string(), Some(j) => self.m.cell(r, j).tsv() }))
            .collect();
        lines.sort();
        self.cmp("mismatch_subset", &sql, lines)?;
        // 1d. read in sorting-key order with LIMIT
        let mut keys: Vec<(u8, i32)> = view.iter().map(|r| (r.p, r.k)).collect();
        keys.sort();
        keys.truncate(7);
        let mut lines: Vec<String> = keys.iter().map(|(p, k)| format!("{p}\t{k}")).collect();
        lines.sort();
        let sql = format!("SELECT p, k FROM {T}{fin} ORDER BY p, k LIMIT 7");
        self.cmp("mismatch_order_limit", &sql, lines)?;
        // 2. counts (trivial count, per-partition aggregation)
        let sql = format!("SELECT count() FROM {T}{fin}");
        self.cmp("mismatch_count", &sql, vec![view.len().to_string()])?;
        let px = (self.step % NPART as usize) as u8;
        let sql = format!("SELECT count() FROM {T}{fin} WHERE p = {px}");
        self.cmp("mismatch_count", &sql, vec![view.iter().filter(|r| r.p == px).count().to_string()])?;
        let mut per: BTreeMap<u8, (u64, i64)> = BTreeMap::new();
        for r in &view {
            let e = per.entry(r.p).or_default();
            e.0 += 1;
            e.1 = e.1.wrapping_add(r.v);
        }
        let sql = format!("SELECT p, count(), sum(v) FROM {T}{fin} GROUP BY p ORDER BY p");
        let mut lines: Vec<String> = per.iter().map(|(p, (c, s))| format!("{p}\t{c}\t{s}")).collect();
        lines.sort();
        self.cmp("mismatch_count", &sql, lines)?;
        // 3. a filtered read
        let pred = self.cfg.check_preds[self.step % self.cfg.check_preds.len()].clone();
        let where_ = format!(" WHERE {}", self.pred_sql(&pred));
        let filtered: Vec<Row> = view.iter().filter(|r| self.pred_eval(&pred, r) == Some(true)).cloned().collect();
        let fexp = self.m.lines(&filtered);
        let sql = format!("SELECT {cols} FROM {T}{fin}{where_} ORDER BY ALL");
        self.cmp("mismatch_filter", &sql, fexp.clone())?;
        // 3b. explicit PREWHERE (plain MergeTree; with FINAL it would filter before merging)
        if self.m.engine == Engine::Merge {
            let sql = format!("SELECT {cols} FROM {T} PREWHERE {} ORDER BY ALL", self.pred_sql(&pred));
            self.cmp("mismatch_prewhere", &sql, fexp.clone())?;
        }
        // 4. a read variant (settings / remote / merge()), on both the full and the filtered read
        let (vname, vk) = VARIANTS[self.cfg.variants[self.step % self.cfg.variants.len()] % VARIANTS.len()];
        for (rest, e) in [(String::new(), &exp), (where_.clone(), &fexp)] {
            if let Some((sql, mult)) = self.variant_sql(T, &rest, &cols, vk) {
                let mut ee: Vec<String> = vec![];
                for _ in 0..mult {
                    ee.extend(e.iter().cloned());
                }
                ee.sort();
                bump(&mut self.st.checks, &format!("variant_{vname}"));
                self.cmp("mismatch_variant", &sql, ee)?;
            }
        }
        // 5. engine invariants that hold whatever the background merges did
        match self.m.engine {
            Engine::Merge => {
                let mut keys: Vec<String> = self.m.rows.iter().map(|r| format!("{}\t{}", r.p, r.k)).collect();
                keys.sort();
                for set in ["apply_deleted_mask = 0", "apply_patch_parts = 0"] {
                    let sql = format!("SELECT p, k FROM {T} SETTINGS {set}");
                    bump(&mut self.st.checks, "weak");
                    if let Some(a) = self.read(&sql)? {
                        let a = sorted_lines(&a);
                        if !contains(&a, &keys) {
                            return Err(self.fail("mismatch_weak", &sql, format!("rows lost: {}", diff(&a, &keys))));
                        }
                    }
                }
            }
            Engine::Replacing => {
                let sql = format!("SELECT {cols} FROM {T}");
                bump(&mut self.st.checks, "weak");
                if let Some(a) = self.read(&sql)? {
                    let a = sorted_lines(&a);
                    let raw = self.m.lines(&self.m.rows);
                    let win = self.m.lines(&self.m.collapse(&self.m.rows));
                    if !contains(&raw, &a) {
                        return Err(self.fail("mismatch_weak", &sql, format!("non-FINAL rows not among the inserted versions: {}", diff(&a, &raw))));
                    }
                    if !contains(&a, &win) {
                        return Err(self.fail("mismatch_weak", &sql, format!("latest versions missing without FINAL: {}", diff(&a, &win))));
                    }
                }
            }
            Engine::Summing => {
                let sql = format!("SELECT p, k, sum(v) FROM {T} GROUP BY p, k");
                let lines: Vec<String> = view.iter().map(|r| format!("{}\t{}\t{}", r.p, r.k, r.v)).collect();
                let mut lines = lines;
                lines.sort();
                self.cmp("mismatch_engine", &sql, lines)?;
            }
            Engine::Collapsing => {
                let mut sums: BTreeMap<(u8, i32), i64> = BTreeMap::new();
                for r in &self.m.rows {
                    *sums.entry((r.p, r.k)).or_default() += r.sign as i64;
                }
                if sums.values().all(|s| s.abs() <= 1) {
                    let sql = format!("SELECT p, k, sum(sign) FROM {T} GROUP BY p, k HAVING sum(sign) != 0");
                    let mut lines: Vec<String> = sums.iter().filter(|(_, s)| **s != 0).map(|((p, k), s)| format!("{p}\t{k}\t{s}")).collect();
                    lines.sort();
                    self.cmp("mismatch_engine", &sql, lines)?;
                }
            }
        }
        Ok(())
    }
}

pub fn run_case(ch: Option<&Ch>, c: &Case, st: &mut Stats) -> Result<Vec<String>, Fail> {
    st.cases += 1;
    bump(&mut st.engines, c.cfg.engine.name());
    let mut ex = Ex {
        ch,
        m: Model::new(c.cfg.engine, c.cfg.window),
        cfg: c.cfg.clone(),
        log: vec![],
        st,
        merges_stopped: false,
        inserts: vec![],
        sel_counter: 0,
        freed: vec![],
        stale: Default::default(),
        step: 0,
        last_op: "create",
    };
    ex.create()?;
    for (i, op) in c.ops.iter().enumerate() {
        ex.step = i + 1;
        ex.last_op = op.kind();
        bump(&mut ex.st.ops, op.kind());
        ex.apply(op)?;
        ex.check()?;
    }
    ex.step += 1;
    ex.last_op = "final_reattach";
    ex.exec(format!("DETACH TABLE {T}"))?;
    ex.exec(format!("ATTACH TABLE {T}"))?;
    ex.check()?;
    Ok(ex.log)
}

fn property(ch: &Ch, c: &Case, st: &mut Stats) {
    match run_case(Some(ch), c, st) {
        Ok(_) => {}
        Err(f) => match f.class {
            "masked" => bump(&mut st.masked, &f.sig),
            "crash" => panic!("SIG:crash|{}", f.msg),
            "hang" => panic!("SIG:hang|{}", f.msg),
            "logical_error" => panic!("SIG:logical_error|{}", f.msg),
            "op_error" => panic!("SIG:op_error|{}", f.msg),
            "read_error" => panic!("SIG:read_error|{}", f.msg),
            "mutation_failed" => panic!("SIG:mutation_failed|{}", f.msg),
            "mismatch_main" => panic!("SIG:mismatch_main|{}", f.msg),
            "mismatch_count" => panic!("SIG:mismatch_count|{}", f.msg),
            "mismatch_filter" => panic!("SIG:mismatch_filter|{}", f.msg),
            "mismatch_variant" => panic!("SIG:mismatch_variant|{}", f.msg),
            "mismatch_weak" => panic!("SIG:mismatch_weak|{}", f.msg),
            "mismatch_engine" => panic!("SIG:mismatch_engine|{}", f.msg),
            "mismatch_t2" => panic!("SIG:mismatch_t2|{}", f.msg),
            "mismatch_onfly" => panic!("SIG:mismatch_onfly|{}", f.msg),
            "mismatch_raw" => panic!("SIG:mismatch_raw|{}", f.msg),
            "mismatch_subset" => panic!("SIG:mismatch_subset|{}", f.msg),
            "mismatch_order_limit" => panic!("SIG:mismatch_order_limit|{}", f.msg),
            "mismatch_prewhere" => panic!("SIG:mismatch_prewhere|{}", f.msg),
            "check_table" => panic!("SIG:check_table|{}", f.msg),
            _ => panic!("SIG:other|{}", f.msg),
        },
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> {
    (|g: &mut Source| gen_case(g, VARIANTS.len())).with_shrink(shrink_case)
}

/// run a case for triage: the error class when it fails (masked runs count as passing)
fn outcome(ch: &Ch, c: &Case) -> Option<Fail> {
    let mut st = Stats::default();
    match run_case(Some(ch), c, &mut st) {
        Err(f) if f.class != "masked" => Some(f),
        _ => None,
    }
}

fn write_stats(out: &str, st: &Stats, sigs: &BTreeMap<String, u64>, failures: u64, t0: Instant, cov: Option<serde_json::Value>) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    m.insert("seconds".into(), (el as u64).into());
    m.insert("failures".into(), failures.into());
    m.insert("cases_per_s".into(), serde_json::json!(((st.search_cases as f64 / el.max(0.001)) * 100.0).round() / 100.0));
    m.insert("failure_rate".into(), serde_json::json!(if st.search_cases > 0 { failures as f64 / st.search_cases as f64 } else { 0.0 }));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    if let Some(c) = cov {
        m.insert("feature_coverage".into(), c);
    }
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(9));
    ch.ensure_up();
    ch.q(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).unwrap();
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    let mut failures = 0u64;
    let mut round = 0u64;
    let mut last = Instant::now();
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let budget = left.min(Duration::from_secs(120));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(budget).no_regressions().name("stateful");
        config.shrink.timeout_ms = Some(120_000);
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| property(&ch2, &c, &mut st2.borrow_mut()));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            st.borrow_mut().search_cases += 1;
            let tested = run.test(&input);
            if last.elapsed() > Duration::from_secs(5) {
                write_stats(out, &st.borrow(), &sigs, failures, t0, None);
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
        failures += 1;
        let orig = run.failure().cloned().unwrap();
        let Some(first) = outcome(&ch, &orig) else {
            bump(&mut sigs, "flaky");
            save(out, "flaky_norepro", 0, &orig, None, seed, round);
            continue;
        };
        let cap = |sigs: &BTreeMap<String, u64>, s: &str| sigs.get(s).copied().unwrap_or(0) >= 3;
        if cap(&sigs, &first.sig) {
            bump(&mut sigs, &first.sig);
            continue;
        }
        let shrunk = if first.class == "hang" || first.class == "crash" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        let (case, f) = match outcome(&ch, &shrunk) {
            Some(f) if f.class == first.class => (shrunk, f),
            _ => (orig.clone(), first.clone()),
        };
        // must reproduce once more on a fresh table
        let again = outcome(&ch, &case);
        if again.as_ref().map(|g| g.class) != Some(f.class) {
            let s = format!("flaky_{}", f.class);
            bump(&mut sigs, &s);
            let n = sigs[&s];
            if n <= 5 {
                save(out, &s, n, &case, Some(&f), seed, round);
            }
            continue;
        }
        bump(&mut sigs, &f.sig);
        let n = sigs[&f.sig];
        if n <= 3 {
            save(out, &f.sig.clone(), n, &case, Some(&f), seed, round);
        }
        write_stats(out, &st.borrow(), &sigs, failures, t0, None);
    }
    let cov = ch.feature_coverage();
    write_stats(out, &st.borrow(), &sigs, failures, t0, Some(cov));
}

fn save(out: &str, sig: &str, n: u64, case: &Case, f: Option<&Fail>, seed: u64, round: u64) {
    let dir = format!("{out}/findings/{sig}/{n}");
    std::fs::create_dir_all(&dir).unwrap();
    let class = f.map(|f| f.class).unwrap_or("none");
    if let Some(f) = f {
        std::fs::write(format!("{dir}/case.sql"), &f.script).unwrap();
        std::fs::write(format!("{dir}/finding.txt"), format!("signature: {}\nclass: {}\nseed: {seed} round {round}\n\n{}\n", f.sig, f.class, f.msg)).unwrap();
    }
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&serde_json::json!({"class": class, "case": case})).unwrap()).unwrap();
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).expect("read case.json");
    let v: serde_json::Value = serde_json::from_str(&text).unwrap();
    let class = v["class"].as_str().unwrap_or("").to_string();
    let case: Case = serde_json::from_value(v["case"].clone()).unwrap();
    let ch = Ch::from_env(9);
    ch.ensure_up();
    ch.q(&format!("CREATE DATABASE IF NOT EXISTS {DB}")).unwrap();
    for attempt in 1..=3 {
        match outcome(&ch, &case) {
            Some(f) if f.class == class => {
                println!("reproduced {} (attempt {attempt}):\n{}\n----- script -----\n{}", f.sig, f.msg, f.script);
                return 1;
            }
            Some(f) => println!("different failure {}: {}", f.sig, f.msg),
            None => println!("passed"),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g, VARIANTS.len());
        let mut st = Stats::default();
        let log = run_case(None, &c, &mut st).unwrap_or_else(|f| vec![f.script]);
        println!("-- case {i}: engine {:?}, {} ops, cfg {:?}", c.cfg.engine, c.ops.len(), c.cfg);
        for l in log {
            println!("{l};");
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
        Some("search") => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") => std::process::exit(repro(&args[2])),
        Some("sample") => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p09_stateful search <seed> <secs> <out> | repro <case.json> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}
