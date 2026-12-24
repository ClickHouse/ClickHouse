//! p08_aggstate: aggregation partition/merge algebra, physical-execution independence and state
//! serialization round trips for ClickHouse aggregate functions with combinators.
//!
//!   p08_aggstate search <seed> <secs> <out>
//!   p08_aggstate sample <seed> <n>
//!   p08_aggstate repro <case.json>     (exit 1 = reproduces, 0 = does not)
mod gen;

use chdriver::{Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::*;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

/// database name: `P08_DB` (default `p08`), so two search processes can share the server
fn db() -> &'static str {
    static D: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    D.get_or_init(|| std::env::var("P08_DB").unwrap_or_else(|_| "p08".into()))
}

#[derive(Default, Serialize, Debug)]
pub struct Stats {
    discards: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
    checks: BTreeMap<String, u64>,
    constructs: BTreeMap<String, u64>,
    skipped: BTreeMap<String, u64>,
}

impl Stats {
    fn inc(m: &mut BTreeMap<String, u64>, k: impl Into<String>) { *m.entry(k.into()).or_default() += 1; }
}

#[derive(Debug, Clone)]
pub struct Fail {
    /// one of: crash, hang, logical_error, diff, errdiff
    class: &'static str,
    sig: String,
    msg: String,
    script: String,
}

// ---------------------------------------------------------------- rendering

fn fname(a: &Agg) -> String {
    let f = &FUNCS[a.f];
    let mut s = f.name.to_string();
    if a.tuple { s.push_str("Tuple"); }
    if a.distinct { s.push_str("Distinct"); }
    s.push_str(match a.wrap { 1 => "Array", 2 => "ForEach", 3 => "Map", _ => "" });
    s.push_str(match a.argm { 1 => "ArgMin", 2 => "ArgMax", _ => "" });
    if a.iff { s.push_str("If"); }
    s.push_str(match a.orn { 1 => "OrNull", 2 => "OrDefault", _ => "" });
    if a.resample.is_some() { s.push_str("Resample"); }
    s
}

fn params(a: &Agg) -> Vec<String> {
    let mut p = a.params.clone();
    if let Some((s, e, st)) = a.resample {
        p.extend([s.to_string(), e.to_string(), st.to_string()]);
    }
    p
}

fn args(a: &Agg) -> String {
    let f = &FUNCS[a.f];
    let mut v: Vec<String> = f
        .args
        .iter()
        .map(|arg| {
            match (a.wrap, *arg) {
                (_, A::Km) => "km",
                (_, A::Ax) => "ax",
                (0, A::X) if a.tuple => "(x, x2)",
                (0, A::X) => "x",
                (0, A::X2) => "x2",
                (0, A::Y) => "y",
                (0, A::W) => "w",
                (0, A::Kc) => "(k * 3)",
                (3, A::X) => "mx",
                (_, A::X) => "ax",
                (_, A::X2) => "arrayReverse(ax)",
                (_, A::Y) => "ay",
                (_, A::W) => "aw",
                (_, A::Kc) => "arrayMap(z -> k * 3, ax)",
            }
            .to_string()
        })
        .collect();
    if a.argm != 0 { v.push("w".into()); }
    if a.iff { v.push("c".into()); }
    if a.resample.is_some() { v.push("w".into()); }
    v.join(", ")
}

/// `<name><suffix>(params)` as written before the argument list
fn head(a: &Agg, suffix: &str) -> String {
    let p = params(a);
    if p.is_empty() { format!("{}{}", fname(a), suffix) } else { format!("{}{}({})", fname(a), suffix, p.join(", ")) }
}

fn call(a: &Agg, suffix: &str, arg: &str) -> String { format!("{}({})", head(a, suffix), arg) }

fn post(a: &Agg, e: &str) -> String {
    if FUNCS[a.f].flags & SET != 0 { format!("arraySort({e})") } else { e.to_string() }
}

fn tol(a: &Agg) -> bool { FUNCS[a.f].flags & TOL != 0 }

fn row_lit(ty: Ty, i: usize, r: &Row) -> String {
    let arr = |v: &Vec<String>| format!("[{}]", v.join(", "));
    let ax: Vec<String> = r.ax.iter().map(|v| ty.lit(*v)).collect();
    let ay: Vec<String> = (0..r.ax.len()).map(|j| (i * 4 + j).to_string()).collect();
    let aw: Vec<String> = (0..r.ax.len()).map(|_| r.w.to_string()).collect();
    let km: Vec<String> = r.km.iter().map(|v| v.to_string()).collect();
    let mx: Vec<String> = r.ax.iter().enumerate().map(|(j, v)| format!("{j}: {}", ty.lit(*v))).collect();
    format!(
        "({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {{{}}})",
        r.k, r.p, i, r.c as u8, r.w, ty.lit(r.x), ty.lit(r.x2), arr(&ax), arr(&ay), arr(&aw), arr(&km), mx.join(", ")
    )
}

#[allow(non_snake_case)]
pub fn setup(c: &Case) -> Vec<String> {
    let DB = db();
    let t = c.ty.sql();
    let mut v = vec![
        format!("CREATE DATABASE IF NOT EXISTS {DB}"),
        format!("DROP TABLE IF EXISTS {DB}.t"),
        format!("DROP TABLE IF EXISTS {DB}.st"),
        format!("DROP TABLE IF EXISTS {DB}.agg"),
        format!("DROP TABLE IF EXISTS {DB}.sagg"),
        format!("DROP TABLE IF EXISTS {DB}.tp"),
        format!(
            "CREATE TABLE {DB}.t (k UInt8, p UInt8, y Int32, c UInt8, w UInt8, x {t}, x2 {t}, ax Array({t}), ay Array(Int32), \
             aw Array(UInt8), km Array(UInt8), mx Map(UInt8, {t})) ENGINE = MergeTree{} ORDER BY k SETTINGS index_granularity = {}",
            if c.part_by_p { " PARTITION BY p" } else { "" },
            c.granularity
        ),
    ];
    for p in 0..c.np {
        let rows: Vec<String> = c.rows.iter().enumerate().filter(|(_, r)| r.p == p).map(|(i, r)| row_lit(c.ty, i, r)).collect();
        if !rows.is_empty() {
            v.push(format!("INSERT INTO {DB}.t VALUES {}", rows.join(", ")));
        }
    }
    if c.bulk > 0 {
        let v1 = "(number * 7919) % 41";
        let v2 = "(number * 104729 + 7) % 41";
        let (x1, x2) = (c.ty.expr(v1), c.ty.expr(v2));
        v.push(format!(
            "INSERT INTO {DB}.t SELECT number % {nk}, number % {np}, 1000000 + number, number % 3 = 0, number % 10, {x1}, {x2}, \
             [{x1}, {x2}], [(1000000 + number) * 4, (1000000 + number) * 4 + 1], [number % 10, number % 10], [number % 5, number % 7], \
             map(0, {x1}, 1, {x2}) FROM numbers({n})",
            nk = c.nk, np = c.np, n = c.bulk
        ));
    }
    v
}

fn with_settings(sql: &str, s: &[(&str, String)]) -> String {
    if s.is_empty() {
        sql.to_string()
    } else {
        let kv: Vec<String> = s.iter().map(|(k, v)| format!("{k} = {v}")).collect();
        format!("{sql} SETTINGS {}", kv.join(", "))
    }
}

// ---------------------------------------------------------------- comparison

/// numeric-token comparison with a relative tolerance; non-numeric text must match exactly
fn approx_eq(a: &str, b: &str) -> bool {
    fn toks(s: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut cur = String::new();
        let mut num = false;
        for ch in s.chars() {
            let is_num = ch.is_ascii_digit() || ch == '.' || ch == 'e' || ch == '-' || ch == '+';
            if is_num != num && !cur.is_empty() {
                out.push(std::mem::take(&mut cur));
            }
            num = is_num;
            cur.push(ch);
        }
        if !cur.is_empty() { out.push(cur); }
        out
    }
    let (ta, tb) = (toks(a), toks(b));
    if ta.len() != tb.len() { return false; }
    ta.iter().zip(&tb).all(|(x, y)| {
        if x == y { return true; }
        match (x.parse::<f64>(), y.parse::<f64>()) {
            (Ok(p), Ok(q)) => {
                let d = (p - q).abs();
                // Float32 results and higher moments (skewPop, kurtPop) merged from partial moments differ in the 5th digit
                d <= 1e-9 || d <= 1e-4 * p.abs().max(q.abs())
            }
            _ => false,
        }
    })
}

// ---------------------------------------------------------------- the case runner

struct Ctx<'a> {
    ch: &'a Ch,
    st: &'a mut Stats,
    log: Vec<String>,
    tol: bool,
    /// a triaged known difference: a diff in a check whose name starts with one of these prefixes is masked
    diff_mask: Vec<(&'static str, &'static [&'static str])>,
}

impl Ctx<'_> {
    /// run; a bug-signature error is a failure, other errors are returned
    fn q(&mut self, sql: &str, s: &[(&str, String)]) -> Result<Result<String, ChErr>, Fail> {
        let shown = with_settings(sql, s);
        self.log.push(shown);
        let sv: Vec<(&str, &str)> = s.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let r = self.ch.q_with(sql, &sv);
        if let Err(e) = &r {
            if let Some(sig) = self.ch.bug_signature(e) {
                let class = if sig == "crash" { "crash" } else if sig == "hang" { "hang" } else { "logical_error" };
                if class == "crash" {
                    self.ch.ensure_up();
                }
                return Err(Fail { class, sig, msg: e.msg().chars().take(1500).collect(), script: self.script() });
            }
        }
        Ok(r)
    }

    fn script(&self) -> String { self.log.iter().map(|s| format!("{s};\n")).collect() }

    /// a statement that must succeed (setup, storage)
    fn must(&mut self, sql: &str, s: &[(&str, String)], what: &str) -> Result<Option<String>, Fail> {
        match self.q(sql, s)? {
            Ok(r) => Ok(Some(r)),
            Err(e) => {
                Stats::inc(&mut self.st.skipped, format!("{what}__{}", chdriver::msg_words(e.msg())));
                Ok(None)
            }
        }
    }

    /// state bytes read back from `src` equal the stored ones, or, when they are not canonical, finalize to the same values
    fn check_hex(&mut self, name: &str, h1: &str, h1_sql: &str, kp: &str, kp_sql: &str, src: &str, finp: &str) -> Result<(), Fail> {
        let sql = format!("SELECT k, p, hex(s) FROM {src} ORDER BY k, p");
        let tol_saved = self.tol;
        self.tol = false;
        let r = self.q(&sql, &[])?;
        self.tol = tol_saved;
        match r {
            Ok(h) if h == h1 => {
                Stats::inc(&mut self.st.checks, format!("{name}_hex"));
                Ok(())
            }
            Ok(_) => {
                Stats::inc(&mut self.st.masked, format!("hex_noncanonical__{name}"));
                self.check(&format!("{name}_finalize"), kp, kp_sql, &format!("SELECT k, p, {finp} FROM {src} ORDER BY k, p"), &[])
            }
            Err(_) => self.check(&format!("{name}_hex"), h1, h1_sql, &sql, &[]),
        }
    }

    /// compare a query result to the expected text
    fn check(&mut self, name: &str, expected: &str, exp_sql: &str, sql: &str, s: &[(&str, String)]) -> Result<(), Fail> {
        self.check_norm(name, expected, exp_sql, sql, s, &|x: &str| x.to_string())
    }

    /// compare `norm(result)` to the expected text
    fn check_norm(&mut self, name: &str, expected: &str, exp_sql: &str, sql: &str, s: &[(&str, String)], norm: &dyn Fn(&str) -> String) -> Result<(), Fail> {
        Stats::inc(&mut self.st.checks, name);
        let r = self.q(sql, s)?;
        match r {
            Ok(got) => {
                let got = norm(&got);
                let same = if self.tol { approx_eq(expected, &got) } else { expected == got };
                if !same {
                    for (class, prefixes) in &self.diff_mask {
                        if prefixes.iter().any(|p| name.starts_with(p)) {
                            Stats::inc(&mut self.st.masked, format!("{class}__{name}"));
                            return Ok(());
                        }
                    }
                    let mut script = self.script();
                    script.push_str(&format!("-- expected (from: {exp_sql})\n"));
                    for l in expected.lines() { script.push_str(&format!("--   {l}\n")); }
                    script.push_str("-- actual\n");
                    for l in got.lines() { script.push_str(&format!("--   {l}\n")); }
                    return Err(Fail {
                        class: "diff",
                        sig: format!("diff__{name}"),
                        msg: format!("expected:\n{expected}\nactual:\n{got}\nexpected query: {exp_sql}\nactual query: {}", with_settings(sql, s)),
                        script,
                    });
                }
                Ok(())
            }
            Err(e) => {
                let words = chdriver::msg_words(e.msg());
                if let Some(m) = masked_error(name, &words) {
                    Stats::inc(&mut self.st.masked, format!("{m}__{name}"));
                    return Ok(());
                }
                Err(Fail {
                    class: "errdiff",
                    sig: format!("errdiff__{name}__{words}"),
                    msg: format!("expected:\n{expected}\nerror: {}\nquery: {}", e.msg().chars().take(800).collect::<String>(), with_settings(sql, s)),
                    script: self.script(),
                })
            }
        }
    }
}

/// errors in a variant that are documented limitations rather than wrong results
fn masked_error(_name: &str, words: &str) -> Option<&'static str> {
    if words.contains("memory_limit") || words.starts_with("timeout") || words.contains("too_many") {
        return Some("resource");
    }
    None
}

fn s(kv: &[(&str, &str)]) -> Vec<(&'static str, String)> {
    kv.iter().map(|(k, v)| (Box::leak(k.to_string().into_boxed_str()) as &'static str, v.to_string())).collect()
}

fn variant_settings(v: Variant) -> Vec<(&'static str, String)> {
    match v {
        Variant::Threads1 => s(&[("max_threads", "1")]),
        Variant::Threads8 => s(&[("max_threads", "8")]),
        Variant::Block(n) => vec![("max_block_size", n.to_string())],
        Variant::TwoLevel => s(&[("group_by_two_level_threshold", "1"), ("group_by_two_level_threshold_bytes", "1")]),
        Variant::Spill => s(&[
            ("max_bytes_before_external_group_by", "1"),
            ("max_bytes_ratio_before_external_group_by", "0"),
            ("group_by_two_level_threshold", "1"),
            ("group_by_two_level_threshold_bytes", "1"),
        ]),
        Variant::InOrder => s(&[("optimize_aggregation_in_order", "1")]),
        Variant::Jit => s(&[("compile_aggregate_expressions", "1"), ("min_count_to_compile_aggregate_expression", "0")]),
        Variant::RewritesOn | Variant::RewritesOff => {
            let b = if v == Variant::RewritesOn { "1" } else { "0" };
            s(&[
                ("optimize_rewrite_aggregate_function_with_if", b),
                ("optimize_rewrite_sum_if_to_count_if", b),
                ("optimize_arithmetic_operations_in_aggregate_functions", b),
                ("optimize_syntax_fuse_functions", b),
                ("optimize_injective_functions_inside_uniq", b),
                ("optimize_normalize_count_variants", b),
                ("optimize_uniq_to_count", b),
                ("optimize_trivial_count_query", b),
                ("optimize_group_by_function_keys", b),
            ])
        }
        Variant::OldAnalyzer => s(&[("enable_analyzer", "0")]),
        Variant::Remote(plr, me, tl) => {
            let mut v = vec![
                ("prefer_localhost_replica", (plr as u8).to_string()),
                ("distributed_aggregation_memory_efficient", (me as u8).to_string()),
            ];
            if tl {
                v.extend(s(&[("group_by_two_level_threshold", "1"), ("group_by_two_level_threshold_bytes", "1")]));
            }
            v
        }
        Variant::RemoteInOrder => s(&[
            ("prefer_localhost_replica", "0"),
            ("distributed_aggregation_memory_efficient", "1"),
            ("optimize_aggregation_in_order", "1"),
            ("enable_memory_bound_merging_of_aggregation_results", "1"),
        ]),
        Variant::Mix(seed) => mix_settings(seed),
        Variant::OldStates | Variant::AggMT | Variant::SimpleMT | Variant::Totals | Variant::Rollup(..) | Variant::Window(_) | Variant::Projection => vec![],
    }
}

/// a random combination of aggregation settings
fn mix_settings(seed: u32) -> Vec<(&'static str, String)> {
    let mut g = Source::new(u64::from(seed), 10);
    let mut v: Vec<(&'static str, String)> = Vec::new();
    let pool: &[(&'static str, &[&str])] = &[
        ("max_threads", &["1", "2", "8"]),
        ("max_block_size", &["1", "3", "17", "1000"]),
        ("group_by_two_level_threshold", &["1", "10"]),
        ("group_by_two_level_threshold_bytes", &["1"]),
        ("max_bytes_before_external_group_by", &["1", "100000"]),
        ("optimize_aggregation_in_order", &["1"]),
        ("compile_aggregate_expressions", &["1"]),
        ("aggregation_memory_efficient_merge_threads", &["1", "4"]),
        ("enable_software_prefetch_in_aggregation", &["0"]),
        ("aggregation_in_order_max_block_bytes", &["1", "100"]),
        ("collect_hash_table_stats_during_aggregation", &["0"]),
        ("min_hit_rate_to_use_consecutive_keys_optimization", &["0", "1"]),
        ("enable_producing_buckets_out_of_order_in_aggregation", &["0"]),
        ("force_aggregate_partitions_independently", &["1"]),
        ("optimize_aggregators_of_group_by_keys", &["0"]),
        ("optimize_group_by_constant_keys", &["0"]),
        ("read_in_order_two_level_merge_threshold", &["0", "1"]),
        ("max_rows_to_read_leaf", &["0"]),
    ];
    for (k, vals) in pool {
        if g.bool_with(0.35) {
            v.push((k, g.pick(vals).to_string()));
        }
    }
    if v.iter().any(|(k, _)| *k == "max_bytes_before_external_group_by") {
        v.push(("max_bytes_ratio_before_external_group_by", "0".into()));
    }
    if v.iter().any(|(k, _)| *k == "compile_aggregate_expressions") {
        v.push(("min_count_to_compile_aggregate_expression", "0".into()));
    }
    v
}

fn vname(v: Variant) -> String {
    match v {
        Variant::Block(n) => format!("block{n}"),
        Variant::Remote(a, b, c) => format!("remote_plr{}_me{}_tl{}", a as u8, b as u8, c as u8),
        Variant::Rollup(k, n) => format!("rollup{k}_nulls{}", n as u8),
        Variant::Window(k) => format!("window{k}"),
        Variant::Mix(_) => "mix".into(),
        Variant::OldStates => "oldstates".into(),
        other => format!("{other:?}").to_lowercase(),
    }
}

#[allow(non_snake_case)]
pub fn run_case(ch: &Ch, c: &Case, st: &mut Stats) -> Result<(), Fail> {
    let DB = db();
    let a = &c.agg;
    // `fIfOrNull` is rewritten to `fOrNullIf` by name (QueryAnalyzer::rewriteAggregateFunctionNameIfNeeded,
    // TreeRewriter CustomizeAggregateFunctionsMoveSuffixData), but `fIfOrNullState`, `arrayReduce('fIfOrNull..')`,
    // `initializeAggregation` and `AggregateFunction(fIfOrNull, ..)` columns are not: an empty -If group is NULL in the
    // direct result and the default value through states. Found in round 1, reported as finding F1; masked here.
    let ifornull = a.iff && a.orn == 1 && a.resample.is_none();
    let mut diff_mask: Vec<(&'static str, &'static [&'static str])> = Vec::new();
    if ifornull {
        diff_mask.push(("ifornull_rewrite", &["merge_", "store_", "ser_"]));
    }
    // known: serialized singleValueOrNull states lose `first_value`/`is_null`
    // (https://github.com/ClickHouse/ClickHouse/issues/136569, https://github.com/ClickHouse/ClickHouse/issues/105733)
    if FUNCS[a.f].name == "singleValueOrNull" {
        // external aggregation serializes the states too
        diff_mask.push(("singlevalueornull_serialization", &["merge_arrayreduce", "ser_", "store_", "phys_remote", "phys_spill", "phys_mix"]));
    }
    // maxMap/minMap: a key whose values are all NULL finalizes to 0, but is skipped when merged with a non-NULL value,
    // so re-aggregating finalized values (SimpleAggregateFunction) differs: finding F5, masked here
    if matches!(FUNCS[a.f].name, "maxMap" | "minMap") && c.ty.nullable() {
        diff_mask.push(("maxmap_null_key", &["store_simple"]));
    }
    let mut cx = Ctx { ch, st, log: Vec::new(), tol: tol(a), diff_mask };
    for stmt in setup(c) {
        if let Err(e) = cx.q(&stmt, &[])? {
            panic!("setup failed: {} -- {}", stmt, e.msg());
        }
    }
    let t = format!("{DB}.t");
    let ar = args(a);
    let raw = call(a, "", &ar);
    let e = post(a, &raw);
    let sstate = call(a, "State", &ar);
    let merge = |x: &str| post(a, &call(a, "Merge", x));
    let kx = KEYS[c.key as usize];
    let grouped = |src: &str, wh: &str| format!("SELECT {kx} AS kk, {e} FROM {src}{wh} GROUP BY kk ORDER BY kk");
    let global = |src: &str, wh: &str| format!("SELECT {e} FROM {src}{wh}");
    let per_key_only = FUNCS[a.f].args.contains(&A::Kc);

    // base results; an error here means the expression is not valid for the type: a discard
    let base_g_sql = grouped(&t, "");
    let base_g = match cx.q(&base_g_sql, &[])? {
        Ok(r) => r,
        Err(err) => {
            Stats::inc(&mut cx.st.discards, format!("{}__{}__{}", FUNCS[a.f].name, c.ty.sql(), chdriver::msg_words(err.msg())));
            return Ok(());
        }
    };
    let base_0_sql = global(&t, "");
    let base_0 = match cx.q(&base_0_sql, &[])? {
        Ok(r) => r,
        Err(err) => {
            return Err(Fail {
                class: "errdiff",
                sig: format!("errdiff__global__{}", chdriver::msg_words(err.msg())),
                msg: err.msg().to_string(),
                script: cx.script(),
            })
        }
    };
    // results by plain `k`, for the storage and serialization checks (their tables are keyed by `k`)
    let base_k_sql = format!("SELECT k, {e} FROM {t} GROUP BY k ORDER BY k");
    let base_k = if c.key == 0 {
        base_g.clone()
    } else {
        match cx.must(&base_k_sql, &[], "base_k")? { Some(x) => x, None => return Ok(()) }
    };
    Stats::inc(&mut cx.st.constructs, format!("func_{}", FUNCS[a.f].name));
    Stats::inc(&mut cx.st.constructs, format!("type_{}", c.ty.sql()));
    Stats::inc(&mut cx.st.constructs, format!("key_{kx}"));
    if c.part_by_p { Stats::inc(&mut cx.st.constructs, "partition_by_p"); }
    for (on, n) in [(a.tuple, "Tuple"), (a.distinct, "Distinct"), (a.wrap == 1, "Array"), (a.wrap == 2, "ForEach"), (a.wrap == 3, "Map"),
        (a.argm == 1, "ArgMin"), (a.argm == 2, "ArgMax"), (a.iff, "If"), (a.orn == 1, "OrNull"), (a.orn == 2, "OrDefault"), (a.resample.is_some(), "Resample")]
    {
        if on { Stats::inc(&mut cx.st.constructs, format!("comb_{n}")); }
    }
    if c.bulk > 0 { Stats::inc(&mut cx.st.constructs, "bulk"); }

    // (1) partition/merge algebra
    let parts = format!("(SELECT {kx} AS kk, p, {sstate} AS s FROM {t} GROUP BY kk, p)");
    cx.check("merge_groupby", &base_g, &base_g_sql, &format!("SELECT kk, {} FROM {parts} GROUP BY kk ORDER BY kk", merge("s")), &[])?;
    let red = post(a, &format!("arrayReduce({}, groupArray(s))", chdriver::lit(&head(a, "Merge"))));
    // `groupArray(s)` over states of `groupArray` is an implicit `groupArrayMerge` (implicit_merge_of_aggregate_function_states)
    let noimpl = s(&[("implicit_merge_of_aggregate_function_states", "0")]);
    cx.check("merge_arrayreduce", &base_g, &base_g_sql, &format!("SELECT kk, {red} FROM {parts} GROUP BY kk ORDER BY kk"), &noimpl)?;
    let union: Vec<String> = (0..c.np).map(|p| format!("SELECT {kx} AS kk, {sstate} AS s FROM {t} WHERE p = {p} GROUP BY kk")).collect();
    let fin = post(a, &format!("finalizeAggregation({})", call(a, "MergeState", "s")));
    cx.check("merge_union_mergestate", &base_g, &base_g_sql, &format!("SELECT kk, {fin} FROM ({}) GROUP BY kk ORDER BY kk", union.join(" UNION ALL ")), &[])?;
    if !per_key_only { cx.check("merge_global", &base_0, &base_0_sql, &format!("SELECT {} FROM (SELECT p, {sstate} AS s FROM {t} GROUP BY p)", merge("s")), &[])?; }
    let init = format!("initializeAggregation({}, {ar})", chdriver::lit(&head(a, "State")));
    if !ar.is_empty() && c.bulk <= 3000 { cx.check("merge_initialize", &base_g, &base_g_sql, &format!("SELECT kk, {} FROM (SELECT {kx} AS kk, {init} AS s FROM {t}) GROUP BY kk ORDER BY kk", merge("s")), &[])?; }

    // state type, used by storage and serialization
    let stype = match cx.must(&format!("SELECT toTypeName({sstate}) FROM {t} FORMAT TSVRaw"), &[], "state_type")? {
        Some(x) => x.trim().to_string(),
        None => return Ok(()),
    };

    // (2) physical execution
    for &v in &c.variants {
        let name = vname(v);
        Stats::inc(&mut cx.st.constructs, format!("variant_{}", name.split('_').next().unwrap()));
        let set = variant_settings(v);
        match v {
            Variant::Remote(..) | Variant::RemoteInOrder => {
                let src = format!("remote('127.0.0.{{1,2}}:{}', {DB}, t)", ch.tcp_port());
                let wh = " WHERE p % 2 = shardNum() - 1";
                cx.check(&format!("phys_{name}"), &base_g, &base_g_sql, &grouped(&src, wh), &set)?;
                if !per_key_only { cx.check(&format!("phys_{name}_global"), &base_0, &base_0_sql, &global(&src, wh), &set)?; }
            }
            Variant::AggMT => {
                if cx.must(&format!("CREATE TABLE {DB}.agg (k UInt8, s {stype}) ENGINE = AggregatingMergeTree ORDER BY k"), &[], "aggmt_create")?.is_none() {
                    continue;
                }
                for p in 0..c.np {
                    cx.must(&format!("INSERT INTO {DB}.agg SELECT k, {sstate} FROM {t} WHERE p = {p} GROUP BY k"), &[], "aggmt_insert")?;
                }
                cx.check("store_aggmt_merge", &base_k, &base_k_sql, &format!("SELECT k, {} FROM {DB}.agg GROUP BY k ORDER BY k", merge("s")), &[])?;
                let fin1 = post(a, "finalizeAggregation(s)");
                cx.check("store_aggmt_final", &base_k, &base_k_sql, &format!("SELECT k, {fin1} FROM {DB}.agg FINAL ORDER BY k"), &[])?;
                cx.must(&format!("OPTIMIZE TABLE {DB}.agg FINAL"), &[], "aggmt_optimize")?;
                cx.check("store_aggmt_optimized", &base_k, &base_k_sql, &format!("SELECT k, {fin1} FROM {DB}.agg ORDER BY k"), &[])?;
            }
            Variant::SimpleMT => {
                let plain = !a.tuple && !a.distinct && a.wrap == 0 && a.argm == 0 && !a.iff && a.orn == 0 && a.resample.is_none();
                if FUNCS[a.f].flags & SIMPLE == 0 || !plain {
                    Stats::inc(&mut cx.st.skipped, "simplemt_not_applicable");
                    continue;
                }
                let ss = call(a, "SimpleState", &ar);
                let Some(stt) = cx.must(&format!("SELECT toTypeName({ss}) FROM {t} FORMAT TSVRaw"), &[], "simple_type")? else { continue };
                let stt = stt.trim().to_string();
                if cx.must(&format!("CREATE TABLE {DB}.sagg (k UInt8, s {stt}) ENGINE = AggregatingMergeTree ORDER BY k"), &[], "simplemt_create")?.is_none() {
                    continue;
                }
                for p in 0..c.np {
                    cx.must(&format!("INSERT INTO {DB}.sagg SELECT k, {ss} FROM {t} WHERE p = {p} GROUP BY k"), &[], "simplemt_insert")?;
                }
                let ps = post(a, "s");
                cx.check("store_simple_final", &base_k, &base_k_sql, &format!("SELECT k, {ps} FROM {DB}.sagg FINAL ORDER BY k"), &[])?;
                let re = post(a, &call(a, "", "s"));
                cx.check("store_simple_reagg", &base_k, &base_k_sql, &format!("SELECT k, {re} FROM {DB}.sagg GROUP BY k ORDER BY k"), &[])?;
                cx.must(&format!("OPTIMIZE TABLE {DB}.sagg FINAL"), &[], "simplemt_optimize")?;
                cx.check("store_simple_optimized", &base_k, &base_k_sql, &format!("SELECT k, {ps} FROM {DB}.sagg ORDER BY k"), &[])?;
            }
            Variant::Totals => {
                // the totals row is the aggregate over all rows: rows, an empty line, the totals row (key default, value)
                let sql = format!("SELECT {kx} AS kk, {e} FROM {t} GROUP BY kk WITH TOTALS ORDER BY kk");
                let exp = format!("{base_g}\n{base_0}");
                // drop the key column of the totals row (the line after the empty one)
                let norm = |x: &str| -> String {
                    let split = if let Some(tot) = x.strip_prefix('\n') { Some(("", tot)) } else { x.rsplit_once("\n\n") };
                    match split {
                        Some((rows, tot)) => {
                            let tot = tot.split_once('\t').map(|p| p.1).unwrap_or(tot);
                            if rows.is_empty() { format!("\n{tot}") } else { format!("{rows}\n\n{tot}") }
                        }
                        None => x.to_string(),
                    }
                };
                if !per_key_only { cx.check_norm("shape_totals", &exp, &format!("{base_g_sql}; {base_0_sql}"), &sql, &[], &norm)?; }
            }
            Variant::Rollup(kind, nulls) => {
                let gb = match kind { 0 => "ROLLUP(kk)", 1 => "CUBE(kk)", _ => "GROUPING SETS ((kk), ())" };
                // per-key rows have grouping(kk) = 0, the total row 1 (force_grouping_standard_compatibility); the key of
                // the total row is dropped
                let sql = format!("SELECT grouping(kk) AS g, kk, {e} FROM (SELECT *, {kx} AS kk FROM {t}) GROUP BY {gb} ORDER BY g, kk");
                let mut exp: String = base_g.lines().map(|l| format!("0\t{l}\n")).collect();
                exp.push_str(&format!("1\t{base_0}"));
                // drop the key column of the total row
                let norm = |x: &str| -> String {
                    x.lines()
                        .map(|l| match l.strip_prefix("1\t") {
                            Some(r) => format!("1\t{}\n", r.split_once('\t').map(|p| p.1).unwrap_or(r)),
                            None => format!("{l}\n"),
                        })
                        .collect()
                };
                let set = vec![("group_by_use_nulls", (nulls as u8).to_string())];
                // known: ROLLUP/CUBE over empty input return no grand-total row, GROUPING SETS ((kk), ()) returns it
                // (https://github.com/ClickHouse/ClickHouse/issues/131974)
                if base_g.is_empty() && kind < 2 {
                    Stats::inc(&mut cx.st.masked, format!("rollup_empty_input__{name}"));
                    continue;
                }
                if !per_key_only { cx.check_norm(&format!("shape_{name}"), &exp, &format!("{base_g_sql}; {base_0_sql}"), &sql, &set, &norm)?; }
            }
            Variant::Window(kind) => {
                let w = match kind {
                    0 => "PARTITION BY kk".to_string(),
                    _ => "PARTITION BY kk ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING".to_string(),
                };
                let sub = format!("(SELECT *, {kx} AS kk FROM {t})");
                let sql = if kind == 2 {
                    // running frame: the value at the last row of the partition (largest y) covers all rows
                    let wr = "PARTITION BY kk ORDER BY y ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW";
                    format!("SELECT kk, argMax(tuple(v), y).1 FROM (SELECT kk, y, {} AS v FROM {sub}) GROUP BY kk ORDER BY kk", post(a, &format!("{raw} OVER ({wr})")))
                } else {
                    format!("SELECT DISTINCT kk, {} FROM {sub} ORDER BY kk", post(a, &format!("{raw} OVER ({w})")))
                };
                cx.check(&format!("shape_{name}"), &base_g, &base_g_sql, &sql, &[])?;
            }
            Variant::Projection => {
                let cols = "k UInt8, p UInt8, y Int32, c UInt8, w UInt8";
                let ty = c.ty.sql();
                let pb = if c.part_by_p { " PARTITION BY p" } else { "" };
                let ddl = format!(
                    "CREATE TABLE {DB}.tp ({cols}, x {ty}, x2 {ty}, ax Array({ty}), ay Array(Int32), aw Array(UInt8), km Array(UInt8), mx Map(UInt8, {ty}), \
                     PROJECTION pr (SELECT {kx}, {raw} GROUP BY {kx})) ENGINE = MergeTree{pb} ORDER BY k SETTINGS index_granularity = {}",
                    c.granularity
                );
                cx.must(&format!("DROP TABLE IF EXISTS {DB}.tp"), &[], "proj_drop")?;
                if cx.must(&ddl, &[], "proj_create")?.is_none() {
                    continue;
                }
                for p in 0..c.np {
                    cx.must(&format!("INSERT INTO {DB}.tp SELECT * FROM {t} WHERE p = {p}"), &[], "proj_insert")?;
                }
                let tp = format!("{DB}.tp");
                let force = s(&[("optimize_use_projections", "1"), ("force_optimize_projection", "1")]);
                cx.check("store_projection", &base_g, &base_g_sql, &grouped(&tp, ""), &force)?;
                cx.must(&format!("OPTIMIZE TABLE {DB}.tp FINAL"), &[], "proj_optimize")?;
                cx.check("store_projection_merged", &base_g, &base_g_sql, &grouped(&tp, ""), &force)?;
            }
            _ => {
                cx.check(&format!("phys_{name}"), &base_g, &base_g_sql, &grouped(&t, ""), &set)?;
                if !per_key_only { cx.check(&format!("phys_{name}_global"), &base_0, &base_0_sql, &global(&t, ""), &set)?; }
            }
        }
    }

    // (3) state serialization round trip
    if cx.must(&format!("CREATE TABLE {DB}.st (k UInt8, p UInt8, s {stype}) ENGINE = MergeTree ORDER BY (k, p)"), &[], "st_create")?.is_none() {
        return Ok(());
    }
    let one = s(&[("max_threads", "1")]);
    cx.must(&format!("INSERT INTO {DB}.st SELECT k, p, {sstate} FROM {t} GROUP BY k, p"), &one, "st_insert")?;
    let h0_sql = format!("SELECT k, p, hex({sstate}) FROM {t} GROUP BY k, p ORDER BY k, p");
    let Some(h0) = cx.must(&h0_sql, &one, "hex_fresh")? else { return Ok(()) };
    let h1_sql = format!("SELECT k, p, hex(s) FROM {DB}.st ORDER BY k, p");
    let kp_sql = format!("SELECT k, p, {e} FROM {t} GROUP BY k, p ORDER BY k, p");
    let Some(kp) = cx.must(&kp_sql, &[], "kp")? else { return Ok(()) };
    let finp = post(a, "finalizeAggregation(s)");
    cx.check("ser_finalize", &kp, &kp_sql, &format!("SELECT k, p, {finp} FROM {DB}.st ORDER BY k, p"), &[])?;
    let Some(h1) = cx.must(&h1_sql, &[], "hex_stored")? else { return Ok(()) };
    if h1 != h0 {
        // not canonical bytes (hash tables iterate in a different order after deserialization): the stored state is still
        // checked by ser_finalize above
        Stats::inc(&mut cx.st.masked, format!("hex_noncanonical__stored__{}", FUNCS[a.f].name));
    } else {
        Stats::inc(&mut cx.st.checks, "ser_hex_stored");
    }
    // the states travel inside the query text: only small data (round 8: max_query_size exceeded with bulk rows)
    if c.variants.contains(&Variant::OldStates) && c.bulk > 0 {
        Stats::inc(&mut cx.st.skipped, "oldstates_bulk");
    }
    if c.variants.contains(&Variant::OldStates) && c.bulk == 0 {
        // cross-version: states written by 26.6 must finalize to the same values on the server under test
        let mut script: String = setup(c).iter().map(|x| format!("{x};\n")).collect();
        // the old state type first: a table created by the old release keeps the type (and serialization version) it had then
        script.push_str(&format!("SELECT toTypeName({sstate}) FROM {t} FORMAT TSVRaw;\n"));
        script.push_str(&format!("SELECT k, p, hex({sstate}) FROM {t} GROUP BY k, p ORDER BY k, p SETTINGS max_threads = 1 FORMAT TSV;\n"));
        let out = std::process::Command::new("/usr/local/bin/clickhouse")
            .args(["local", "--multiquery"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .and_then(|mut ch| {
                use std::io::Write;
                ch.stdin.take().unwrap().write_all(script.as_bytes())?;
                ch.wait_with_output()
            });
        match out {
            Ok(o) if o.status.success() => {
                let out = String::from_utf8_lossy(&o.stdout).to_string();
                let (old_type, data) = out.split_once('\n').unwrap_or((&stype, ""));
                if old_type != stype {
                    Stats::inc(&mut cx.st.constructs, "oldstates_type_differs");
                }
                let src = format!(
                    "(SELECT k, p, CAST(unhex(h), {}) AS s FROM format(TSV, 'k UInt8, p UInt8, h String', {}))",
                    chdriver::lit(old_type),
                    chdriver::lit(data)
                );
                cx.check("ser_oldstates_finalize", &kp, &kp_sql, &format!("SELECT k, p, {finp} FROM {src} ORDER BY k, p"), &[])?;
                cx.check("ser_oldstates_merge", &base_k, &base_k_sql, &format!("SELECT k, {} FROM {src} GROUP BY k ORDER BY k", merge("s")), &[])?;
            }
            Ok(o) => Stats::inc(&mut cx.st.skipped, format!("oldstates__{}", chdriver::msg_words(&String::from_utf8_lossy(&o.stderr)))),
            Err(e) => Stats::inc(&mut cx.st.skipped, format!("oldstates_spawn__{e}")),
        }
    }
    for &f in &c.fmts {
        Stats::inc(&mut cx.st.constructs, format!("fmt_{f:?}"));
        if f == Fmt::Cast {
            let src = format!("(SELECT k, p, CAST(unhex(hex(s)) AS {stype}) AS s FROM {DB}.st)");
            cx.check_hex("ser_cast", &h1, &h1_sql, &kp, &kp_sql, &src, &finp)?;
            continue;
        }
        let fmt = format!("{f:?}");
        let structure = chdriver::lit(&format!("k UInt8, p UInt8, s {stype}"));
        let file = format!("file('{DB}_rt.{}', '{fmt}', {structure})", fmt.to_lowercase());
        if cx
            .must(&format!("INSERT INTO FUNCTION {file} SELECT k, p, s FROM {DB}.st"), &s(&[("engine_file_truncate_on_insert", "1")]), &format!("write_{fmt}"))?
            .is_none()
        {
            continue;
        }
        cx.check_hex(&format!("ser_{fmt}"), &h1, &h1_sql, &kp, &kp_sql, &file, &finp)?;
        cx.check(&format!("ser_{fmt}_merge"), &base_k, &base_k_sql, &format!("SELECT k, {} FROM {file} GROUP BY k ORDER BY k", merge("s")), &[])?;
    }
    Ok(())
}

// ---------------------------------------------------------------- property and search

thread_local! {
    /// while shrinking: the signature being shrunk; other failures count as passes so shrinking cannot drift
    static TARGET: RefCell<Option<String>> = const { RefCell::new(None) };
}

fn property(ch: &Ch, c: &Case, st: &mut Stats) {
    if let Err(f) = run_case(ch, c, st) {
        let other = TARGET.with(|t| t.borrow().as_ref().is_some_and(|s| *s != f.sig));
        if other {
            return;
        }
        // one panic site per class, so shrinking never trades one kind of failure for another
        match f.class {
            "crash" => panic!("SIG:{}|{}", f.sig, f.msg),
            "hang" => panic!("SIG:{}|{}", f.sig, f.msg),
            "logical_error" => panic!("SIG:{}|{}", f.sig, f.msg),
            "diff" => panic!("SIG:{}|{}", f.sig, f.msg),
            "errdiff" => panic!("SIG:{}|{}", f.sig, f.msg),
            _ => panic!("SIG:{}|{}", f.sig, f.msg),
        }
    }
}

fn case_gen() -> impl ephyra::Gen<Value = Case> { (|g: &mut Source| gen_case(g)).with_shrink(shrink_case) }

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Case,
}

fn write_finding(out: &str, f: &Fail, c: &Case, n: u64, seed: &str) {
    let dir = format!("{out}/findings/{}/{n}", f.sig);
    std::fs::create_dir_all(&dir).unwrap();
    let head = format!("-- signature: {}\n-- {}\n-- function: {}  type: {}\n", f.sig, seed, head(&c.agg, ""), c.ty.sql());
    std::fs::write(format!("{dir}/case.sql"), format!("{head}{}", f.script)).unwrap();
    std::fs::write(format!("{dir}/finding.txt"), &f.msg).unwrap();
    let cf = CaseFile { signature: f.sig.clone(), case: c.clone() };
    std::fs::write(format!("{dir}/case.json"), serde_json::to_string_pretty(&cf).unwrap()).unwrap();
}

fn write_stats(out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    let disc: u64 = st.discards.values().sum();
    m.insert("cases".into(), cases.into());
    m.insert("discarded".into(), disc.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 10.0).round() / 10.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let ch = Rc::new(Ch::from_env(8));
    ch.ensure_up();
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
        let budget = left.min(Duration::from_secs(60));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(budget).no_regressions().name("aggstate");
        config.shrink.timeout_ms = Some(60_000);
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(), move |c: Case| property(&ch2, &c, &mut st2.borrow_mut()));
        let mut failed = false;
        while run.wants_more() && Instant::now() < deadline {
            let Some(input) = run.draw() else { continue };
            cases += 1;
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
        if n >= 3 {
            *sigs.entry(first.sig.clone()).or_default() += 1;
            continue;
        }
        TARGET.with(|t| *t.borrow_mut() = Some(first.sig.clone()));
        let shrunk = if first.class == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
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
        let cnt = sigs.entry(f.sig.clone()).or_default();
        *cnt += 1;
        write_finding(out, &f, &c, *cnt, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        eprintln!("FINDING {} ({} cases)", f.sig, cases);
    }
    let cov = ch.feature_coverage();
    write_stats(out, cases, &st.borrow(), &sigs, t0, &cov);
    eprintln!("done: {cases} cases, {} signatures", sigs.len());
}

fn repro(path: &str) -> i32 {
    let cf: CaseFile = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let ch = Ch::from_env(8);
    ch.ensure_up();
    for attempt in 0..3 {
        let mut st = Stats::default();
        match run_case(&ch, &cf.case, &mut st) {
            Err(f) if f.sig == cf.signature => {
                println!("reproduced {} (attempt {}):\n{}", f.sig, attempt + 1, f.msg);
                return 1;
            }
            Err(f) => println!("different failure {}: {}", f.sig, f.msg),
            Ok(()) => println!("passed {:?}", st.discards),
        }
    }
    0
}

#[allow(non_snake_case)]
fn sample(seed: u64, n: u64) {
    let DB = db();
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g);
        let a = &c.agg;
        println!("-- type {} variants {:?} fmts {:?} bulk {}", c.ty.sql(), c.variants, c.fmts, c.bulk);
        for s in setup(&c).iter().skip(5) {
            println!("{};", s.chars().take(400).collect::<String>());
        }
        println!("SELECT k, {} FROM {DB}.t GROUP BY k ORDER BY k;\n", post(a, &call(a, "", &args(a))));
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
            eprintln!("usage: p08_aggstate search <seed> <secs> <out> | repro <case.json> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}
