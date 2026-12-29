//! Typed generator of distributed-execution cases: a MergeTree table with several parts (and a small right
//! table), one query built from a small typed AST, and a list of execution variants (parallel replicas
//! settings, `Distributed` tables, a mixed-version cluster) that must all return the local result.
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

pub const STRS: &[&str] = &["", "a", "b", "ab", "ba", "abc", "z", "zz"];
pub const NAMES: &[&str] = &["x", "y", "xy", "", "yz"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Row {
    pub k: u8,
    pub g: u8,
    pub s: u8,
    /// cents
    pub d: i16,
    pub n: Option<i8>,
    pub v: i16,
    /// quarters: sums of these are exact in Float64
    pub f: i8,
    /// days after 2020-01-01
    pub ts: u8,
    pub arr: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RRow {
    pub k: u8,
    pub name: u8,
    pub w: i8,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Engine {
    MergeTree,
    Replacing,
}

/// ORDER BY of the main table; index 5 has a sampling key
pub const ORDERS: &[&str] = &["k", "(k, id)", "(g, k)", "id", "tuple()", "(k, intHash32(id))"];
pub const PARTS: &[&str] = &["", "g", "toYYYYMM(ts)"];
/// sharding keys of the `Distributed` tables (all unsigned)
pub const SKEYS: &[&str] = &["k", "id", "cityHash64(s)", "g"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Table {
    pub engine: Engine,
    pub order: u8,
    pub part: u8,
    pub gran: u32,
    pub wide: bool,
    /// number of INSERTs of the generated rows (parts)
    pub chunks: u8,
}

// ---------------------------------------------------------------- query AST

/// numeric columns usable in comparisons
pub const NUMC: &[&str] = &["a.k", "a.g", "a.v", "a.d", "a.f", "a.id", "a.n", "toDayOfMonth(a.ts)"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Pred {
    Cmp(u8, u8, i16),
    InList(u8, Vec<i16>),
    /// `a.k [NOT] IN (SELECT k FROM <src> WHERE w > thr)`; src 0 = the right table (GLOBAL-able), 1 = the local main table
    InSub { not: bool, src: u8, thr: i8 },
    StrEq(u8),
    StrLt(u8),
    Like(u8),
    Has(u8),
    IsNull(bool),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    Not(Box<Pred>),
}

pub const JOINS: &[&str] = &["INNER", "LEFT", "RIGHT", "FULL", "LEFT SEMI", "LEFT ANTI"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Join {
    pub kind: u8,
    /// right side is `(SELECT * FROM r WHERE w > x)`
    pub rsub: Option<i8>,
    /// 0: `a.k = b.k`, 1: `a.k = b.k AND a.g < b.w`, 2: `a.k = b.k AND a.g = b.k % 4`
    pub on: u8,
}

/// GROUP BY keys; `true` = needs the join
pub const KEYS: &[(&str, bool)] = &[
    ("a.k", false),
    ("a.g", false),
    ("a.s", false),
    ("a.k % 3", false),
    ("a.ts", false),
    ("a.n", false),
    ("b.name", true),
    ("a.id % 7", false),
];

/// aggregates, deterministic regardless of the order of rows
pub const AGGS: &[(&str, bool)] = &[
    ("count()", false),
    ("count(a.n)", false),
    ("sum(a.v)", false),
    ("sum(a.d)", false),
    ("sum(a.f)", false),
    ("min(a.s)", false),
    ("max(a.ts)", false),
    ("uniqExact(a.s)", false),
    ("avg(a.d)", false),
    ("avg(a.v)", false),
    ("sumIf(a.v, a.g = 1)", false),
    ("countIf(a.n IS NULL)", false),
    ("arraySort(groupArray(a.v))", false),
    ("arraySort(groupUniqArray(a.s))", false),
    ("argMax(a.s, a.id)", false),
    ("argMin(a.v, a.id)", false),
    ("quantileExact(0.5)(a.v)", false),
    ("sum(DISTINCT a.v)", false),
    ("sumArray(a.arr)", false),
    ("maxIf(a.d, a.k > 5)", false),
    ("uniqExactIf(a.k, a.v > 0)", false),
    ("finalizeAggregation(sumState(a.v))", false),
    ("groupBitXor(a.v)", false),
    ("arraySort(groupArrayArray(a.arr))", false),
    ("countDistinct(a.k, a.g)", false),
    ("sumOrNull(a.n)", false),
    ("min(a.n)", false),
    ("sum(b.w)", true),
    ("count(b.name)", true),
    ("max(b.name)", true),
];

pub const COLS: &[(&str, bool)] = &[
    ("a.k", false),
    ("a.g", false),
    ("a.s", false),
    ("a.d", false),
    ("a.n", false),
    ("a.v", false),
    ("a.f", false),
    ("a.ts", false),
    ("a.id", false),
    ("a.arr", false),
    ("b.name", true),
    ("b.w", true),
    ("a.v * 2 + a.k", false),
    ("concat(a.s, toString(a.g))", false),
];

pub const WINS: &[&str] = &[
    "row_number() OVER (PARTITION BY a.g ORDER BY a.id)",
    "sum(a.v) OVER (PARTITION BY a.k % 3)",
    "count() OVER ()",
    "rank() OVER (PARTITION BY a.g ORDER BY a.v)",
    "dense_rank() OVER (ORDER BY a.k)",
    "max(a.d) OVER (ORDER BY a.id ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)",
    "lagInFrame(a.v) OVER (PARTITION BY a.g ORDER BY a.id ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)",
    "sum(a.f) OVER (PARTITION BY a.s ORDER BY a.id)",
];

/// (state expression, merge function head)
pub const STATES: &[(&str, &str)] = &[
    ("sumState(a.v)", "sumMerge"),
    ("countState()", "countMerge"),
    ("uniqExactState(a.s)", "uniqExactMerge"),
    ("maxState(a.d)", "maxMerge"),
    ("avgState(a.f)", "avgMerge"),
    ("groupArraySortedState(3)(a.id)", "groupArraySortedMerge(3)"),
    ("sumIfState(a.v, a.g > 1)", "sumIfMerge"),
    ("argMaxState(a.s, a.id)", "argMaxMerge"),
];

pub const HAVINGS: &[&str] = &["count() > 1", "sum(a.v) > 0", "min(a.id) % 2 = 0"];
/// GROUP BY modifiers
pub const MODIFS: &[&str] = &["", " WITH TOTALS", " WITH ROLLUP", " WITH CUBE"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Shape {
    Agg { keys: Vec<u8>, aggs: Vec<u8>, modif: u8, having: Option<u8> },
    Plain { cols: Vec<u8>, distinct: bool },
    Window { cols: Vec<u8>, wins: Vec<u8> },
    StateMerge { key: u8, states: Vec<u8> },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Query {
    /// read the main table through `(SELECT * FROM t WHERE pred)`
    pub sub: Option<Pred>,
    pub final_: bool,
    pub join: Option<Join>,
    pub prewhere: Option<Pred>,
    pub where_: Option<Pred>,
    pub shape: Shape,
    /// LIMIT n BY c0
    pub limit_by: Option<u8>,
    /// LIMIT n OFFSET m
    pub limit: Option<(u8, u8)>,
}

// ---------------------------------------------------------------- execution variants

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum Src {
    /// parallel replicas over the plain table, cluster `p14_pr` (1 shard, 2 replicas)
    Table,
    /// parallel replicas through `cluster('p14_pr', p14, t)`
    ClusterFn,
    /// parallel replicas through `Distributed(p14_pr, p14, t)`
    DistPr,
    /// `Distributed` over 2 shards x 2 replicas (sharded data), with or without parallel replicas
    DistRep,
    /// parallel replicas over a `Merge` table of two MergeTree tables
    Merge,
    /// `Distributed` over 2 shards (sharded data)
    Dist,
    /// `Distributed` over 2 shards, the second one on the previous release (cross-version)
    Mixed,
}

/// how the right table / IN subquery is reached from a `Distributed` query
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum RSrc {
    /// the full local table `p14.r` (exists on every shard)
    Local,
    /// `GLOBAL JOIN` / `GLOBAL IN` over `p14.dist_r`
    Global,
    /// `p14.dist_r` with `distributed_product_mode` = global / allow / local
    Product(u8),
    /// `p14.dist_r` with `prefer_global_in_and_join = 1`
    PreferGlobal,
}

pub const PRODUCT_MODES: &[&str] = &["global", "allow", "local"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Variant {
    pub src: Src,
    pub rsrc: RSrc,
    pub pr: bool,
    /// settings that define the variant (not shrunk)
    pub fixed: Vec<(String, String)>,
    /// optional settings (shrunk one by one)
    pub opt: Vec<(String, String)>,
    /// `INSERT INTO <output> SELECT * FROM <src> WHERE <where>` instead of the query
    #[serde(default)]
    pub insert: bool,
}

impl Variant {
    pub fn settings(&self) -> Vec<(String, String)> {
        let mut v = self.fixed.clone();
        v.extend(self.opt.iter().cloned());
        v
    }
    pub fn get(&self, k: &str) -> Option<&str> {
        self.fixed.iter().chain(self.opt.iter()).find(|(a, _)| a == k).map(|(_, b)| b.as_str())
    }
    /// the property this variant checks
    pub fn prop(&self) -> &'static str {
        if self.insert {
            return "insert";
        }
        match self.src {
            Src::Mixed => "mixed",
            Src::Dist => "dist",
            Src::DistRep if !self.pr => "dist",
            _ => "pr",
        }
    }
    pub fn src_name(&self) -> &'static str {
        match self.src {
            Src::Table => "table",
            Src::ClusterFn => "clusterfn",
            Src::DistPr => "distpr",
            Src::DistRep => "distrep",
            Src::Merge => "merge",
            Src::Dist => "dist",
            Src::Mixed => "mixed",
        }
    }
    pub fn is_sharded(&self) -> bool { matches!(self.src, Src::Dist | Src::DistRep | Src::Mixed) }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Case {
    pub tab: Table,
    pub rows: Vec<Row>,
    pub rrows: Vec<RRow>,
    /// extra rows from `numbers()`, inserted in `bulk_chunks` INSERTs
    pub bulk: u32,
    pub bulk_chunks: u8,
    pub skey: u8,
    /// shards filled through the `Distributed` table (`distributed_foreground_insert = 1`), else directly
    pub via_dist: bool,
    /// settings of every run, the expected one included (semantics: analyzer, join_use_nulls)
    pub base: Vec<(String, String)>,
    pub q: Query,
    pub variants: Vec<Variant>,
}

// ---------------------------------------------------------------- generation

fn gen_row(g: &mut Source, nk: u8) -> Row {
    let na = g.int(0u8..=2);
    Row {
        k: g.int(0..=nk),
        g: g.int(0u8..=3),
        s: g.int(0..=(STRS.len() as u8 - 1)),
        d: g.int(-500i16..=500),
        n: if g.bool_with(0.25) { None } else { Some(g.int(-3i8..=3)) },
        v: g.int(-100i16..=100),
        f: g.int(-20i8..=20),
        ts: g.int(0u8..=59),
        arr: (0..na).map(|_| g.int(0u8..=4)).collect(),
    }
}

fn gen_pred(g: &mut Source, depth: u32, allow_sub: bool) -> Pred {
    if depth > 0 && g.bool_with(0.35) {
        return match g.int(0u8..=2) {
            0 => Pred::And(Box::new(gen_pred(g, depth - 1, allow_sub)), Box::new(gen_pred(g, depth - 1, allow_sub))),
            1 => Pred::Or(Box::new(gen_pred(g, depth - 1, allow_sub)), Box::new(gen_pred(g, depth - 1, allow_sub))),
            _ => Pred::Not(Box::new(gen_pred(g, depth - 1, allow_sub))),
        };
    }
    let w = if allow_sub { 2 } else { 0 };
    match *g.weighted(&[(5, 0u8), (2, 1), (w, 2), (1, 3), (1, 4), (1, 5), (1, 6), (1, 7)]) {
        0 => {
            let c = g.int(0..=(NUMC.len() as u8 - 1));
            Pred::Cmp(c, g.int(0u8..=5), g.int(-10i16..=30))
        }
        1 => {
            let c = *g.pick(&[0u8, 1, 2, 5]);
            let n = g.int(1usize..=4);
            Pred::InList(c, (0..n).map(|_| g.int(-5i16..=25)).collect())
        }
        2 => Pred::InSub { not: g.bool_with(0.3), src: *g.weighted(&[(3, 0u8), (1, 1)]), thr: g.int(-5i8..=5) },
        3 => Pred::StrEq(g.int(0..=(STRS.len() as u8 - 1))),
        4 => Pred::StrLt(g.int(0..=(STRS.len() as u8 - 1))),
        5 => Pred::Like(g.int(0u8..=3)),
        6 => Pred::Has(g.int(0u8..=4)),
        _ => Pred::IsNull(g.bool()),
    }
}

fn pick_idx(g: &mut Source, pool: &[(&str, bool)], join: bool, n: usize) -> Vec<u8> {
    let mut v: Vec<u8> = Vec::new();
    for _ in 0..n * 3 {
        if v.len() >= n {
            break;
        }
        let i = g.int(0..=(pool.len() as u8 - 1));
        if pool[i as usize].1 && !join {
            continue;
        }
        if !v.contains(&i) {
            v.push(i);
        }
    }
    if v.is_empty() {
        v.push(0);
    }
    v
}

pub fn gen_query(g: &mut Source, tab: &Table) -> Query {
    let kind = *g.weighted(&[(6, 0u8), (2, 1), (2, 2), (1, 3)]);
    // window functions order by `a.id`, which a join duplicates: no join, so the order is total
    let join = if kind != 2 && g.bool_with(0.3) {
        let kind = *g.weighted(&[(3, 0u8), (3, 1), (1, 2), (1, 3), (1, 4), (1, 5)]);
        Some(Join { kind, rsub: if g.bool_with(0.25) { Some(g.int(-5i8..=5)) } else { None }, on: *g.weighted(&[(4, 0u8), (1, 1), (1, 2)]) })
    } else {
        None
    };
    // semi/anti joins expose no right columns
    let jcols = join.as_ref().is_some_and(|j| j.kind < 4);
    let sub = if g.bool_with(0.15) { Some(gen_pred(g, 1, false)) } else { None };
    let final_ = tab.engine == Engine::Replacing && g.bool_with(0.6);
    let prewhere = if join.is_none() && sub.is_none() && g.bool_with(0.25) { Some(gen_pred(g, 1, false)) } else { None };
    let where_ = if g.bool_with(0.7) { Some(gen_pred(g, 2, true)) } else { None };
    let shape = match kind {
        0 => {
            let nkeys = *g.weighted(&[(2, 0usize), (4, 1), (2, 2), (1, 3)]);
            let keys = if nkeys == 0 { vec![] } else { pick_idx(g, KEYS, jcols, nkeys) };
            let naggs = g.int(1usize..=4);
            let aggs = pick_idx(g, AGGS, jcols, naggs);
            let modif = if keys.is_empty() { *g.weighted(&[(4, 0u8), (1, 1)]) } else { *g.weighted(&[(6, 0u8), (2, 1), (1, 2), (1, 3)]) };
            let having = if g.bool_with(0.2) { Some(g.int(0..=(HAVINGS.len() as u8 - 1))) } else { None };
            Shape::Agg { keys, aggs, modif, having }
        }
        1 => {
            let n = g.int(1usize..=4);
            Shape::Plain { cols: pick_idx(g, COLS, jcols, n), distinct: g.bool_with(0.4) }
        }
        2 => {
            let n = g.int(1usize..=3);
            let cols = pick_idx(g, COLS, jcols, n);
            let nw = g.int(1usize..=2);
            let mut wins: Vec<u8> = Vec::new();
            for _ in 0..nw {
                let w = g.int(0..=(WINS.len() as u8 - 1));
                if !wins.contains(&w) {
                    wins.push(w);
                }
            }
            Shape::Window { cols, wins }
        }
        _ => {
            let n = g.int(1usize..=3);
            let mut states: Vec<u8> = Vec::new();
            for _ in 0..n {
                let s = g.int(0..=(STATES.len() as u8 - 1));
                if !states.contains(&s) {
                    states.push(s);
                }
            }
            let key = g.int(0..=(KEYS.len() as u8 - 1));
            let key = if KEYS[key as usize].1 && !jcols { 0 } else { key };
            Shape::StateMerge { key, states }
        }
    };
    let limit_by = if g.bool_with(0.15) { Some(g.int(1u8..=3)) } else { None };
    let limit = if g.bool_with(0.3) { Some((g.int(1u8..=20), *g.weighted(&[(3, 0u8), (1, 1), (1, 5)]))) } else { None };
    Query { sub, final_, join, prewhere, where_, shape, limit_by, limit }
}

fn s(k: &str, v: &str) -> (String, String) { (k.to_string(), v.to_string()) }

/// optional settings common to all variants
fn common_opt(g: &mut Source, o: &mut Vec<(String, String)>) {
    let pool: &[(&str, &[&str])] = &[
        ("max_threads", &["1", "2", "8"]),
        ("max_block_size", &["1", "7", "100"]),
        ("prefer_localhost_replica", &["0", "1"]),
        ("distributed_aggregation_memory_efficient", &["0", "1"]),
        ("group_by_two_level_threshold", &["1"]),
        ("optimize_aggregation_in_order", &["1"]),
        ("enable_memory_bound_merging_of_aggregation_results", &["0", "1"]),
        ("optimize_read_in_order", &["0"]),
        ("serialize_query_plan", &["0", "1"]),
        ("async_socket_for_remote", &["0"]),
        ("use_hedged_requests", &["0"]),
        ("distributed_push_down_limit", &["0"]),
        ("query_plan_join_swap_table", &["false", "true"]),
        ("max_distributed_connections", &["1"]),
        ("make_distributed_plan", &["1"]),
    ];
    for (k, vals) in pool {
        if g.bool_with(0.15) {
            o.push(s(k, *g.pick(vals)));
        }
    }
}

fn gen_pr_variant(g: &mut Source, tab: &Table) -> Variant {
    let src = *g.weighted(&[(6, Src::Table), (1, Src::ClusterFn), (1, Src::DistPr), (1, Src::DistRep), (1, Src::Merge)]);
    let mut fixed = vec![
        s("enable_parallel_replicas", *g.weighted(&[(3, "1"), (2, "2")])),
        s("parallel_replicas_for_non_replicated_merge_tree", "1"),
        s("max_parallel_replicas", *g.pick(&["2", "3", "100"])),
        s("cluster_for_parallel_replicas", "p14_pr"),
    ];
    let sampled = tab.order == 5;
    let mode = *g.weighted(&[(6, "read_tasks"), (2, "custom_key_sampling"), (2, "custom_key_range"), (if sampled { 2 } else { 0 }, "sampling_key")]);
    fixed.push(s("parallel_replicas_mode", mode));
    if mode.starts_with("custom_key") {
        fixed.push(s("parallel_replicas_custom_key", *g.pick(&["k", "id", "cityHash64(s)", "g", "intHash32(id)", "k + id"])));
    }
    if src == Src::Merge {
        fixed.push(s("parallel_replicas_allow_merge_tables", "1"));
    }
    let mut opt = Vec::new();
    let pool: &[(&str, &[&str])] = &[
        ("parallel_replicas_local_plan", &["0", "1"]),
        ("parallel_replicas_min_number_of_rows_per_replica", &["0", "1", "100", "100000"]),
        ("parallel_replicas_index_analysis_only_on_coordinator", &["0", "1"]),
        ("parallel_replicas_mark_segment_size", &["128", "16384"]),
        ("parallel_replicas_prefer_local_join", &["0", "1"]),
        ("parallel_replicas_plan_based", &["0", "1"]),
        ("parallel_replicas_filter_pushdown", &["0"]),
        ("parallel_replicas_allow_in_with_subquery", &["0"]),
        ("parallel_replicas_for_queries_with_multiple_tables", &["0"]),
        ("parallel_replicas_prefer_local_replica", &["0"]),
        ("parallel_replicas_support_projection", &["0"]),
        ("parallel_replicas_custom_key_range_lower", &["5"]),
        // at most 255: the bound must fit the type of the key (`g` is UInt8), master rejects it otherwise
        ("parallel_replicas_custom_key_range_upper", &["30", "250"]),
    ];
    for (k, vals) in pool {
        if g.bool_with(0.3) {
            opt.push(s(k, *g.pick(vals)));
        }
    }
    common_opt(g, &mut opt);
    let insert = g.bool_with(0.1);
    if insert && g.bool() {
        opt.push(s("parallel_distributed_insert_select", *g.pick(&["0", "2"])));
    }
    Variant { src, rsrc: RSrc::Local, pr: true, fixed, opt, insert }
}

fn gen_dist_variant(g: &mut Source, mixed: bool) -> Variant {
    let mut src = if mixed { Src::Mixed } else { *g.weighted(&[(4, Src::Dist), (1, Src::DistRep)]) };
    // 0: the query, 1: INSERT SELECT between two Distributed tables, 2: distributed_group_by_no_merge
    let kind = if mixed { 0 } else { *g.weighted(&[(8, 0u8), (2, 1), (2, 2)]) };
    let rsrc = *g.weighted(&[(3, RSrc::Local), (3, RSrc::Global), (1, RSrc::Product(0)), (1, RSrc::Product(1)), (2, RSrc::Product(2)), (1, RSrc::PreferGlobal)]);
    let mut fixed = Vec::new();
    match rsrc {
        RSrc::Product(m) => fixed.push(s("distributed_product_mode", PRODUCT_MODES[m as usize])),
        RSrc::PreferGlobal => fixed.push(s("prefer_global_in_and_join", "1")),
        _ => {}
    }
    let mut opt = Vec::new();
    let pool: &[(&str, &[&str])] = &[
        ("optimize_distributed_group_by_sharding_key", &["0", "1"]),
        ("optimize_skip_unused_shards", &["1"]),
        ("optimize_skip_unused_shards_rewrite_in", &["0"]),
        ("distributed_aggregation_memory_efficient", &["0", "1"]),
        ("prefer_localhost_replica", &["0", "1"]),
    ];
    for (k, vals) in pool {
        if g.bool_with(0.45) {
            opt.push(s(k, *g.pick(vals)));
        }
    }
    common_opt(g, &mut opt);
    // drop duplicates of the pool above (first wins)
    let mut seen: Vec<String> = Vec::new();
    opt.retain(|(k, _)| {
        if seen.contains(k) {
            false
        } else {
            seen.push(k.clone());
            true
        }
    });
    let insert = kind == 1;
    if insert {
        src = Src::Dist;
        fixed.push(s("parallel_distributed_insert_select", *g.pick(&["0", "1", "2"])));
        fixed.push(s("distributed_foreground_insert", "1"));
    }
    if kind == 2 {
        fixed.push(s("distributed_group_by_no_merge", *g.pick(&["1", "2"])));
        // skipping a shard drops its row of a global aggregate, which no_merge returns per shard
        opt.retain(|(k, _)| k != "optimize_skip_unused_shards");
    }
    if src == Src::Mixed {
        // the cluster with the previous release has no `secret`: no plan serialization
        opt.retain(|(k, _)| k != "serialize_query_plan" && k != "make_distributed_plan");
    }
    Variant { src, rsrc, pr: false, fixed, opt, insert }
}

pub fn gen_case(g: &mut Source, with_mixed: bool) -> Case {
    let engine = if g.bool_with(0.3) { Engine::Replacing } else { Engine::MergeTree };
    let order = if engine == Engine::Replacing { *g.pick(&[0u8, 2]) } else { *g.weighted(&[(3, 0u8), (2, 1), (1, 2), (1, 3), (1, 4), (2, 5)]) };
    let tab = Table {
        engine,
        order,
        part: *g.weighted(&[(3, 0u8), (1, 1), (1, 2)]),
        gran: *g.pick(&[1u32, 2, 3, 8, 64, 8192]),
        wide: g.bool(),
        chunks: g.int(1u8..=4),
    };
    let nk = *g.pick(&[3u8, 10, 25]);
    let nrows = *g.weighted(&[(1, 0usize), (6, 30), (2, 80)]);
    let nrows = g.int(0..=nrows);
    let rows = (0..nrows).map(|_| gen_row(g, nk)).collect();
    let nr = g.int(0usize..=12);
    let rrows = (0..nr).map(|_| RRow { k: g.int(0u8..=nk.max(5)), name: g.int(0..=(NAMES.len() as u8 - 1)), w: g.int(-5i8..=5) }).collect();
    let bulk = *g.weighted(&[(5, 0u32), (2, 1000), (1, 20000)]);
    let bulk = if bulk == 0 { 0 } else { g.int(1u32..=bulk) };
    let mut base = Vec::new();
    if g.bool_with(0.15) {
        base.push(s("enable_analyzer", "0"));
    }
    if g.bool_with(0.15) {
        base.push(s("join_use_nulls", "1"));
    }
    // the join algorithm decides which joins can run at all: the expected query uses it too
    if g.bool_with(0.2) {
        base.push(s("join_algorithm", *g.pick(&["hash", "parallel_hash", "grace_hash", "full_sorting_merge", "partial_merge"])));
    }
    let q = gen_query(g, &tab);
    let nv = g.int(2usize..=5);
    let mut variants = Vec::new();
    for _ in 0..nv {
        let v = match *g.weighted(&[(5, 0u8), (4, 1), (if with_mixed { 1 } else { 0 }, 2)]) {
            0 => gen_pr_variant(g, &tab),
            1 => gen_dist_variant(g, false),
            _ => gen_dist_variant(g, true),
        };
        variants.push(v);
    }
    Case { tab, rows, rrows, bulk, bulk_chunks: g.int(1u8..=3), skey: g.int(0..=(SKEYS.len() as u8 - 1)), via_dist: g.bool(), base, q, variants }
}

// ---------------------------------------------------------------- shrinking

fn shrink_pred(p: &Pred, visit: &mut dyn FnMut(Pred) -> ControlFlow<()>) -> ControlFlow<()> {
    match p {
        Pred::And(a, b) | Pred::Or(a, b) => {
            visit((**a).clone())?;
            visit((**b).clone())?;
            let rebuild = |x: Pred, y: Pred| if matches!(p, Pred::And(..)) { Pred::And(Box::new(x), Box::new(y)) } else { Pred::Or(Box::new(x), Box::new(y)) };
            shrink_pred(a, &mut |a2| visit(rebuild(a2, (**b).clone())))?;
            shrink_pred(b, &mut |b2| visit(rebuild((**a).clone(), b2)))?;
        }
        Pred::Not(a) => {
            visit((**a).clone())?;
            shrink_pred(a, &mut |a2| visit(Pred::Not(Box::new(a2))))?;
        }
        Pred::InList(c, vals) if vals.len() > 1 => {
            visit(Pred::InList(*c, vals[..1].to_vec()))?;
        }
        Pred::InSub { not: true, src, thr } => visit(Pred::InSub { not: false, src: *src, thr: *thr })?,
        Pred::Cmp(c, op, v) if *v != 0 => visit(Pred::Cmp(*c, *op, 0))?,
        _ => {}
    }
    ControlFlow::Continue(())
}

fn shrink_vec(v: &[u8], visit: &mut dyn FnMut(Vec<u8>) -> ControlFlow<()>) -> ControlFlow<()> {
    for i in 0..v.len() {
        if v.len() > 1 {
            let mut d = v.to_vec();
            d.remove(i);
            visit(d)?;
        }
    }
    ControlFlow::Continue(())
}

fn shrink_query(q: &Query, visit: &mut dyn FnMut(Query) -> ControlFlow<()>) -> ControlFlow<()> {
    if q.limit.is_some() { visit(Query { limit: None, ..q.clone() })?; }
    if q.limit_by.is_some() { visit(Query { limit_by: None, ..q.clone() })?; }
    if q.where_.is_some() { visit(Query { where_: None, ..q.clone() })?; }
    if q.prewhere.is_some() { visit(Query { prewhere: None, ..q.clone() })?; }
    if q.sub.is_some() { visit(Query { sub: None, ..q.clone() })?; }
    if q.final_ { visit(Query { final_: false, ..q.clone() })?; }
    if let Some(j) = &q.join {
        let needs_b = shape_needs_join(&q.shape);
        if !needs_b { visit(Query { join: None, ..q.clone() })?; }
        if j.rsub.is_some() { visit(Query { join: Some(Join { rsub: None, ..j.clone() }), ..q.clone() })?; }
        if j.on != 0 { visit(Query { join: Some(Join { on: 0, ..j.clone() }), ..q.clone() })?; }
        if j.kind != 0 && (j.kind < 4 || !needs_b) { visit(Query { join: Some(Join { kind: 0, ..j.clone() }), ..q.clone() })?; }
    }
    if let Some(w) = &q.where_ { shrink_pred(w, &mut |w2| visit(Query { where_: Some(w2), ..q.clone() }))?; }
    if let Some(w) = &q.prewhere { shrink_pred(w, &mut |w2| visit(Query { prewhere: Some(w2), ..q.clone() }))?; }
    if let Some(w) = &q.sub { shrink_pred(w, &mut |w2| visit(Query { sub: Some(w2), ..q.clone() }))?; }
    match &q.shape {
        Shape::Agg { keys, aggs, modif, having } => {
            let mk = |keys: Vec<u8>, aggs: Vec<u8>, modif: u8, having: Option<u8>| Query { shape: Shape::Agg { keys, aggs, modif, having }, ..q.clone() };
            if having.is_some() { visit(mk(keys.clone(), aggs.clone(), *modif, None))?; }
            if *modif != 0 { visit(mk(keys.clone(), aggs.clone(), 0, *having))?; }
            shrink_vec(aggs, &mut |a2| visit(mk(keys.clone(), a2, *modif, *having)))?;
            if !keys.is_empty() && *modif < 2 { visit(mk(vec![], aggs.clone(), *modif, *having))?; }
            shrink_vec(keys, &mut |k2| visit(mk(k2, aggs.clone(), *modif, *having)))?;
        }
        Shape::Plain { cols, distinct } => {
            if *distinct { visit(Query { shape: Shape::Plain { cols: cols.clone(), distinct: false }, ..q.clone() })?; }
            shrink_vec(cols, &mut |c2| visit(Query { shape: Shape::Plain { cols: c2, distinct: *distinct }, ..q.clone() }))?;
        }
        Shape::Window { cols, wins } => {
            shrink_vec(wins, &mut |w2| visit(Query { shape: Shape::Window { cols: cols.clone(), wins: w2 }, ..q.clone() }))?;
            shrink_vec(cols, &mut |c2| visit(Query { shape: Shape::Window { cols: c2, wins: wins.clone() }, ..q.clone() }))?;
        }
        Shape::StateMerge { key, states } => {
            shrink_vec(states, &mut |s2| visit(Query { shape: Shape::StateMerge { key: *key, states: s2 }, ..q.clone() }))?;
            if *key != 0 { visit(Query { shape: Shape::StateMerge { key: 0, states: states.clone() }, ..q.clone() })?; }
        }
    }
    ControlFlow::Continue(())
}

pub fn shape_needs_join(sh: &Shape) -> bool {
    match sh {
        Shape::Agg { keys, aggs, .. } => keys.iter().any(|&i| KEYS[i as usize].1) || aggs.iter().any(|&i| AGGS[i as usize].1),
        Shape::Plain { cols, .. } | Shape::Window { cols, .. } => cols.iter().any(|&i| COLS[i as usize].1),
        Shape::StateMerge { key, .. } => KEYS[*key as usize].1,
    }
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    // variants: keep one, then drop optional settings one by one
    if c.variants.len() > 1 {
        for v in &c.variants {
            visit(Case { variants: vec![v.clone()], ..c.clone() })?;
        }
    }
    for (vi, v) in c.variants.iter().enumerate() {
        for i in 0..v.opt.len() {
            let mut d = c.clone();
            d.variants[vi].opt.remove(i);
            visit(d)?;
        }
        if !matches!(v.rsrc, RSrc::Local) && v.is_sharded() {
            let mut d = c.clone();
            d.variants[vi].rsrc = RSrc::Local;
            d.variants[vi].fixed.retain(|(k, _)| k != "distributed_product_mode" && k != "prefer_global_in_and_join");
            visit(d)?;
        }
        if v.src != Src::Table && v.pr {
            let mut d = c.clone();
            d.variants[vi].src = Src::Table;
            d.variants[vi].fixed.retain(|(k, _)| k != "parallel_replicas_allow_merge_tables");
            visit(d)?;
        }
    }
    for i in 0..c.base.len() {
        let mut d = c.clone();
        d.base.remove(i);
        visit(d)?;
    }
    if c.bulk > 0 {
        visit(Case { bulk: 0, ..c.clone() })?;
        if c.bulk > 100 { visit(Case { bulk: c.bulk / 4, ..c.clone() })?; }
    }
    if c.bulk_chunks > 1 { visit(Case { bulk_chunks: 1, ..c.clone() })?; }
    shrink_query(&c.q, &mut |q2| visit(Case { q: q2, ..c.clone() }))?;
    let t = &c.tab;
    if t.chunks > 1 { visit(Case { tab: Table { chunks: 1, ..t.clone() }, ..c.clone() })?; }
    if t.part != 0 { visit(Case { tab: Table { part: 0, ..t.clone() }, ..c.clone() })?; }
    if t.gran != 8192 { visit(Case { tab: Table { gran: 8192, ..t.clone() }, ..c.clone() })?; }
    if t.wide { visit(Case { tab: Table { wide: false, ..t.clone() }, ..c.clone() })?; }
    if t.engine == Engine::Replacing && !c.q.final_ { visit(Case { tab: Table { engine: Engine::MergeTree, ..t.clone() }, ..c.clone() })?; }
    if t.order != 0 && !c.variants.iter().any(|v| v.get("parallel_replicas_mode") == Some("sampling_key")) {
        visit(Case { tab: Table { order: 0, ..t.clone() }, ..c.clone() })?;
    }
    if c.skey != 0 { visit(Case { skey: 0, ..c.clone() })?; }
    if !c.via_dist { visit(Case { via_dist: true, ..c.clone() })?; }
    // rows: halves, then single rows
    let n = c.rows.len();
    if n > 1 {
        visit(Case { rows: c.rows[..n / 2].to_vec(), ..c.clone() })?;
        visit(Case { rows: c.rows[n / 2..].to_vec(), ..c.clone() })?;
    }
    for i in 0..n {
        let mut d = c.clone();
        d.rows.remove(i);
        visit(d)?;
    }
    let m = c.rrows.len();
    if m > 1 {
        visit(Case { rrows: c.rrows[..m / 2].to_vec(), ..c.clone() })?;
    }
    for i in 0..m {
        let mut d = c.clone();
        d.rrows.remove(i);
        visit(d)?;
    }
    for i in 0..n {
        let r = &c.rows[i];
        let mut cands: Vec<Row> = Vec::new();
        if !r.arr.is_empty() { cands.push(Row { arr: vec![], ..r.clone() }); }
        if r.v != 0 { cands.push(Row { v: 0, ..r.clone() }); }
        if r.d != 0 { cands.push(Row { d: 0, ..r.clone() }); }
        if r.f != 0 { cands.push(Row { f: 0, ..r.clone() }); }
        if r.k != 0 { cands.push(Row { k: 0, ..r.clone() }); }
        if r.g != 0 { cands.push(Row { g: 0, ..r.clone() }); }
        if r.s != 0 { cands.push(Row { s: 0, ..r.clone() }); }
        if r.ts != 0 { cands.push(Row { ts: 0, ..r.clone() }); }
        if r.n != Some(0) { cands.push(Row { n: Some(0), ..r.clone() }); }
        for nr in cands {
            let mut d = c.clone();
            d.rows[i] = nr;
            visit(d)?;
        }
    }
    ControlFlow::Continue(())
}
