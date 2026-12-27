//! Typed generator of TLP cases for ClickHouse: schema + data + queries, a renderer and a shrinker.
use ephyra::Source;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::ops::ControlFlow;

thread_local! {
    /// generator-side coverage: how often each construct (template head) was emitted
    pub static EMITTED: RefCell<BTreeMap<String, u64>> = RefCell::new(BTreeMap::new());
    /// TCP port of the server under test (for `remote`)
    pub static PORT: RefCell<u32> = RefCell::new(19101);
}

fn emit(what: &str) {
    EMITTED.with(|e| *e.borrow_mut().entry(what.to_string()).or_default() += 1);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum K {
    Int,
    Float,
    Dec,
    Str,
    Date,
    Bool,
}

#[derive(Clone, Debug)]
pub struct Col {
    pub name: String,
    pub base: &'static str,
    pub k: K,
    pub nullable: bool,
    pub lc: bool,
}

impl Col {
    pub fn ty(&self) -> String {
        let t = if self.nullable { format!("Nullable({})", self.base) } else { self.base.to_string() };
        if self.lc { format!("LowCardinality({t})") } else { t }
    }
}

const BASES: &[(&str, K)] = &[
    ("Int8", K::Int),
    ("Int16", K::Int),
    ("Int32", K::Int),
    ("Int64", K::Int),
    ("UInt8", K::Int),
    ("UInt16", K::Int),
    ("UInt32", K::Int),
    ("UInt64", K::Int),
    ("Float32", K::Float),
    ("Float64", K::Float),
    ("Decimal(9, 2)", K::Dec),
    ("Decimal(18, 4)", K::Dec),
    ("String", K::Str),
    ("Date", K::Date),
    ("Date32", K::Date),
];

/// insert-value pool of a column type (SQL literals); the generator never makes other values
pub fn pool(base: &str) -> &'static [&'static str] {
    match base {
        "Int8" => &["0", "1", "-1", "2", "3", "-128", "127"],
        "Int16" => &["0", "1", "-1", "2", "3", "-32768", "32767"],
        "Int32" => &["0", "1", "-1", "2", "3", "-2147483648", "2147483647"],
        "Int64" => &["0", "1", "-1", "2", "3", "-9223372036854775808", "9223372036854775807"],
        "UInt8" => &["0", "1", "2", "3", "254", "255"],
        "UInt16" => &["0", "1", "2", "3", "65535"],
        "UInt32" => &["0", "1", "2", "3", "4294967295"],
        "UInt64" => &["0", "1", "2", "3", "18446744073709551615"],
        "Float32" | "Float64" => &["0", "-0.0", "0.25", "1", "-1.5", "2.75", "10000000000", "nan", "inf", "-inf"],
        "Decimal(9, 2)" => &["0", "1.5", "-2.25", "0.01", "99.99", "-99.99", "1234567.89"],
        "Decimal(18, 4)" => &["0", "1.5", "-2.25", "0.0001", "99.99", "-10000000000.5"],
        "String" => &["''", "'a'", "'A'", "'b'", "'ab'", "'abc'", "'%'", "'_'", "' a'", "'1'", "'10'", "'2020-01-01'"],
        "Date" => &["'1970-01-01'", "'2020-02-29'", "'2000-01-01'", "'2149-06-06'", "'2020-01-01'"],
        "Date32" => &["'1900-01-01'", "'2299-12-31'", "'2020-01-01'", "'1970-01-01'", "'2000-01-01'"],
        _ => &["0"],
    }
}

#[derive(Clone, Debug)]
pub enum Engine {
    Memory,
    Log,
    MergeTree { order: Vec<usize>, part: Option<usize>, gran: u32, idx: Vec<(usize, &'static str)>, wide: bool, wrap: u8, replacing: bool },
}

#[derive(Clone, Debug)]
pub struct Table {
    pub name: String,
    pub cols: Vec<Col>,
    pub engine: Engine,
    /// INSERT batches (each a separate part for MergeTree); each row a list of literals
    pub batches: Vec<Vec<Vec<String>>>,
    /// `INSERT ... SELECT FROM numbers(n)` with values from the pools
    pub big: Option<u32>,
}

/// Expression tree: `t` is a template with `$0..$9` placeholders for `args`, or a leaf text
#[derive(Clone, Debug)]
pub struct E {
    pub t: String,
    pub k: K,
    pub args: Vec<E>,
}

impl E {
    fn leaf(t: impl Into<String>, k: K) -> E {
        E { t: t.into(), k, args: vec![] }
    }
    fn node(t: &str, k: K, args: Vec<E>) -> E {
        emit(t);
        E { t: t.to_string(), k, args }
    }
    pub fn render(&self) -> String {
        if self.args.is_empty() {
            return self.t.clone();
        }
        let mut o = String::new();
        let mut it = self.t.chars().peekable();
        while let Some(c) = it.next() {
            if c == '$' {
                if let Some(d) = it.peek().and_then(|d| d.to_digit(10)) {
                    it.next();
                    o.push_str(&self.args[d as usize].render());
                    continue;
                }
            }
            o.push(c);
        }
        o
    }
    fn size(&self) -> usize {
        1 + self.args.iter().map(|a| a.size()).sum::<usize>()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum JoinKind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
    Comma,
    LeftSemi,
    LeftAnti,
}

impl JoinKind {
    fn sql(&self) -> &'static str {
        match self {
            JoinKind::Inner => "INNER JOIN",
            JoinKind::Left => "LEFT JOIN",
            JoinKind::Right => "RIGHT JOIN",
            JoinKind::Full => "FULL JOIN",
            JoinKind::Cross => "CROSS JOIN",
            JoinKind::Comma => ",",
            JoinKind::LeftSemi => "LEFT SEMI JOIN",
            JoinKind::LeftAnti => "LEFT ANTI JOIN",
        }
    }
    pub fn tag(&self) -> &'static str {
        match self {
            JoinKind::Inner => "inner",
            JoinKind::Left => "left",
            JoinKind::Right => "right",
            JoinKind::Full => "full",
            JoinKind::Cross => "cross",
            JoinKind::Comma => "comma",
            JoinKind::LeftSemi => "semi",
            JoinKind::LeftAnti => "anti",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Join {
    pub kind: JoinKind,
    pub t: usize,
    pub on: Option<E>,
}

#[derive(Clone, Debug)]
pub struct From {
    pub t: usize,
    pub remote: bool,
    pub joins: Vec<Join>,
    /// first item is `(SELECT * FROM t AS x0 WHERE sub) AS r0`
    pub sub: Option<E>,
    /// `ARRAY JOIN [col, NULL] AS aj`
    pub arr: Option<String>,
    /// `FINAL` on the first item (a ReplacingMergeTree)
    pub fin: bool,
}

#[derive(Clone, Debug)]
pub struct Agg {
    /// count, sum, min, max, countIf, sumIf, minIf, maxIf, groupBitXor, groupBitOr, groupBitAnd
    pub f: &'static str,
    pub args: Vec<E>,
}

impl Agg {
    /// as used in Q and in every partition: min/max-like aggregates with -OrNull, so an empty partition
    /// contributes NULL (ignored by the outer aggregate) instead of a type default
    pub fn inner(&self) -> String {
        let a: Vec<String> = self.args.iter().map(|e| e.render()).collect();
        let f = match self.f {
            "min" | "max" | "minIf" | "maxIf" | "groupBitAnd" => format!("{}OrNull", self.f),
            f => f.to_string(),
        };
        format!("{f}({})", a.join(", "))
    }
    /// the recombining aggregate over the partition results
    pub fn outer(&self) -> &'static str {
        match self.f {
            "count" | "countIf" | "sum" | "sumIf" => "sum",
            "min" | "minIf" => "min",
            "max" | "maxIf" => "max",
            "groupBitXor" => "groupBitXor",
            "groupBitOr" => "groupBitOr",
            "groupBitAnd" => "groupBitAnd",
            _ => unreachable!(),
        }
    }
}

#[derive(Clone, Debug)]
pub enum Shape {
    Where { proj: Vec<E>, prewhere: bool },
    Distinct { proj: Vec<E> },
    Agg { aggs: Vec<Agg> },
    Group { keys: Vec<E>, aggs: Vec<Agg> },
    /// `pred` of the query is the HAVING predicate (over keys and aggregates)
    Having { keys: Vec<E>, aggs: Vec<Agg>, wpred: Option<E> },
}

impl Shape {
    pub fn name(&self) -> &'static str {
        match self {
            Shape::Where { prewhere: false, .. } => "where",
            Shape::Where { prewhere: true, .. } => "prewhere",
            Shape::Distinct { .. } => "distinct",
            Shape::Agg { .. } => "agg",
            Shape::Group { .. } => "group",
            Shape::Having { .. } => "having",
        }
    }
}

#[derive(Clone, Debug)]
pub struct Query {
    /// Where/Distinct: add `ORDER BY <all> LIMIT 10000` (row count is known to be below it)
    pub limit: bool,
    pub from: From,
    pub pred: E,
    pub shape: Shape,
}

#[derive(Clone, Debug)]
pub struct Case {
    pub tables: Vec<Table>,
    pub settings: Vec<(String, String)>,
    pub queries: Vec<Query>,
}

// ---------------------------------------------------------------------------------------------------------
// generation

#[derive(Clone, Debug)]
pub struct V {
    pub text: String,
    pub k: K,
    pub base: &'static str,
}

struct Cx<'a> {
    tables: &'a [Table],
    scope: Vec<V>,
    subq: bool,
    sub_ctr: &'a RefCell<u32>,
}

fn pick<'a, T>(g: &mut Source, v: &'a [T]) -> &'a T {
    &v[g.index(v.len())]
}

fn gen_col(g: &mut Source, prefix: char, i: usize) -> Col {
    let (base, k) = *pick(g, BASES);
    let nullable = g.bool_with(0.45);
    let lc = k == K::Str && g.bool_with(0.35);
    Col { name: format!("{prefix}{i}"), base, k, nullable, lc }
}

fn gen_value(g: &mut Source, c: &Col) -> String {
    if c.nullable && g.bool_with(0.15) {
        return "NULL".into();
    }
    pick(g, pool(c.base)).to_string()
}

fn gen_table(g: &mut Source, ti: usize, allow_big: bool) -> Table {
    let prefix = ['a', 'b', 'd'][ti];
    let n = g.int(1usize..=5);
    let cols: Vec<Col> = (0..n).map(|i| gen_col(g, prefix, i)).collect();
    let engine = match g.int(0u32..=9) {
        0..=1 => Engine::Memory,
        2 => Engine::Log,
        _ => {
            let mut order = vec![];
            if g.bool_with(0.8) {
                for _ in 0..g.int(1usize..=2) {
                    let c = g.index(n);
                    if !order.contains(&c) {
                        order.push(c);
                    }
                }
            }
            let part = if g.bool_with(0.25) { Some(g.index(n)) } else { None };
            let gran = *pick(g, &[1u32, 2, 3, 8192]);
            let mut idx = vec![];
            if g.bool_with(0.35) {
                for _ in 0..g.int(1usize..=2) {
                    let c = g.index(n);
                    let kinds: &[&str] = if matches!(cols[c].k, K::Int | K::Str) { &["minmax", "set(3)", "set(0)", "bloom_filter"] } else { &["minmax", "set(3)", "set(0)"] };
                    idx.push((c, *pick(g, kinds)));
                }
            }
            let wrap = if g.bool_with(0.4) { g.int(1u8..=12) } else { 0 };
            Engine::MergeTree { order, part, gran, idx, wide: g.bool(), wrap, replacing: g.bool_with(0.25) }
        }
    };
    let big = if allow_big && g.bool_with(0.12) {
        Some(if g.bool_with(0.15) { 70000 } else { *pick(g, &[200u32, 1000, 3000]) })
    } else {
        None
    };
    let mut batches = vec![];
    for _ in 0..g.int(0usize..=3) {
        let rows = (0..g.int(0usize..=6)).map(|_| cols.iter().map(|c| gen_value(g, c)).collect()).collect();
        batches.push(rows);
    }
    Table { name: format!("t{ti}"), cols, engine, batches, big }
}

const SETTINGS: &[(&str, &[&str])] = &[
    ("enable_analyzer", &["0"]),
    ("max_block_size", &["1", "3", "17", "1000"]),
    ("max_threads", &["1", "2"]),
    ("optimize_move_to_prewhere", &["0"]),
    ("query_plan_filter_push_down", &["0"]),
    ("join_algorithm", &["hash", "parallel_hash", "partial_merge", "grace_hash", "full_sorting_merge", "auto"]),
    ("join_use_nulls", &["1"]),
    ("transform_null_in", &["1"]),
    ("use_skip_indexes", &["0"]),
    ("use_primary_key", &["0"]),
    ("convert_query_to_cnf", &["1"]),
    ("optimize_or_like_chain", &["0"]),
    ("optimize_functions_to_subcolumns", &["0"]),
    ("use_query_condition_cache", &["0"]),
    ("optimize_rewrite_sum_if_to_count_if", &["0"]),
    ("optimize_aggregation_in_order", &["1"]),
    ("group_by_two_level_threshold", &["1"]),
    ("optimize_trivial_count_query", &["0"]),
    ("query_plan_remove_redundant_distinct", &["0"]),
    ("optimize_syntax_fuse_functions", &["0"]),
    ("enable_join_runtime_filters", &["0"]),
    ("query_plan_optimize_lazy_materialization", &["0"]),
    ("query_plan_convert_outer_join_to_inner_join", &["0"]),
    ("query_plan_convert_join_to_in", &["1"]),
    ("optimize_extract_common_expressions", &["0"]),
    ("optimize_and_compare_chain", &["0"]),
    ("short_circuit_function_evaluation", &["disable", "force_enable"]),
    ("compile_expressions", &["1"]),
    ("min_count_to_compile_expression", &["0"]),
    ("query_plan_merge_filters", &["0"]),
    ("optimize_min_equality_disjunction_chain_length", &["1"]),
    ("use_skip_indexes_on_data_read", &["0"]),
    ("optimize_use_implicit_projections", &["0"]),
    ("query_plan_join_swap_table", &["true", "false"]),
    ("join_runtime_filter_exact_values_limit", &["1"]),
    ("query_plan_use_new_logical_join_step", &["0"]),
    ("allow_statistics_optimize", &["0"]),
    ("optimize_injective_functions_in_group_by", &["0"]),
    ("optimize_group_by_constant_keys", &["0"]),
    ("optimize_aggregators_of_group_by_keys", &["0"]),
    ("use_index_for_in_with_subqueries", &["0"]),
    ("enable_vertical_final", &["0"]),
    ("split_parts_ranges_into_intersecting_and_non_intersecting_final", &["0"]),
    ("split_intersecting_parts_ranges_into_layers_final", &["0"]),
    ("optimize_move_to_prewhere_if_final", &["0"]),
    ("optimize_read_in_order", &["0"]),
    ("query_plan_max_limit_for_lazy_materialization", &["0", "100000"]),
    ("max_final_threads", &["1"]),
];

pub fn gen_case(g: &mut Source) -> Case {
    let nt = *pick(g, &[1usize, 2, 2, 3]);
    let big_t = if g.bool_with(0.3) { Some(g.index(nt)) } else { None };
    let tables: Vec<Table> = (0..nt).map(|i| gen_table(g, i, big_t == Some(i))).collect();
    let mut settings = vec![];
    for (name, vals) in SETTINGS {
        let p = if *name == "enable_analyzer" { 0.15 } else if *name == "max_block_size" { 0.25 } else { 0.06 };
        if g.bool_with(p) {
            settings.push((name.to_string(), pick(g, vals).to_string()));
        }
    }
    let sub_ctr = RefCell::new(0);
    let nq = g.int(4usize..=12);
    let queries = (0..nq).map(|_| gen_query(g, &tables, &sub_ctr)).collect();
    Case { tables, settings, queries }
}

fn scope_of(t: &Table, alias: &str) -> Vec<V> {
    let mut v: Vec<V> = t.cols.iter().map(|c| V { text: format!("{alias}.{}", c.name), k: c.k, base: c.base }).collect();
    // bias predicates toward the sorting key, partition key and skip-index columns: the sorting-key
    // expression itself (KeyCondition, monotonic chains) and the plain column once more
    if let Engine::MergeTree { order, part, idx, wrap, .. } = &t.engine {
        for (i, c) in order.iter().enumerate() {
            let col = &t.cols[*c];
            let q = Col { name: format!("{alias}.{}", col.name), ..col.clone() };
            let text = key_expr(&q, *wrap, i);
            let k = key_kind(&text, col.k);
            v.push(V { text: text.clone(), k, base: col.base });
            v.push(V { text: q.name.clone(), k: col.k, base: col.base });
        }
        for c in part.iter().chain(idx.iter().map(|x| &x.0)) {
            let col = &t.cols[*c];
            v.push(V { text: format!("{alias}.{}", col.name), k: col.k, base: col.base });
        }
    }
    v
}

/// kind of a sorting-key expression from `key_expr`
fn key_kind(text: &str, k: K) -> K {
    if text.starts_with("toYear(") || text.starts_with("toDayOfMonth(") || text.starts_with("toYYYYMM(") || text.starts_with("length(") || text.starts_with("toInt64(") {
        K::Int
    } else {
        k
    }
}

fn big_rows(t: &Table) -> usize {
    t.big.unwrap_or(0) as usize + t.batches.iter().map(|b| b.len()).sum::<usize>()
}

fn gen_query(g: &mut Source, tables: &[Table], sub_ctr: &RefCell<u32>) -> Query {
    let t0 = g.index(tables.len());
    let remote = g.bool_with(0.08);
    let mut scope = scope_of(&tables[t0], "r0");
    let mut joins = vec![];
    let mut rows = big_rows(&tables[t0]).max(1);
    let nj = if g.bool_with(0.45) { if g.bool_with(0.25) { 2 } else { 1 } } else { 0 };
    let mut left_only = false;
    for j in 0..nj {
        let t = g.index(tables.len());
        let alias = format!("r{}", j + 1);
        let rscope = scope_of(&tables[t], &alias);
        let r_rows = big_rows(&tables[t]).max(1);
        // equality candidates
        let mut eq = vec![];
        for l in &scope {
            for r in &rscope {
                if l.k == r.k && l.k != K::Float {
                    eq.push((l.clone(), r.clone()));
                }
            }
        }
        let small = rows * r_rows <= 20_000;
        let mut kinds = vec![JoinKind::Inner, JoinKind::Left, JoinKind::Right, JoinKind::Full];
        if j == 0 && nj == 1 {
            kinds.push(JoinKind::LeftSemi);
            kinds.push(JoinKind::LeftAnti);
        }
        let kind = if eq.is_empty() || (small && g.bool_with(0.15)) {
            if !small {
                break;
            }
            if g.bool() { JoinKind::Cross } else { JoinKind::Comma }
        } else {
            *pick(g, &kinds)
        };
        let on = if matches!(kind, JoinKind::Cross | JoinKind::Comma) {
            None
        } else {
            let (l, r) = pick(g, &eq).clone();
            let mut e = E::node("($0 = $1)", K::Bool, vec![E::leaf(l.text.clone(), l.k), E::leaf(r.text.clone(), r.k)]);
            if g.bool_with(0.25) {
                // an extra conjunct over one side
                let side = if g.bool() { scope.clone() } else { rscope.clone() };
                let cx = Cx { tables, scope: side, subq: false, sub_ctr };
                let extra = gen_cmp(g, &cx, 0);
                e = E::node("($0 AND $1)", K::Bool, vec![e, extra]);
            }
            Some(e)
        };
        rows = rows.saturating_mul(r_rows);
        if matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
            left_only = true;
        } else {
            scope.extend(rscope);
        }
        joins.push(Join { kind, t, on });
    }
    let _ = left_only;
    let sub = if !remote && g.bool_with(0.12) {
        let icx = Cx { tables, scope: scope_of(&tables[t0], "x0"), subq: false, sub_ctr };
        emit("from:subquery");
        Some(gen_bool(g, &icx, 1))
    } else {
        None
    };
    let arr = if g.bool_with(0.08) {
        let c = pick(g, &scope).clone();
        emit("from:array_join");
        scope.push(V { text: "aj".into(), k: c.k, base: c.base });
        Some(c.text)
    } else {
        None
    };
    let fin = sub.is_none() && matches!(tables[t0].engine, Engine::MergeTree { replacing: true, .. }) && g.bool_with(0.7);
    if fin {
        emit("from:final");
    }
    let cx = Cx { tables, scope: scope.clone(), subq: true, sub_ctr };
    let pd = g.int(1u32..=4);
    let pred = gen_bool(g, &cx, pd);
    let shape = match g.int(0u32..=9) {
        0..=3 => {
            let proj = gen_proj(g, &cx);
            let prewhere = joins.is_empty() && !remote && sub.is_none() && arr.is_none() && !fin && matches!(tables[t0].engine, Engine::MergeTree { .. }) && g.bool_with(0.3);
            Shape::Where { proj, prewhere }
        }
        4 => Shape::Distinct { proj: gen_proj(g, &cx) },
        5..=6 => Shape::Agg { aggs: gen_aggs(g, &cx) },
        7 => Shape::Group { keys: gen_keys(g, &cx), aggs: gen_aggs(g, &cx) },
        _ => {
            let keys = gen_keys(g, &cx);
            let aggs = gen_aggs(g, &cx);
            let mut hscope: Vec<V> = keys.iter().enumerate().map(|(i, k)| V { text: format!("kk{i}"), k: k.k, base: "" }).collect();
            for a in &aggs {
                let k = agg_kind(a);
                hscope.push(V { text: a.inner(), k, base: "" });
            }
            hscope.push(V { text: "count()".into(), k: K::Int, base: "" });
            let hcx = Cx { tables, scope: hscope, subq: false, sub_ctr };
            let hd = g.int(1u32..=3);
            let hp = gen_bool(g, &hcx, hd);
            let wpred = if g.bool_with(0.3) { Some(pred) } else { None };
            return Query { limit: false, from: From { t: t0, remote, joins, sub: sub.clone(), arr: arr.clone(), fin }, pred: hp, shape: Shape::Having { keys, aggs, wpred } };
        }
    };
    let limit = rows <= 5000 && matches!(shape, Shape::Where { .. } | Shape::Distinct { .. }) && g.bool_with(0.25);
    if limit {
        emit("order_by_limit");
    }
    Query { limit, from: From { t: t0, remote, joins, sub: sub.clone(), arr: arr.clone(), fin }, pred, shape }
}

fn agg_kind(a: &Agg) -> K {
    match a.f {
        "count" | "countIf" => K::Int,
        _ => a.args[0].k,
    }
}

fn gen_proj(g: &mut Source, cx: &Cx) -> Vec<E> {
    let mut v = vec![];
    for s in &cx.scope {
        if g.bool_with(0.7) {
            v.push(E::leaf(s.text.clone(), s.k));
        }
    }
    if v.is_empty() || g.bool_with(0.15) {
        let k = *pick(g, &[K::Int, K::Float, K::Dec, K::Str, K::Date, K::Bool]);
        let cx2 = Cx { tables: cx.tables, scope: cx.scope.clone(), subq: false, sub_ctr: cx.sub_ctr };
        v.push(gen_expr(g, &cx2, k, 2));
    }
    v
}

fn gen_keys(g: &mut Source, cx: &Cx) -> Vec<E> {
    let cx2 = Cx { tables: cx.tables, scope: cx.scope.clone(), subq: false, sub_ctr: cx.sub_ctr };
    (0..g.int(1usize..=2))
        .map(|_| {
            if g.bool_with(0.75) {
                let s = pick(g, &cx.scope);
                E::leaf(s.text.clone(), s.k)
            } else {
                let k = *pick(g, &[K::Int, K::Str, K::Date, K::Bool, K::Dec]);
                gen_expr(g, &cx2, k, 2)
            }
        })
        .collect()
}

fn gen_aggs(g: &mut Source, cx: &Cx) -> Vec<Agg> {
    let cx2 = Cx { tables: cx.tables, scope: cx.scope.clone(), subq: false, sub_ctr: cx.sub_ctr };
    let mut v = vec![];
    for _ in 0..g.int(1usize..=4) {
        let f = *pick(g, &["count", "count", "sum", "min", "max", "countIf", "sumIf", "minIf", "maxIf", "groupBitXor", "groupBitOr", "groupBitAnd"]);
        let argk = match f {
            "count" => {
                if g.bool() {
                    v.push(Agg { f, args: vec![] });
                    emit("agg:count()");
                    continue;
                }
                *pick(g, &[K::Int, K::Str, K::Float, K::Date])
            }
            "countIf" => {
                let c = gen_bool(g, &cx2, 1);
                v.push(Agg { f, args: vec![c] });
                emit("agg:countIf");
                continue;
            }
            "sum" | "sumIf" => *pick(g, &[K::Int, K::Int, K::Float, K::Dec]),
            "min" | "max" | "minIf" | "maxIf" => *pick(g, &[K::Int, K::Dec, K::Str, K::Date]),
            _ => K::Int,
        };
        let a = if g.bool_with(0.8) { col_or_lit(g, &cx2, argk) } else { gen_expr(g, &cx2, argk, 1) };
        let mut args = vec![a];
        if f.ends_with("If") {
            args.push(gen_bool(g, &cx2, 1));
        }
        emit(&format!("agg:{f}"));
        v.push(Agg { f, args });
    }
    v
}

fn lit(g: &mut Source, k: K) -> E {
    let t = match k {
        K::Int => *pick(g, &["0", "1", "-1", "2", "3", "10", "127", "-128", "255", "65535", "2147483647", "-2147483648", "9223372036854775807", "18446744073709551615", "NULL", "128", "-129", "256", "-32769", "4294967296", "2000", "2020", "202001", "29"]),
        K::Float => *pick(g, &["0.", "0.25", "-1.5", "nan", "inf", "-inf", "1e10", "-0.", "2.75", "NULL"]),
        K::Dec => *pick(g, &["toDecimal32('1.5', 2)", "toDecimal64('-2.25', 4)", "toDecimal32('0', 2)", "toDecimal128('99.99', 3)", "toDecimal32('0.01', 2)", "CAST(NULL AS Nullable(Decimal(9, 2)))"]),
        K::Str => *pick(g, &["''", "'a'", "'A'", "'ab'", "'b'", "'%'", "'1'", "'abc'", "'2020-01-01'", "NULL", "'_'"]),
        K::Date => *pick(g, &["toDate('2020-01-01')", "toDate('1970-01-01')", "toDate('2149-06-06')", "toDate32('1900-01-01')", "toDate('2020-02-29')", "toDate32('2299-12-31')"]),
        K::Bool => *pick(g, &["1", "0", "NULL", "true", "false"]),
    };
    E::leaf(t, k)
}

fn col_or_lit(g: &mut Source, cx: &Cx, k: K) -> E {
    let cands: Vec<&V> = cx.scope.iter().filter(|v| v.k == k).collect();
    if !cands.is_empty() && g.bool_with(0.75) {
        let v = cands[g.index(cands.len())];
        return E::leaf(v.text.clone(), k);
    }
    lit(g, k)
}

fn gen_expr(g: &mut Source, cx: &Cx, k: K, d: u32) -> E {
    if k == K::Bool {
        return gen_bool(g, cx, d);
    }
    if d == 0 || g.bool_with(0.4) {
        return col_or_lit(g, cx, k);
    }
    let d1 = d - 1;
    let e = |t: &str, ks: &[K], g: &mut Source| -> E {
        let args = ks.iter().map(|ak| gen_expr(g, cx, *ak, d1)).collect();
        E::node(t, k, args)
    };
    use K::*;
    match k {
        Int => match g.int(0u32..=26) {
            0 => e("($0 + $1)", &[Int, Int], g),
            1 => e("($0 - $1)", &[Int, Int], g),
            2 => e("($0 * $1)", &[Int, Int], g),
            3 => e("intDivOrZero($0, $1)", &[Int, Int], g),
            4 => e("moduloOrZero($0, $1)", &[Int, Int], g),
            5 => e("abs($0)", &[Int], g),
            6 => e("negate($0)", &[Int], g),
            7 => e("length($0)", &[Str], g),
            8 => e("toYear($0)", &[Date], g),
            9 => e("toInt64OrNull($0)", &[Str], g),
            10 => e("toInt64($0)", &[Dec], g),
            11 => e("if($0, $1, $2)", &[Bool, Int, Int], g),
            12 => e("multiIf($0, $1, $2, $3, $4)", &[Bool, Int, Bool, Int, Int], g),
            13 => e("coalesce($0, $1)", &[Int, Int], g),
            14 => e("ifNull($0, $1)", &[Int, Int], g),
            15 => e("nullIf($0, $1)", &[Int, Int], g),
            16 => e("greatest($0, $1)", &[Int, Int], g),
            17 => e("least($0, $1)", &[Int, Int], g),
            18 => e("toUInt8($0)", &[Bool], g),
            19 => e("CAST($0 AS Nullable(Int64))", &[Int], g),
            20 => e("bitAnd($0, $1)", &[Int, Int], g),
            21 if cx.subq => gen_scalar_subq(g, cx),
            23 => e("dateDiff('day', $0, $1)", &[Date, Date], g),
            24 => e("(cityHash64($0) % 5)", &[Str], g),
            25 => e("CASE $0 WHEN 1 THEN $1 WHEN 0 THEN $2 ELSE $3 END", &[Int, Int, Int, Int], g),
            26 => e("bitShiftLeft($0, 1)", &[Int], g),
            _ => e("toInt32OrNull(toString($0))", &[Float], g),
        },
        Float => match g.int(0u32..=10) {
            0 => e("($0 + $1)", &[Float, Float], g),
            1 => e("($0 * $1)", &[Float, Int], g),
            2 => e("($0 / $1)", &[Int, Int], g),
            3 => e("toFloat64($0)", &[Int], g),
            4 => e("toFloat64($0)", &[Dec], g),
            5 => e("floor($0)", &[Float], g),
            6 => e("round($0, 1)", &[Float], g),
            7 => e("sqrt($0)", &[Float], g),
            8 => e("if($0, $1, $2)", &[Bool, Float, Float], g),
            9 => e("toFloat32($0)", &[Float], g),
            _ => e("greatest($0, $1)", &[Float, Float], g),
        },
        Dec => match g.int(0u32..=7) {
            0 => e("($0 + $1)", &[Dec, Dec], g),
            1 => e("($0 - $1)", &[Dec, Dec], g),
            2 => e("($0 * $1)", &[Dec, Int], g),
            3 => e("toDecimal64($0, 2)", &[Int], g),
            4 => e("toDecimal64OrNull($0, 3)", &[Str], g),
            5 => e("if($0, $1, $2)", &[Bool, Dec, Dec], g),
            6 => e("abs($0)", &[Dec], g),
            _ => e("round($0, 1)", &[Dec], g),
        },
        Str => match g.int(0u32..=15) {
            0 => e("concat($0, $1)", &[Str, Str], g),
            1 => e("lower($0)", &[Str], g),
            2 => e("upper($0)", &[Str], g),
            3 => e("substring($0, 1, 2)", &[Str], g),
            4 => e("reverse($0)", &[Str], g),
            5 => e("toString($0)", &[Int], g),
            6 => e("toString($0)", &[Date], g),
            7 => e("toString($0)", &[Dec], g),
            8 => e("if($0, $1, $2)", &[Bool, Str, Str], g),
            9 => e("coalesce($0, $1)", &[Str, Str], g),
            10 => e("ifNull($0, '')", &[Str], g),
            11 => e("nullIf($0, $1)", &[Str, Str], g),
            12 => e("trimBoth($0)", &[Str], g),
            13 => e("leftPad($0, 3, 'x')", &[Str], g),
            14 => e("replaceAll($0, 'a', 'b')", &[Str], g),
            _ => e("toString($0)", &[Float], g),
        },
        Date => match g.int(0u32..=5) {
            0 => {
                let a = gen_expr(g, cx, Date, d1);
                let n = *pick(g, &["0", "1", "-1", "30", "365"]);
                E::node("addDays($0, $1)", Date, vec![a, E::leaf(n, Int)])
            }
            1 => e("toStartOfMonth($0)", &[Date], g),
            2 => e("toDateOrNull($0)", &[Str], g),
            3 => e("if($0, $1, $2)", &[Bool, Date, Date], g),
            4 => e("greatest($0, $1)", &[Date, Date], g),
            _ => e("toDate32($0)", &[Date], g),
        },
        Bool => unreachable!(),
    }
}

fn next_sub(cx: &Cx) -> String {
    let mut c = cx.sub_ctr.borrow_mut();
    *c += 1;
    format!("s{}", *c)
}

/// `(SELECT count() FROM t WHERE ..)` or `(SELECT max(col) FROM t)`; correlated half of the time
fn gen_scalar_subq(g: &mut Source, cx: &Cx) -> E {
    let ti = g.index(cx.tables.len());
    let t = &cx.tables[ti];
    let alias = next_sub(cx);
    let inner = scope_of(t, &alias);
    let mut scope = inner.clone();
    if g.bool_with(0.4) {
        scope.extend(cx.scope.iter().cloned());
    }
    let icx = Cx { tables: cx.tables, scope, subq: false, sub_ctr: cx.sub_ctr };
    let ints: Vec<&V> = inner.iter().filter(|v| v.k == K::Int).collect();
    if !ints.is_empty() && g.bool() {
        let c = ints[g.index(ints.len())].text.clone();
        E::node(&format!("(SELECT max({c}) FROM {} AS {alias} WHERE $0)", t.name), K::Int, vec![gen_bool(g, &icx, 1)])
    } else {
        E::node(&format!("(SELECT count() FROM {} AS {alias} WHERE $0)", t.name), K::Int, vec![gen_bool(g, &icx, 1)])
    }
}

fn cmp_kinds(g: &mut Source) -> (K, K) {
    use K::*;
    *pick(g, &[(Int, Int), (Int, Int), (Int, Float), (Float, Float), (Dec, Dec), (Dec, Int), (Dec, Float), (Str, Str), (Str, Str), (Date, Date), (Date, Date)])
}

fn gen_cmp(g: &mut Source, cx: &Cx, d: u32) -> E {
    let (a, b) = cmp_kinds(g);
    let op = *pick(g, &["($0 = $1)", "($0 != $1)", "($0 < $1)", "($0 <= $1)", "($0 > $1)", "($0 >= $1)", "($0 <=> $1)"]);
    let l = gen_expr(g, cx, a, d);
    let r = if g.bool_with(0.6) { lit(g, b) } else { gen_expr(g, cx, b, d) };
    if a == K::Date && g.bool_with(0.3) {
        // Date compared to a string literal
        let s = *pick(g, &["'2020-01-01'", "'1970-01-01'", "'2149-06-06'", "'2000-01-01'"]);
        let op = if op.contains("<=>") { "($0 = $1)" } else { op };
        return E::node(op, K::Bool, vec![l, E::leaf(s, K::Str)]);
    }
    E::node(op, K::Bool, vec![l, r])
}

fn gen_bool(g: &mut Source, cx: &Cx, d: u32) -> E {
    if d == 0 {
        return if g.bool_with(0.1) { lit(g, K::Bool) } else { gen_cmp(g, cx, 0) };
    }
    let d1 = d - 1;
    let b = |g: &mut Source| gen_bool(g, cx, d1);
    match g.int(0u32..=36) {
        0..=3 => gen_cmp(g, cx, d1.min(2)),
        4 | 5 => E::node("($0 AND $1)", K::Bool, vec![b(g), b(g)]),
        6 | 7 => E::node("($0 OR $1)", K::Bool, vec![b(g), b(g)]),
        8 => E::node("(NOT $0)", K::Bool, vec![b(g)]),
        9 => E::node("xor($0, $1)", K::Bool, vec![b(g), b(g)]),
        10 => {
            let k = *pick(g, &[K::Int, K::Str, K::Date, K::Dec, K::Float]);
            let x = gen_expr(g, cx, k, d1.min(1));
            let n = g.int(1usize..=4);
            let lits: Vec<E> = (0..n).map(|_| lit(g, k)).collect();
            let ph: Vec<String> = (1..=n).map(|i| format!("${i}")).collect();
            let not = if g.bool_with(0.3) { "NOT " } else { "" };
            let mut args = vec![x];
            args.extend(lits);
            E::node(&format!("($0 {not}IN ({}))", ph.join(", ")), K::Bool, args)
        }
        11 => {
            let k = *pick(g, &[K::Int, K::Str, K::Date, K::Dec, K::Float]);
            let not = if g.bool_with(0.3) { "NOT " } else { "" };
            E::node(&format!("($0 {not}BETWEEN $1 AND $2)"), K::Bool, vec![gen_expr(g, cx, k, d1.min(1)), lit(g, k), lit(g, k)])
        }
        12 | 13 => {
            let op = *pick(g, &["LIKE", "NOT LIKE", "ILIKE", "NOT ILIKE"]);
            let pat = *pick(g, &["'a%'", "'%'", "'_'", "'%b'", "'A%'", "'\\\\%'", "''", "'%a_%'", "'_b%'", "'1%'"]);
            E::node(&format!("($0 {op} {pat})"), K::Bool, vec![gen_expr(g, cx, K::Str, d1.min(1))])
        }
        14 => {
            let k = *pick(g, &[K::Int, K::Str, K::Date, K::Dec, K::Float, K::Bool]);
            let t = *pick(g, &["isNull($0)", "isNotNull($0)", "($0 IS NULL)", "($0 IS NOT NULL)"]);
            E::node(t, K::Bool, vec![gen_expr(g, cx, k, d1.min(1))])
        }
        15 => E::node("if($0, $1, $2)", K::Bool, vec![b(g), b(g), b(g)]),
        16 => E::node("multiIf($0, $1, $2, $3, $4)", K::Bool, vec![b(g), b(g), b(g), b(g), b(g)]),
        17 => {
            let t = *pick(g, &["isNaN($0)", "isFinite($0)", "isInfinite($0)"]);
            E::node(t, K::Bool, vec![gen_expr(g, cx, K::Float, d1.min(1))])
        }
        18 => {
            let t = *pick(g, &["startsWith($0, $1)", "endsWith($0, $1)", "(position($0, $1) > 0)", "match($0, '^a')", "empty($0)", "notEmpty($0)"]);
            let n = t.matches('$').count();
            let args = (0..n).map(|_| gen_expr(g, cx, K::Str, d1.min(1))).collect();
            E::node(t, K::Bool, args)
        }
        19 => E::node("coalesce($0, $1)", K::Bool, vec![b(g), b(g)]),
        20 => E::node("($0 = $1)", K::Bool, vec![b(g), b(g)]),
        21 => {
            let k = *pick(g, &[K::Int, K::Str]);
            let n = g.int(1usize..=3);
            let mut args = vec![gen_expr(g, cx, k, d1.min(1))];
            let ph: Vec<String> = (1..=n).map(|i| format!("${i}")).collect();
            for _ in 0..n {
                args.push(lit(g, k));
            }
            E::node(&format!("has([{}], $0)", ph.join(", ")), K::Bool, args)
        }
        22 | 23 if cx.subq => gen_in_subq(g, cx),
        24 | 25 if cx.subq => gen_exists(g, cx),
        26 => E::node("and($0, $1, $2)", K::Bool, vec![b(g), b(g), b(g)]),
        28 => E::node("CASE WHEN $0 THEN $1 ELSE $2 END", K::Bool, vec![b(g), b(g), b(g)]),
        29 => {
            let k = *pick(g, &[K::Int, K::Str]);
            let x = gen_expr(g, cx, k, d1.min(1));
            let (l1, l2) = (lit(g, k), lit(g, k));
            E::node("CASE $0 WHEN $1 THEN $2 WHEN $3 THEN $4 ELSE $5 END", K::Bool, vec![x, l1, b(g), l2, b(g), b(g)])
        }
        30 => {
            let (x, y) = (gen_expr(g, cx, K::Int, d1.min(1)), gen_expr(g, cx, K::Str, d1.min(1)));
            let not = if g.bool_with(0.3) { "NOT " } else { "" };
            let args = vec![x, y, lit(g, K::Int), lit(g, K::Str), lit(g, K::Int), lit(g, K::Str)];
            E::node(&format!("(($0, $1) {not}IN (($2, $3), ($4, $5)))"), K::Bool, args)
        }
        31 => {
            let k = *pick(g, &[K::Int, K::Str, K::Date]);
            let op = *pick(g, &["=", "<", "!="]);
            let args = vec![gen_expr(g, cx, k, d1.min(1)), lit(g, k), lit(g, k)];
            E::node(&format!("arrayExists(x -> (x {op} $0), [$1, $2])"), K::Bool, args)
        }
        32 if cx.subq => {
            let ti = g.index(cx.tables.len());
            let t = &cx.tables[ti];
            let c = pick(g, &t.cols).clone();
            let x = gen_expr(g, cx, c.k, 1);
            let q = *pick(g, &["= ANY", "!= ANY", "< ALL", ">= ALL", "= ALL", "> ANY"]);
            E::node(&format!("($0 {q} (SELECT {} FROM {}))", c.name, t.name), K::Bool, vec![x])
        }
        33 => {
            let t = *pick(g, &["isZeroOrNull($0)", "bitTest(abs($0), 1)", "(indexOf([1, NULL, 3], $0) > 0)"]);
            E::node(t, K::Bool, vec![gen_expr(g, cx, K::Int, d1.min(1))])
        }
        34 => E::node("(dateDiff('day', $0, $1) > 30)", K::Bool, vec![gen_expr(g, cx, K::Date, d1.min(1)), gen_expr(g, cx, K::Date, d1.min(1))]),
        _ => gen_cmp(g, cx, d1.min(2)),
    }
}

fn gen_in_subq(g: &mut Source, cx: &Cx) -> E {
    let ti = g.index(cx.tables.len());
    let t = &cx.tables[ti];
    let c = pick(g, &t.cols).clone();
    let alias = next_sub(cx);
    let x = gen_expr(g, cx, c.k, 1);
    let not = if g.bool_with(0.3) { "NOT " } else { "" };
    if g.bool() {
        let icx = Cx { tables: cx.tables, scope: scope_of(t, &alias), subq: false, sub_ctr: cx.sub_ctr };
        let w = gen_bool(g, &icx, 1);
        E::node(&format!("($0 {not}IN (SELECT {alias}.{} FROM {} AS {alias} WHERE $1))", c.name, t.name), K::Bool, vec![x, w])
    } else {
        E::node(&format!("($0 {not}IN (SELECT {} FROM {}))", c.name, t.name), K::Bool, vec![x])
    }
}

fn gen_exists(g: &mut Source, cx: &Cx) -> E {
    let ti = g.index(cx.tables.len());
    let t = &cx.tables[ti];
    let alias = next_sub(cx);
    let mut scope = scope_of(t, &alias);
    let corr = g.bool_with(0.5);
    if corr {
        scope.extend(cx.scope.iter().cloned());
    }
    let icx = Cx { tables: cx.tables, scope, subq: false, sub_ctr: cx.sub_ctr };
    let w = gen_bool(g, &icx, 1);
    let not = if g.bool_with(0.3) { "NOT " } else { "" };
    E::node(&format!("({not}EXISTS (SELECT 1 FROM {} AS {alias} WHERE $0))", t.name), K::Bool, vec![w])
}

// ---------------------------------------------------------------------------------------------------------
// rendering

/// sorting-key expression over a column: plain, or a (non-)monotonic function of it (KeyCondition chains)
fn key_expr(c: &Col, wrap: u8, i: usize) -> String {
    if wrap == 0 {
        return c.name.clone();
    }
    let ts: &[&str] = match c.k {
        K::Int => &["$", "intDiv($, 2)", "negate($)", "($ + 1)", "toInt8($)", "($ % 3)"],
        K::Date => &["$", "toYear($)", "toStartOfMonth($)", "toDayOfMonth($)", "toYYYYMM($)"],
        K::Str => &["$", "lower($)", "substring($, 1, 1)", "length($)"],
        K::Dec => &["$", "toInt64($)", "round($, 0)"],
        K::Float => &["$", "floor($)", "negate($)"],
        K::Bool => &["$"],
    };
    ts[(wrap as usize + i) % ts.len()].replace('$', &c.name)
}

fn part_expr(c: &Col, wrap: u8) -> String {
    let ts: &[&str] = match c.k {
        K::Int => &["$", "($ % 3)", "intDiv($, 100)"],
        K::Date => &["toYYYYMM($)", "$", "toYear($)"],
        K::Str => &["$", "length($)", "substring($, 1, 1)"],
        K::Dec => &["toInt64($)"],
        K::Float => &["isNaN($)", "sign($)"],
        K::Bool => &["$"],
    };
    ts[wrap as usize % ts.len()].replace('$', &c.name)
}

pub fn render_setup(tables: &[Table]) -> Vec<String> {
    let mut v = vec![];
    for t in tables {
        let cols: Vec<String> = t.cols.iter().map(|c| format!("{} {}", c.name, c.ty())).collect();
        let mut idx = String::new();
        let engine = match &t.engine {
            Engine::Memory => "Memory".to_string(),
            Engine::Log => "Log".to_string(),
            Engine::MergeTree { order, part, gran, idx: ix, wide, wrap, replacing } => {
                for (i, (c, kind)) in ix.iter().enumerate() {
                    idx.push_str(&format!(", INDEX i{i} {} TYPE {kind} GRANULARITY 1", t.cols[*c].name));
                }
                let ob = if order.is_empty() { "tuple()".to_string() } else { format!("({})", order.iter().enumerate().map(|(i, c)| key_expr(&t.cols[*c], *wrap, i)).collect::<Vec<_>>().join(", ")) };
                let pb = part.map(|c| format!(" PARTITION BY {}", part_expr(&t.cols[c], *wrap))).unwrap_or_default();
                let w = if *wide { 0 } else { 1_000_000_000 };
                let mt = if *replacing { "ReplacingMergeTree" } else { "MergeTree" };
                format!("{mt}{pb} ORDER BY {ob} SETTINGS index_granularity = {gran}, allow_nullable_key = 1, min_bytes_for_wide_part = {w}, min_rows_for_wide_part = 0")
            }
        };
        v.push(format!("CREATE TABLE {} ({}{idx}) ENGINE = {engine}", t.name, cols.join(", ")));
        if let Some(n) = t.big {
            let exprs: Vec<String> = t
                .cols
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    let mut p: Vec<String> = pool(c.base).iter().map(|s| if s.starts_with('\'') { s.to_string() } else { format!("'{s}'") }).collect();
                    if c.nullable {
                        p.push("NULL".into());
                    }
                    let m = [1, 7, 13, 17, 19][i % 5];
                    format!("CAST([{}][(number * {m} + intDiv(number, {})) % {} + 1] AS {})", p.join(", "), 3 + i, p.len(), c.ty())
                })
                .collect();
            v.push(format!("INSERT INTO {} SELECT {} FROM numbers({n})", t.name, exprs.join(", ")));
        }
        for b in &t.batches {
            if b.is_empty() {
                continue;
            }
            let rows: Vec<String> = b.iter().map(|r| format!("({})", r.join(", "))).collect();
            v.push(format!("INSERT INTO {} VALUES {}", t.name, rows.join(", ")));
        }
    }
    v
}

fn render_from(tables: &[Table], f: &From) -> String {
    let t0 = &tables[f.t];
    let mut s = if f.remote {
        let port = PORT.with(|p| *p.borrow());
        format!("remote('127.0.0.{{1,2}}:{port}', currentDatabase(), {}) AS r0", t0.name)
    } else if let Some(w) = &f.sub {
        format!("(SELECT * FROM {} AS x0 WHERE {}) AS r0", t0.name, w.render())
    } else {
        format!("{} AS r0", t0.name)
    };
    if f.fin {
        s.push_str(" FINAL");
    }
    for (i, j) in f.joins.iter().enumerate() {
        let t = &tables[j.t];
        match (&j.on, j.kind) {
            (_, JoinKind::Comma) => s.push_str(&format!(", {} AS r{}", t.name, i + 1)),
            (Some(on), k) => s.push_str(&format!(" {} {} AS r{} ON {}", k.sql(), t.name, i + 1, on.render())),
            (None, k) => s.push_str(&format!(" {} {} AS r{}", k.sql(), t.name, i + 1)),
        }
    }
    if let Some(c) = &f.arr {
        s.push_str(&format!(" ARRAY JOIN [{c}, NULL] AS aj"));
    }
    s
}

#[derive(serde::Serialize, serde::Deserialize, Debug, Clone)]
pub struct Check {
    pub shape: String,
    /// the unpartitioned query
    pub q: String,
    /// the three partitions recombined
    pub tlp: String,
    /// feature tag for the signature
    pub tag: String,
}

pub fn render_query(tables: &[Table], q: &Query) -> Check {
    let from = render_from(tables, &q.from);
    let p = q.pred.render();
    let parts = |sel: &str, tail: &str, kw: &str, glue: &str| -> String {
        [format!("{p}"), format!("NOT ({p})"), format!("({p}) IS NULL")]
            .iter()
            .map(|c| format!("SELECT {sel} FROM {from} {kw} {c}{tail}"))
            .collect::<Vec<_>>()
            .join(glue)
    };
    let projs = |proj: &[E]| proj.iter().enumerate().map(|(i, e)| format!("{} AS p{i}", e.render())).collect::<Vec<_>>().join(", ");
    let (qs, tlp) = match &q.shape {
        Shape::Where { proj, prewhere } if q.limit => {
            let sel = projs(proj);
            let kw = if *prewhere { "PREWHERE" } else { "WHERE" };
            let ob = format!(" ORDER BY {} LIMIT 10000", (0..proj.len()).map(|i| format!("p{i}")).collect::<Vec<_>>().join(", "));
            (format!("SELECT {sel} FROM {from}{ob}"), format!("({})", parts(&sel, &ob, kw, ")\nUNION ALL\n(")))
        }
        Shape::Distinct { proj } if q.limit => {
            let sel = format!("DISTINCT {}", projs(proj));
            let ob = format!(" ORDER BY {} LIMIT 10000", (0..proj.len()).map(|i| format!("p{i}")).collect::<Vec<_>>().join(", "));
            (format!("SELECT {sel} FROM {from}{ob}"), format!("({})", parts(&sel, &ob, "WHERE", ")\nUNION DISTINCT\n(")))
        }
        Shape::Where { proj, prewhere } => {
            let sel = projs(proj);
            let kw = if *prewhere { "PREWHERE" } else { "WHERE" };
            (format!("SELECT {sel} FROM {from}"), parts(&sel, "", kw, "\nUNION ALL\n"))
        }
        Shape::Distinct { proj } => {
            let sel = format!("DISTINCT {}", projs(proj));
            (format!("SELECT {sel} FROM {from}"), parts(&sel, "", "WHERE", "\nUNION DISTINCT\n"))
        }
        Shape::Agg { aggs } => {
            let inner: Vec<String> = aggs.iter().enumerate().map(|(i, a)| format!("{} AS g{i}", a.inner())).collect();
            let outer: Vec<String> = aggs.iter().enumerate().map(|(i, a)| format!("{}(g{i})", a.outer())).collect();
            let sel = inner.join(", ");
            (format!("SELECT {sel} FROM {from}"), format!("SELECT {} FROM (\n{}\n)", outer.join(", "), parts(&sel, "", "WHERE", "\nUNION ALL\n")))
        }
        Shape::Group { keys, aggs } => {
            let ks: Vec<String> = keys.iter().enumerate().map(|(i, k)| format!("{} AS kk{i}", k.render())).collect();
            let kn: Vec<String> = (0..keys.len()).map(|i| format!("kk{i}")).collect();
            let inner: Vec<String> = aggs.iter().enumerate().map(|(i, a)| format!("{} AS g{i}", a.inner())).collect();
            let outer: Vec<String> = aggs.iter().enumerate().map(|(i, a)| format!("{}(g{i})", a.outer())).collect();
            let sel = format!("{}, {}", ks.join(", "), inner.join(", "));
            let gb = format!(" GROUP BY {}", kn.join(", "));
            (
                format!("SELECT {sel} FROM {from}{gb}"),
                format!("SELECT {}, {} FROM (\n{}\n){gb}", kn.join(", "), outer.join(", "), parts(&sel, &gb, "WHERE", "\nUNION ALL\n")),
            )
        }
        Shape::Having { keys, aggs, wpred } => {
            let ks: Vec<String> = keys.iter().enumerate().map(|(i, k)| format!("{} AS kk{i}", k.render())).collect();
            let kn: Vec<String> = (0..keys.len()).map(|i| format!("kk{i}")).collect();
            let inner: Vec<String> = aggs.iter().enumerate().map(|(i, a)| format!("{} AS g{i}", a.inner())).collect();
            let sel = format!("{}, {}", ks.join(", "), inner.join(", "));
            let w = wpred.as_ref().map(|w| format!(" WHERE {}", w.render())).unwrap_or_default();
            let gb = format!("{w} GROUP BY {}", kn.join(", "));
            let base = format!("SELECT {sel} FROM {from}{gb}");
            let tlp = [format!("{p}"), format!("NOT ({p})"), format!("({p}) IS NULL")].iter().map(|c| format!("{base} HAVING {c}")).collect::<Vec<_>>().join("\nUNION ALL\n");
            (base, tlp)
        }
    };
    let mut tag = q.shape.name().to_string();
    if q.from.remote {
        tag.push_str("_remote");
    }
    if q.from.sub.is_some() {
        tag.push_str("_subq");
    }
    if q.from.arr.is_some() {
        tag.push_str("_arrayjoin");
    }
    if q.from.fin {
        tag.push_str("_final");
    }
    if q.limit {
        tag.push_str("_limit");
    }
    for j in &q.from.joins {
        tag.push('_');
        tag.push_str(j.kind.tag());
    }
    Check { shape: q.shape.name().into(), q: qs, tlp, tag }
}

// ---------------------------------------------------------------------------------------------------------
// shrinking (candidates need not be valid: an invalid one fails differently and is rejected)

fn shrink_expr(e: &E, visit: &mut dyn FnMut(E) -> ControlFlow<()>) -> ControlFlow<()> {
    if e.args.is_empty() {
        return ControlFlow::Continue(());
    }
    for a in &e.args {
        if a.k == e.k {
            visit(a.clone())?;
        }
    }
    // a constant of the same kind
    let simple = match e.k {
        K::Bool => vec!["1", "0", "NULL"],
        K::Int => vec!["0", "1"],
        K::Float => vec!["0."],
        K::Dec => vec!["toDecimal32('0', 2)"],
        K::Str => vec!["''", "'a'"],
        K::Date => vec!["toDate('2020-01-01')"],
    };
    for s in simple {
        visit(E::leaf(s, e.k))?;
    }
    for i in 0..e.args.len() {
        let e2 = e.clone();
        shrink_expr(&e.args[i], &mut |a| {
            let mut y = e2.clone();
            y.args[i] = a;
            visit(y)
        })?;
    }
    ControlFlow::Continue(())
}

fn shrink_vec<T: Clone>(v: &[T], min: usize, visit: &mut dyn FnMut(Vec<T>) -> ControlFlow<()>) -> ControlFlow<()> {
    if v.len() > min {
        for i in 0..v.len() {
            let mut y = v.to_vec();
            y.remove(i);
            visit(y)?;
        }
    }
    ControlFlow::Continue(())
}

fn shrink_query(q: &Query, visit: &mut dyn FnMut(Query) -> ControlFlow<()>) -> ControlFlow<()> {
    // drop the last join
    if !q.from.joins.is_empty() {
        let mut y = q.clone();
        y.from.joins.pop();
        visit(y)?;
    }
    if q.from.remote {
        let mut y = q.clone();
        y.from.remote = false;
        visit(y)?;
    }
    if q.from.sub.is_some() {
        let mut y = q.clone();
        y.from.sub = None;
        visit(y)?;
    }
    if q.from.arr.is_some() {
        let mut y = q.clone();
        y.from.arr = None;
        visit(y)?;
    }
    if q.limit {
        let mut y = q.clone();
        y.limit = false;
        visit(y)?;
    }
    if q.from.fin {
        let mut y = q.clone();
        y.from.fin = false;
        visit(y)?;
    }
    for (i, j) in q.from.joins.iter().enumerate() {
        if matches!(j.kind, JoinKind::Left | JoinKind::Right | JoinKind::Full | JoinKind::LeftSemi | JoinKind::LeftAnti) {
            let mut y = q.clone();
            y.from.joins[i].kind = JoinKind::Inner;
            visit(y)?;
        }
        if let Some(on) = &j.on {
            let q2 = q.clone();
            shrink_expr(on, &mut |e| {
                let mut y = q2.clone();
                y.from.joins[i].on = Some(e);
                visit(y)
            })?;
        }
    }
    match &q.shape {
        Shape::Where { proj, prewhere } => {
            if *prewhere {
                let mut y = q.clone();
                y.shape = Shape::Where { proj: proj.clone(), prewhere: false };
                // a different panic site (shape) would reject it anyway; keep prewhere: name differs
                let _ = y;
            }
            let q2 = q.clone();
            let pw = *prewhere;
            shrink_vec(proj, 1, &mut |p| {
                let mut y = q2.clone();
                y.shape = Shape::Where { proj: p, prewhere: pw };
                visit(y)
            })?;
        }
        Shape::Distinct { proj } => {
            let q2 = q.clone();
            shrink_vec(proj, 1, &mut |p| {
                let mut y = q2.clone();
                y.shape = Shape::Distinct { proj: p };
                visit(y)
            })?;
        }
        Shape::Agg { aggs } => {
            let q2 = q.clone();
            shrink_vec(aggs, 1, &mut |a| {
                let mut y = q2.clone();
                y.shape = Shape::Agg { aggs: a };
                visit(y)
            })?;
        }
        Shape::Group { keys, aggs } => {
            let q2 = q.clone();
            shrink_vec(aggs, 1, &mut |a| {
                let mut y = q2.clone();
                y.shape = Shape::Group { keys: keys.clone(), aggs: a };
                visit(y)
            })?;
            shrink_vec(keys, 1, &mut |k| {
                let mut y = q2.clone();
                y.shape = Shape::Group { keys: k, aggs: aggs.clone() };
                visit(y)
            })?;
        }
        Shape::Having { keys, aggs, wpred } => {
            let q2 = q.clone();
            if wpred.is_some() {
                let mut y = q.clone();
                y.shape = Shape::Having { keys: keys.clone(), aggs: aggs.clone(), wpred: None };
                visit(y)?;
            }
            shrink_vec(aggs, 1, &mut |a| {
                let mut y = q2.clone();
                y.shape = Shape::Having { keys: keys.clone(), aggs: a, wpred: wpred.clone() };
                visit(y)
            })?;
        }
    }
    let q2 = q.clone();
    shrink_expr(&q.pred, &mut |e| {
        let mut y = q2.clone();
        y.pred = e;
        visit(y)
    })?;
    // shrink the expressions inside the shape
    let q2 = q.clone();
    let mut with_exprs = |exprs: &[E], set: &dyn Fn(&mut Query, usize, E)| -> ControlFlow<()> {
        for (i, e) in exprs.iter().enumerate() {
            shrink_expr(e, &mut |e2| {
                let mut y = q2.clone();
                set(&mut y, i, e2);
                visit(y)
            })?;
        }
        ControlFlow::Continue(())
    };
    match &q.shape {
        Shape::Where { proj, .. } | Shape::Distinct { proj } => with_exprs(proj, &|y, i, e| match &mut y.shape {
            Shape::Where { proj, .. } | Shape::Distinct { proj } => proj[i] = e,
            _ => {}
        })?,
        Shape::Group { keys, .. } | Shape::Having { keys, .. } => with_exprs(keys, &|y, i, e| match &mut y.shape {
            Shape::Group { keys, .. } | Shape::Having { keys, .. } => keys[i] = e,
            _ => {}
        })?,
        _ => {}
    }
    if let Shape::Having { wpred: Some(w), .. } = &q.shape {
        with_exprs(std::slice::from_ref(w), &|y, _, e| {
            if let Shape::Having { wpred, .. } = &mut y.shape {
                *wpred = Some(e)
            }
        })?;
    }
    ControlFlow::Continue(())
}

fn referenced(c: &Case, word: &str) -> bool {
    let checks: Vec<Check> = c.queries.iter().map(|q| render_query(&c.tables, q)).collect();
    checks.iter().any(|ch| has_word(&ch.q, word) || has_word(&ch.tlp, word))
}

fn has_word(s: &str, w: &str) -> bool {
    let b = s.as_bytes();
    let mut i = 0;
    while let Some(p) = s[i..].find(w) {
        let st = i + p;
        let en = st + w.len();
        let ok_l = st == 0 || !(b[st - 1].is_ascii_alphanumeric() || b[st - 1] == b'_');
        let ok_r = en >= b.len() || !(b[en].is_ascii_alphanumeric() || b[en] == b'_');
        if ok_l && ok_r {
            return true;
        }
        i = st + 1;
    }
    false
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    // one query
    if c.queries.len() > 1 {
        for i in 0..c.queries.len() {
            visit(Case { queries: vec![c.queries[i].clone()], ..c.clone() })?;
        }
    }
    // settings
    if !c.settings.is_empty() {
        visit(Case { settings: vec![], ..c.clone() })?;
        for i in 0..c.settings.len() {
            let mut s = c.settings.clone();
            s.remove(i);
            visit(Case { settings: s, ..c.clone() })?;
        }
    }
    // unused tables: replace by an empty single-column Memory table (indices stay valid)
    for (i, t) in c.tables.iter().enumerate() {
        if (t.cols.len() > 1 || !matches!(t.engine, Engine::Memory) || !t.batches.is_empty() || t.big.is_some()) && !referenced(c, &t.name) {
            let mut y = c.clone();
            y.tables[i] = Table { name: t.name.clone(), cols: vec![t.cols[0].clone()], engine: Engine::Memory, batches: vec![], big: None };
            visit(y)?;
        }
    }
    // table data and structure
    for (i, t) in c.tables.iter().enumerate() {
        let with = |f: &dyn Fn(&mut Table)| {
            let mut y = c.clone();
            f(&mut y.tables[i]);
            y
        };
        if let Some(n) = t.big {
            visit(with(&|t| t.big = None))?;
            if n > 10 {
                visit(with(&|t| t.big = Some(n / 10)))?;
                visit(with(&|t| t.big = Some(n / 2)))?;
            }
        }
        // merge all batches into one
        if t.batches.len() > 1 {
            let all: Vec<Vec<String>> = t.batches.concat();
            visit(with(&|t| t.batches = vec![all.clone()]))?;
        }
        for (bi, b) in t.batches.iter().enumerate() {
            visit(with(&|t| {
                t.batches.remove(bi);
            }))?;
            if b.len() > 1 {
                let h = b.len() / 2;
                visit(with(&|t| t.batches[bi] = b[..h].to_vec()))?;
                visit(with(&|t| t.batches[bi] = b[h..].to_vec()))?;
                for r in 0..b.len() {
                    visit(with(&|t| {
                        t.batches[bi].remove(r);
                    }))?;
                }
            }
        }
        match &t.engine {
            Engine::MergeTree { order, part, gran, idx, wide, wrap, replacing } => {
                visit(with(&|t| t.engine = Engine::Memory))?;
                if !idx.is_empty() {
                    visit(with(&|t| t.engine = Engine::MergeTree { order: order.clone(), part: *part, gran: *gran, idx: vec![], wide: *wide, wrap: *wrap, replacing: *replacing }))?;
                }
                if part.is_some() {
                    visit(with(&|t| t.engine = Engine::MergeTree { order: order.clone(), part: None, gran: *gran, idx: idx.clone(), wide: *wide, wrap: *wrap, replacing: *replacing }))?;
                }
                if !order.is_empty() {
                    visit(with(&|t| t.engine = Engine::MergeTree { order: vec![], part: *part, gran: *gran, idx: idx.clone(), wide: *wide, wrap: *wrap, replacing: *replacing }))?;
                }
                if *gran != 8192 {
                    visit(with(&|t| t.engine = Engine::MergeTree { order: order.clone(), part: *part, gran: 8192, idx: idx.clone(), wide: *wide, wrap: *wrap, replacing: *replacing }))?;
                }
            }
            Engine::Log => visit(with(&|t| t.engine = Engine::Memory))?,
            Engine::Memory => {}
        }
        // drop columns nobody references (engine keys refer by index: only drop when not used there)
        for (ci, col) in t.cols.iter().enumerate() {
            if t.cols.len() > 1 && !referenced(c, &col.name) {
                let used_by_engine = match &t.engine {
                    Engine::MergeTree { order, part, idx, .. } => order.contains(&ci) || *part == Some(ci) || idx.iter().any(|x| x.0 == ci),
                    _ => false,
                };
                if !used_by_engine {
                    visit(with(&|t| {
                        t.cols.remove(ci);
                        for b in t.batches.iter_mut() {
                            for r in b.iter_mut() {
                                r.remove(ci);
                            }
                        }
                        if let Engine::MergeTree { order, part, idx, .. } = &mut t.engine {
                            for o in order.iter_mut() {
                                if *o > ci {
                                    *o -= 1;
                                }
                            }
                            if let Some(p) = part {
                                if *p > ci {
                                    *p -= 1;
                                }
                            }
                            for x in idx.iter_mut() {
                                if x.0 > ci {
                                    x.0 -= 1;
                                }
                            }
                        }
                    }))?;
                }
            }
            if col.nullable {
                // values become simpler: NULL -> first pool value
                let ci2 = ci;
                visit(with(&|t| {
                    t.cols[ci2].nullable = false;
                    let p0 = pool(t.cols[ci2].base)[0].to_string();
                    for b in t.batches.iter_mut() {
                        for r in b.iter_mut() {
                            if r[ci2] == "NULL" {
                                r[ci2] = p0.clone();
                            }
                        }
                    }
                }))?;
            }
            if col.lc {
                visit(with(&|t| t.cols[ci].lc = false))?;
            }
        }
        // simpler values
        let p0 = |ci: usize| pool(t.cols[ci].base)[0].to_string();
        for (bi, b) in t.batches.iter().enumerate() {
            for (ri, r) in b.iter().enumerate() {
                for (ci, v) in r.iter().enumerate() {
                    if *v != p0(ci) && *v != "NULL" {
                        let nv = p0(ci);
                        visit(with(&|t| t.batches[bi][ri][ci] = nv.clone()))?;
                    }
                }
            }
        }
    }
    for (qi, q) in c.queries.iter().enumerate() {
        shrink_query(q, &mut |q2| {
            let mut y = c.clone();
            y.queries[qi] = q2;
            visit(y)
        })?;
    }
    ControlFlow::Continue(())
}

pub fn case_size(c: &Case) -> usize {
    c.queries.iter().map(|q| q.pred.size()).sum()
}
