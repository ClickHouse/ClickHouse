//! Case model, generator, renderer and shrinker for the JOIN differential.
use ephyra::Source;
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Base {
    UInt8,
    Int16,
    Int32,
    UInt32,
    Int64,
    UInt64,
    Str,
    Fixed2,
}

impl Base {
    pub fn is_num(self) -> bool {
        !matches!(self, Base::Str | Base::Fixed2)
    }
    pub fn name(self) -> &'static str {
        match self {
            Base::UInt8 => "UInt8",
            Base::Int16 => "Int16",
            Base::Int32 => "Int32",
            Base::UInt32 => "UInt32",
            Base::Int64 => "Int64",
            Base::UInt64 => "UInt64",
            Base::Str => "String",
            Base::Fixed2 => "FixedString(2)",
        }
    }
    pub fn range(self) -> (i128, i128) {
        match self {
            Base::UInt8 => (0, 255),
            Base::Int16 => (-32768, 32767),
            Base::Int32 => (i32::MIN as i128, i32::MAX as i128),
            Base::UInt32 => (0, u32::MAX as i128),
            Base::Int64 => (i64::MIN as i128, i64::MAX as i128),
            Base::UInt64 => (0, u64::MAX as i128),
            _ => (0, 0),
        }
    }
}

const NUM_BASES: [Base; 6] = [Base::UInt8, Base::Int16, Base::Int32, Base::UInt32, Base::Int64, Base::UInt64];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ty {
    pub base: Base,
    pub nullable: bool,
    pub lc: bool,
}

impl Ty {
    pub fn render(&self) -> String {
        let mut s = self.base.name().to_string();
        if self.nullable {
            s = format!("Nullable({s})");
        }
        if self.lc {
            s = format!("LowCardinality({s})");
        }
        s
    }
    pub fn holds(&self, v: &V) -> bool {
        match v {
            V::Null => self.nullable,
            V::I(x) => {
                let (lo, hi) = self.base.range();
                self.base.is_num() && *x >= lo && *x <= hi
            }
            V::S(b) => match self.base {
                Base::Str => true,
                Base::Fixed2 => b.len() == 2,
                _ => false,
            },
        }
    }
    /// value of a cell that a JOIN fills for a row without a match (join_use_nulls = 0)
    pub fn default_v(&self) -> V {
        if self.nullable {
            V::Null
        } else {
            match self.base {
                Base::Str => V::S(vec![]),
                Base::Fixed2 => V::S(vec![0, 0]),
                _ => V::I(0),
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum V {
    Null,
    I(i128),
    S(Vec<u8>),
}

impl V {
    pub fn sql(&self) -> String {
        match self {
            V::Null => "NULL".into(),
            V::I(x) => x.to_string(),
            V::S(b) => chdriver::lit(&String::from_utf8_lossy(b)),
        }
    }
    /// TSV rendering as ClickHouse prints it
    pub fn tsv(&self) -> String {
        match self {
            V::Null => "\\N".into(),
            V::I(x) => x.to_string(),
            V::S(b) => {
                let mut o = String::new();
                for &c in b {
                    match c {
                        0 => o.push_str("\\0"),
                        b'\t' => o.push_str("\\t"),
                        b'\n' => o.push_str("\\n"),
                        b'\\' => o.push_str("\\\\"),
                        c => o.push(c as char),
                    }
                }
                o
            }
        }
    }
}

/// column names; k and t are numeric, s is a string, p is either
pub const COLS: [&str; 4] = ["k", "s", "t", "p"];

#[derive(Clone, Debug, PartialEq)]
pub struct Bulk {
    pub n: u64,
    pub mul: [u64; 4],
    pub modu: [u64; 4],
    pub null_every: [u64; 4],
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Engine {
    Memory,
    MergeTree(u8), // 0 tuple(), 1 k, 2 s, 3 (k, t)
    Log,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Table {
    pub tys: [Ty; 4],
    pub rows: Vec<[V; 4]>,
    pub bulk: Option<Bulk>,
    pub engine: Engine,
    pub chunks: u8,
}

impl Table {
    pub fn bulk_val(&self, c: usize, n: u64) -> V {
        let b = self.bulk.as_ref().unwrap();
        let ty = self.tys[c];
        if ty.nullable && b.null_every[c] > 0 && n % b.null_every[c] == 0 {
            return V::Null;
        }
        let x = (n.wrapping_mul(b.mul[c]) + c as u64) % b.modu[c];
        match ty.base {
            Base::Str => V::S(x.to_string().into_bytes()),
            Base::Fixed2 => {
                let mut s = x.to_string().into_bytes();
                s.resize(2, 0);
                V::S(s)
            }
            _ => V::I(x as i128),
        }
    }
    pub fn all_rows(&self) -> Vec<[V; 4]> {
        let mut v = self.rows.clone();
        if let Some(b) = &self.bulk {
            for n in 0..b.n {
                v.push([self.bulk_val(0, n), self.bulk_val(1, n), self.bulk_val(2, n), self.bulk_val(3, n)]);
            }
        }
        v
    }
    pub fn nrows(&self) -> u64 {
        self.rows.len() as u64 + self.bulk.as_ref().map_or(0, |b| b.n)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Inner,
    Left,
    Right,
    Full,
    Cross,
    Paste,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Strict {
    All,
    Any,
    Semi,
    Anti,
    Asof,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fx {
    None,
    Plus1,
    Mod3,
    ToStr,
    Lower,
    Len,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Side {
    pub tab: usize,
    pub col: usize,
    pub fx: Fx,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CmpOp {
    Lt,
    Le,
    Gt,
    Ge,
    Ne,
}

impl CmpOp {
    pub fn sql(self) -> &'static str {
        match self {
            CmpOp::Lt => "<",
            CmpOp::Le => "<=",
            CmpOp::Gt => ">",
            CmpOp::Ge => ">=",
            CmpOp::Ne => "!=",
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Pred {
    IsNull,
    NotNull,
    EqLit(V),
    NeLit(V),
    GtLit(V),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Atom {
    Eq(Side, Side),
    /// isNotDistinctFrom(l, r), or with `true` spelled `(l = r OR (l IS NULL AND r IS NULL))`
    NotDistinct(Side, Side, bool),
    Cmp(CmpOp, Side, Side),
    Filt(usize, usize, Pred),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Cond {
    None,
    Using(Vec<usize>),
    On(Vec<Vec<Atom>>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct Join {
    pub kind: Kind,
    pub strict: Strict,
    pub cond: Cond,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub joins: Vec<Join>,
    pub wh: Option<Atom>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Algo {
    pub name: String,
    pub extra: Vec<(String, String)>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Variant {
    pub algo: Option<Algo>,
    pub toggles: Vec<(String, String)>,
    /// the variant reads the right table of the first JOIN from a `Join`-engine copy `t1j`
    pub join_engine: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Case {
    pub tables: Vec<Table>,
    pub q: Query,
    pub join_use_nulls: bool,
    pub variant: Variant,
    /// bit i keeps projection item i (all bits: every item)
    pub sel: u64,
    /// 0: rows, 1: count(), 2: count() and sum(cityHash64(items))
    pub agg: u8,
    /// ORDER BY every output column LIMIT n
    pub limit: Option<u32>,
    /// project every column of both tables (the ANY/SEMI validity check; not generated)
    pub full_proj: bool,
    /// the right side of the first JOIN is a derived table over t1
    pub view: Option<View>,
    /// the variant reads t0 from 2 shards (`remote('127.0.0.{1,2}')`, the same table twice) with GLOBAL JOINs;
    /// the base reads `t0 UNION ALL t0` locally (join.mdx: a GLOBAL RIGHT JOIN returns the preserved rows once)
    pub dist: bool,
}

pub static TCP_PORT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(19104);

#[derive(Clone, Debug, PartialEq)]
pub enum View {
    /// GROUP BY `keys` (other columns min/max), modifier 0 none, 1 ROLLUP, 2 CUBE, 3 TOTALS
    GroupBy { keys: Vec<usize>, modifier: u8, use_nulls: bool },
    Distinct,
    /// GROUP BY t1.k, but the output column k is intDiv(t1.k, 2): not unique
    ExprKey,
    /// two GROUP BY k subqueries in UNION ALL: not unique
    UnionAll,
    /// GROUP BY k, then ARRAY JOIN of a 2-element array: not unique
    ArrayJoin,
    /// ORDER BY all LIMIT 1 BY k: unique by k
    LimitBy,
    /// GROUP BY k ORDER BY k LIMIT n
    GroupLimit(u32),
}

fn agg_cols(keys: &[usize]) -> String {
    (0..4)
        .map(|c| if keys.contains(&c) { COLS[c].to_string() } else { format!("{}(t1.{}) AS {}", if c % 2 == 0 { "max" } else { "min" }, COLS[c], COLS[c]) })
        .collect::<Vec<_>>()
        .join(", ")
}

/// a distributed left side duplicates every left row; ANY INNER keeps one row per key and shard, PASTE
/// depends on the row order, and a `Join`-engine table cannot be sent with GLOBAL
pub fn dist_ok(c: &Case) -> bool {
    let j = &c.q.joins[0];
    // the totals row of a `WITH TOTALS` subquery reaches the result of a local JOIN but not of a GLOBAL one
    // (the subquery is shipped as a temporary table); totals propagation through JOIN is not documented
    let totals = matches!(c.view, Some(View::GroupBy { modifier: 3, .. }));
    j.kind != Kind::Paste && !(j.strict == Strict::Any && j.kind == Kind::Inner) && !c.variant.join_engine && !totals
}

pub fn render_view(v: &View) -> String {
    match v {
        View::GroupBy { keys, modifier, use_nulls } => {
            let kl: Vec<&str> = keys.iter().map(|&k| COLS[k]).collect();
            let m = [" ", " WITH ROLLUP ", " WITH CUBE ", " WITH TOTALS "][*modifier as usize];
            let st = if *use_nulls { " SETTINGS group_by_use_nulls = 1" } else { "" };
            format!("SELECT {} FROM t1 GROUP BY {}{m}{st}", agg_cols(keys), kl.join(", ")).replace("  ", " ").trim_end().to_string()
        }
        View::Distinct => "SELECT DISTINCT k, s, t, p FROM t1".into(),
        View::ExprKey => "SELECT intDiv(t1.k, 2) AS k, min(t1.s) AS s, max(t1.t) AS t, min(t1.p) AS p FROM t1 GROUP BY t1.k".into(),
        View::UnionAll => format!("SELECT {0} FROM t1 GROUP BY k UNION ALL SELECT {0} FROM t1 GROUP BY k", agg_cols(&[0])),
        View::ArrayJoin => format!("SELECT k, s, t, p FROM (SELECT {} FROM t1 GROUP BY k) AS g ARRAY JOIN [1, 2] AS _x", agg_cols(&[0])),
        View::LimitBy => "SELECT k, s, t, p FROM t1 ORDER BY k, s, t, p LIMIT 1 BY k".into(),
        View::GroupLimit(n) => format!("SELECT {} FROM t1 GROUP BY k ORDER BY k LIMIT {n}", agg_cols(&[0])),
    }
}

fn gen_view(g: &mut Source) -> View {
    match g.int(0u8..=9) {
        0..=3 => {
            let mut keys: Vec<usize> = (0..4).filter(|_| g.bool_with(0.3)).collect();
            if keys.is_empty() || g.bool() {
                keys = vec![0];
            }
            View::GroupBy { keys, modifier: *g.weighted(&[(5, 0u8), (2, 1), (1, 2), (2, 3)]), use_nulls: g.bool_with(0.3) }
        }
        4 => View::Distinct,
        5 => View::ExprKey,
        6 => View::UnionAll,
        7 => View::ArrayJoin,
        8 => View::LimitBy,
        _ => View::GroupLimit(*g.pick(&[1u32, 2, 3])),
    }
}

// ---------------------------------------------------------------- generation

const NUM_DOM: [i128; 17] = [
    -2,
    -1,
    0,
    1,
    2,
    3,
    4,
    5,
    255,
    256,
    65535,
    2147483647,
    -2147483648,
    4294967295,
    9223372036854775807,
    -9223372036854775808,
    18446744073709551615,
];
const STR_DOM: [&str; 8] = ["", "a", "b", "ab", "ba", "A", "1", "2"];

fn gen_ty(g: &mut Source, num: bool) -> Ty {
    let base = if num {
        *g.weighted(&[(2, Base::UInt8), (2, Base::Int16), (5, Base::Int32), (2, Base::UInt32), (2, Base::Int64), (3, Base::UInt64)])
    } else {
        *g.weighted(&[(4, Base::Str), (1, Base::Fixed2)])
    };
    let nullable = g.bool_with(0.3);
    let lc = g.bool_with(if num { 0.08 } else { 0.3 });
    Ty { base, nullable, lc }
}

fn gen_val(g: &mut Source, ty: Ty) -> V {
    if ty.nullable && g.bool_with(0.15) {
        return V::Null;
    }
    if ty.base.is_num() {
        let (lo, hi) = ty.base.range();
        let x = if g.bool_with(0.85) { g.int(0i64..=4) as i128 } else { *g.pick(&NUM_DOM) };
        let x = if x < lo || x > hi { g.int(0i64..=4) as i128 } else { x };
        V::I(x)
    } else {
        let mut b = g.pick(&STR_DOM).as_bytes().to_vec();
        if ty.base == Base::Fixed2 {
            b.resize(2, 0);
        }
        V::S(b)
    }
}

fn gen_table(g: &mut Source, allow_bulk: bool) -> Table {
    gen_table_n(g, if allow_bulk { 0.12 } else { 0.0 }, &[100u64, 1000, 70000, 140000])
}

fn gen_table_n(g: &mut Source, p_bulk: f64, sizes: &[u64]) -> Table {
    let p_num = g.bool();
    let tys = [gen_ty(g, true), gen_ty(g, false), gen_ty(g, true), gen_ty(g, p_num)];
    let n = *g.weighted(&[(1, 0usize), (6, 3), (6, 6), (4, 10), (2, 16)]);
    let n = g.int(0..=n);
    let rows = (0..n).map(|_| [gen_val(g, tys[0]), gen_val(g, tys[1]), gen_val(g, tys[2]), gen_val(g, tys[3])]).collect();
    let bulk = if p_bulk > 0.0 && g.bool_with(p_bulk) {
        let n = *g.pick(sizes);
        let mut b = Bulk { n, mul: [1; 4], modu: [10; 4], null_every: [0; 4] };
        for c in 0..4 {
            b.mul[c] = *g.pick(&[1u64, 7, 13]);
            b.modu[c] = *g.pick(&[8u64, 20, 99]);
            b.null_every[c] = *g.pick(&[0u64, 3, 10]);
        }
        Some(b)
    } else {
        None
    };
    let engine = *g.weighted(&[(4, Engine::Memory), (2, Engine::MergeTree(0)), (2, Engine::MergeTree(1)), (1, Engine::MergeTree(2)), (1, Engine::MergeTree(3)), (1, Engine::Log)]);
    let chunks = *g.weighted(&[(5, 1u8), (2, 2), (1, 3)]);
    Table { tys, rows, bulk, engine, chunks }
}

fn family_num(t: &Table, col: usize, fx: Fx) -> bool {
    match fx {
        Fx::None => t.tys[col].base.is_num(),
        Fx::Plus1 | Fx::Mod3 | Fx::Len => true,
        Fx::ToStr | Fx::Lower => false,
    }
}

fn fx_ok(t: &Table, col: usize, fx: Fx) -> bool {
    let num = t.tys[col].base.is_num();
    match fx {
        Fx::None | Fx::ToStr => true,
        Fx::Plus1 | Fx::Mod3 => num,
        Fx::Lower | Fx::Len => !num,
    }
}

/// a side whose result family is `num`
fn gen_side(g: &mut Source, tables: &[Table], tab: usize, num: bool, plain: bool) -> Side {
    for _ in 0..20 {
        let col = g.index(4);
        let fx = if plain || g.bool_with(0.75) {
            Fx::None
        } else {
            *g.pick(&[Fx::Plus1, Fx::Mod3, Fx::ToStr, Fx::Lower, Fx::Len])
        };
        if fx_ok(&tables[tab], col, fx) && family_num(&tables[tab], col, fx) == num {
            return Side { tab, col, fx };
        }
    }
    Side { tab, col: if num { 0 } else { 1 }, fx: Fx::None }
}

fn gen_eq(g: &mut Source, tables: &[Table], left: &[usize], right: usize) -> Atom {
    let lt = *g.pick(left);
    if g.bool_with(0.6) {
        // same-named plain columns
        let col = *g.weighted(&[(3, 0usize), (2, 1), (1, 2), (1, 3)]);
        let l = Side { tab: lt, col, fx: Fx::None };
        let r = Side { tab: right, col, fx: Fx::None };
        if tables[lt].tys[col].base.is_num() == tables[right].tys[col].base.is_num() {
            return if g.bool_with(0.15) { Atom::NotDistinct(l, r, g.bool()) } else { Atom::Eq(l, r) };
        }
    }
    let num = g.bool();
    let l = gen_side(g, tables, lt, num, false);
    let r = gen_side(g, tables, right, num, false);
    if g.bool_with(0.08) && l.fx == Fx::None && r.fx == Fx::None {
        Atom::NotDistinct(l, r, g.bool())
    } else if g.bool() {
        Atom::Eq(l, r)
    } else {
        Atom::Eq(r, l)
    }
}

fn gen_pred(g: &mut Source, t: &Table, col: usize) -> Pred {
    let ty = t.tys[col];
    match g.int(0u8..=4) {
        0 if ty.nullable => Pred::IsNull,
        1 if ty.nullable => Pred::NotNull,
        2 => Pred::NeLit(gen_val(g, Ty { nullable: false, ..ty })),
        3 => Pred::GtLit(gen_val(g, Ty { nullable: false, ..ty })),
        _ => Pred::EqLit(gen_val(g, Ty { nullable: false, ..ty })),
    }
}

fn gen_cmp(g: &mut Source, tables: &[Table], left: &[usize], right: usize) -> Atom {
    let lt = *g.pick(left);
    let num = g.bool_with(0.8);
    let (pl, pr) = (g.bool_with(0.7), g.bool_with(0.7));
    let l = gen_side(g, tables, lt, num, pl);
    let r = gen_side(g, tables, right, num, pr);
    let op = *g.pick(&[CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge, CmpOp::Ne]);
    Atom::Cmp(op, l, r)
}

fn gen_on(g: &mut Source, tables: &[Table], left: &[usize], right: usize, strict: Strict) -> Vec<Vec<Atom>> {
    if strict == Strict::Asof {
        let lt = *g.pick(left);
        let mut conj = vec![];
        let neq = *g.weighted(&[(4, 1usize), (1, 2)]);
        for _ in 0..neq {
            conj.push(gen_eq(g, tables, left, right));
        }
        let op = *g.pick(&[CmpOp::Lt, CmpOp::Le, CmpOp::Gt, CmpOp::Ge]);
        let (l, r) = (Side { tab: lt, col: 2, fx: Fx::None }, Side { tab: right, col: 2, fx: Fx::None });
        conj.push(if g.bool() { Atom::Cmp(op, l, r) } else { Atom::Cmp(op, r, l) });
        return vec![conj];
    }
    let ndisj = *g.weighted(&[(85, 1usize), (15, 2)]);
    let mut out = vec![];
    for _ in 0..ndisj {
        let mut conj = vec![];
        let neq = *g.weighted(&[(12, 1usize), (5, 2), (1, 3), (2, 0)]);
        for _ in 0..neq {
            conj.push(gen_eq(g, tables, left, right));
        }
        if neq == 0 || g.bool_with(0.2) {
            conj.push(gen_cmp(g, tables, left, right));
            if neq == 0 && g.bool_with(0.5) {
                conj.push(gen_cmp(g, tables, left, right));
            }
        }
        if g.bool_with(0.15) {
            let mut tabs = left.to_vec();
            tabs.push(right);
            let t = *g.pick(&tabs);
            let col = g.index(4);
            conj.push(Atom::Filt(t, col, gen_pred(g, &tables[t], col)));
        }
        out.push(conj);
    }
    out
}

fn gen_join(g: &mut Source, tables: &[Table], idx: usize) -> Join {
    let right = idx + 1;
    let left: Vec<usize> = (0..=idx).collect();
    let strict = if idx == 0 {
        *g.weighted(&[(50, Strict::All), (10, Strict::Any), (10, Strict::Semi), (10, Strict::Anti), (8, Strict::Asof)])
    } else {
        Strict::All
    };
    let kind = match strict {
        Strict::All => *g.weighted(&[(25, Kind::Inner), (25, Kind::Left), (15, Kind::Right), (15, Kind::Full), (5, Kind::Cross), (if idx == 0 { 2 } else { 0 }, Kind::Paste)]),
        Strict::Any => *g.pick(&[Kind::Inner, Kind::Left, Kind::Right]),
        Strict::Semi | Strict::Anti => *g.pick(&[Kind::Left, Kind::Right]),
        Strict::Asof => *g.pick(&[Kind::Inner, Kind::Left]),
    };
    let cond = if matches!(kind, Kind::Cross | Kind::Paste) {
        Cond::None
    } else if idx == 0 && strict != Strict::Asof && g.bool_with(0.2) {
        let mut cols: Vec<usize> = (0..3).filter(|_| g.bool_with(0.5)).collect();
        if cols.is_empty() {
            cols.push(0);
        }
        // USING needs compatible families (k, t numeric, s string): always true for 0..3
        Cond::Using(cols)
    } else {
        Cond::On(gen_on(g, tables, &left, right, strict))
    };
    Join { kind, strict, cond }
}

pub fn gen_case(g: &mut Source) -> Case {
    let three = g.bool_with(0.3);
    let ntab = if three { 3 } else { 2 };
    let bulk_tab = g.index(ntab);
    let mut tables = vec![];
    let both_bulk = g.bool_with(0.08);
    for i in 0..ntab {
        if both_bulk && i < 2 {
            // two medium tables: real hash tables, spills to several grace buckets, parallel build
            tables.push(gen_table_n(g, 1.0, &[300u64, 1000, 3000]));
        } else {
            tables.push(gen_table(g, i == bulk_tab && !both_bulk));
        }
    }
    let mut joins = vec![gen_join(g, &tables, 0)];
    if three {
        if matches!(joins[0].strict, Strict::All | Strict::Anti) && joins[0].kind != Kind::Paste {
            joins.push(gen_join(g, &tables, 1));
        } else {
            tables.pop();
        }
    }
    let wh = if g.bool_with(0.25) {
        let allowed = where_tables(&joins, tables.len());
        if allowed.len() >= 2 && g.bool_with(0.4) {
            let l = allowed[0];
            let r = allowed[allowed.len() - 1];
            Some(if g.bool() { gen_cmp(g, &tables, &[l], r) } else { gen_eq(g, &tables, &[l], r) })
        } else {
            let t = *g.pick(&allowed);
            let col = g.index(4);
            Some(Atom::Filt(t, col, gen_pred(g, &tables[t], col)))
        }
    } else {
        None
    };
    let variant = gen_variant(g);
    let sel = if g.bool_with(0.3) { g.int(1u64..=255) | g.int(1u64..=255) << 8 } else { u64::MAX };
    let agg = *g.weighted(&[(8, 0u8), (1, 1), (1, 2)]);
    let limit = if agg == 0 && g.bool_with(0.12) { Some(*g.pick(&[1u32, 2, 5])) } else { None };
    let mut c = Case { tables, q: Query { joins, wh }, join_use_nulls: g.bool_with(0.3), variant, sel, agg, limit, full_proj: false, view: None, dist: false };
    if c.q.joins[0].kind != Kind::Paste && c.q.joins[0].kind != Kind::Cross && g.bool_with(0.25) {
        c.view = Some(gen_view(g));
        if g.bool() {
            // read no column of the derived table: what query_plan_remove_unused_joins looks for
            if let Some(items) = projection_all(&c) {
                let mut m = 0u64;
                for (i, it) in items.iter().enumerate() {
                    if matches!(it, Item::Merged(_) | Item::Col(0, _)) {
                        m |= 1 << i;
                    }
                }
                c.sel = if m == 0 { u64::MAX } else { m };
            }
        }
        if g.bool() && !c.variant.toggles.iter().any(|(k, _)| k == "query_plan_remove_unused_joins") {
            c.variant.toggles.push(("query_plan_remove_unused_joins".into(), "0".into()));
        }
    }
    if join_engine_keys(&c).is_some() && g.bool_with(0.3) {
        c.variant.join_engine = true;
    }
    if dist_ok(&c) && g.bool_with(0.2) {
        c.dist = true;
    }
    if both_bulk {
        // up to millions of joined rows: compare count() and a hash sum instead of the rows
        c.agg = 2;
        c.limit = None;
    }
    c
}

/// tables whose columns are deterministic after the first join (ANY/SEMI pick an arbitrary row of the other side)
pub fn where_tables(joins: &[Join], ntab: usize) -> Vec<usize> {
    let j = &joins[0];
    match (j.strict, j.kind) {
        (Strict::Any | Strict::Semi | Strict::Asof, Kind::Left | Kind::Inner) => vec![0],
        (Strict::Any | Strict::Semi, Kind::Right) => vec![1],
        _ => (0..ntab).collect(),
    }
}

pub const TOGGLES: &[(&str, &[&str])] = &[
    ("query_plan_join_swap_table", &["true", "false"]),
    ("query_plan_convert_outer_join_to_inner_join", &["0"]),
    ("query_plan_convert_any_join_to_semi_or_anti_join", &["0"]),
    ("max_threads", &["1", "2", "8"]),
    ("max_block_size", &["1", "2", "3", "7", "100"]),
    ("hash_join_layout", &["serial", "parallel"]),
    ("parallel_hash_join_threshold", &["0"]),
    ("enable_amac_in_hash_join", &["on", "off"]),
    ("enable_hash_join_row_store", &["0", "1"]),
    ("min_rows_ratio_for_hash_join_row_store", &["0"]),
    ("min_string_column_bytes_for_hash_join_row_store", &["1"]),
    ("enable_join_key_only_hash_tables", &["0"]),
    ("enable_join_fixed_hash_table_conversion", &["0"]),
    ("enable_packed_string_keys_in_hash_join", &["0"]),
    ("min_rows_for_packed_string_keys_in_hash_join", &["0"]),
    ("enable_join_runtime_filters", &["0", "1"]),
    ("join_runtime_filter_exact_values_limit", &["0", "1", "3"]),
    ("join_runtime_filter_min_probe_rows", &["0"]),
    ("enable_join_transitive_predicates", &["0"]),
    ("query_plan_optimize_join_order_algorithm", &["greedy", "dpsize,greedy", "dphyp,greedy", "dphyp,dpsub,greedy"]),
    ("query_plan_optimize_join_order_limit", &["0"]),
    ("query_plan_join_shard_by_pk_ranges", &["0", "1"]),
    ("parallel_non_joined_rows_processing", &["0"]),
    ("join_output_by_rowlist_perkey_rows_threshold", &["0"]),
    ("allow_join_right_table_sorting", &["1"]),
    ("join_to_sort_minimum_perkey_rows", &["0"]),
    ("cross_join_min_rows_to_compress", &["1"]),
    ("max_joined_block_size_rows", &["1", "3"]),
    ("joined_block_split_single_row", &["1"]),
    ("query_plan_merge_filter_into_join_condition", &["0"]),
    ("use_join_disjunctions_push_down", &["0", "1"]),
    ("query_plan_remove_unused_joins", &["0"]),
    ("query_plan_propagate_predicate_across_join", &["0"]),
    ("query_plan_convert_join_to_in", &["1"]),
    ("query_plan_filter_push_down", &["0"]),
    ("join_any_take_last_row", &["1"]),
    ("enable_robin_hood_hash_for_joins", &["1"]),
    ("enable_software_prefetch_in_join", &["1"]),
    ("collect_hash_table_stats_during_joins", &["0"]),
    ("query_plan_join_multiway_merge", &["1"]),
    ("enable_join_seal_gated_reading", &["1"]),
    ("allow_block_nested_loop_join", &["1"]),
    ("max_rows_in_set_to_optimize_join", &["0", "1"]),
    ("enable_analyzer", &["0"]),
];

fn gen_algo(g: &mut Source) -> Option<Algo> {
    let names: &[(u32, &str)] = &[
        (6, "hash"),
        (6, "parallel_hash"),
        (10, "grace_hash"),
        (8, "partial_merge"),
        (8, "full_sorting_merge"),
        (5, "parallel_full_sorting_merge"),
        (6, "auto"),
        (3, "direct"),
        (3, "direct,hash"),
        (4, "inequality"),
        (2, "inequality,hash"),
        (2, "prefer_partial_merge"),
        (3, "full_sorting_merge,hash"),
        (6, ""),
    ];
    let name = g.weighted(names).to_string();
    if name.is_empty() {
        return None;
    }
    let mut extra: Vec<(String, String)> = vec![];
    let mut push = |k: &str, v: &str| extra.push((k.to_string(), v.to_string()));
    match name.as_str() {
        "grace_hash" => {
            let b = *g.pick(&["2048", "16384", "262144", "4194304"]);
            push("max_bytes_before_external_join", b);
            push("grace_hash_join_initial_buckets", g.pick(&["1", "2", "3", "8"]));
        }
        "hash" | "parallel_hash" if g.bool_with(0.4) => {
            push("max_bytes_before_external_join", g.pick(&["2048", "16384", "262144"]));
        }
        "auto" => {
            push("max_bytes_in_join", g.pick(&["1", "100", "10000"]));
            // without a spill threshold `auto` switches to partial_merge at the hard limit (JoinSwitcher)
            if g.bool() {
                push("max_bytes_ratio_before_external_join", "0");
            }
        }
        "partial_merge" | "prefer_partial_merge" if g.bool() => {
            push("partial_merge_join_rows_in_right_blocks", g.pick(&["1", "2", "7"]));
            if g.bool() {
                push("partial_merge_join_left_table_buffer_bytes", g.pick(&["0", "1", "1000"]));
            }
        }
        _ => {}
    }
    Some(Algo { name, extra })
}

pub fn gen_variant(g: &mut Source) -> Variant {
    let algo = gen_algo(g);
    let n = *g.weighted(&[(3, 0usize), (4, 1), (2, 2), (1, 4)]);
    let n = if algo.is_none() { n.max(1) } else { n };
    let mut toggles: Vec<(String, String)> = vec![];
    for _ in 0..n {
        let (k, vals) = *g.pick(TOGGLES);
        if toggles.iter().any(|(x, _)| x == k) {
            continue;
        }
        let v = g.pick(vals).to_string();
        // runtime filters only act above a probe-side row count: lower it so small tables reach them
        if k == "enable_join_runtime_filters" && v == "1" {
            toggles.push(("join_runtime_filter_min_probe_rows".into(), "0".into()));
            toggles.push(("join_runtime_filter_blocks_to_skip_before_reenabling".into(), "0".into()));
        }
        toggles.push((k.to_string(), v));
    }
    Variant { algo, toggles, join_engine: false }
}

// ---------------------------------------------------------------- rendering

pub fn tname(i: usize) -> String {
    format!("t{i}")
}

pub fn render_setup_case(c: &Case) -> Vec<String> {
    let mut v = render_setup(&c.tables);
    v.push("DROP TABLE IF EXISTS t1j".into());
    if c.variant.join_engine {
        let j = &c.q.joins[0];
        let keys = join_engine_keys(c).unwrap();
        let t = &c.tables[1];
        let cols: Vec<String> = (0..4).map(|k| format!("{} {}", COLS[k], t.tys[k].render())).collect();
        let strict = format!("{:?}", j.strict).to_uppercase();
        let kind = format!("{:?}", j.kind).to_uppercase();
        let keys: Vec<&str> = keys.iter().map(|&k| COLS[k]).collect();
        v.push(format!("CREATE TABLE t1j ({}) ENGINE = Join({strict}, {kind}, {}) SETTINGS join_use_nulls = {}", cols.join(", "), keys.join(", "), c.join_use_nulls as u8));
        v.push("INSERT INTO t1j SELECT * FROM t1".into());
    }
    v
}

pub fn render_setup(tables: &[Table]) -> Vec<String> {
    let mut v = vec![];
    for i in 0..3 {
        v.push(format!("DROP TABLE IF EXISTS {}", tname(i)));
    }
    for (i, t) in tables.iter().enumerate() {
        let cols: Vec<String> = (0..4).map(|c| format!("{} {}", COLS[c], t.tys[c].render())).collect();
        let eng = match t.engine {
            Engine::Memory => "Memory".to_string(),
            Engine::Log => "Log".to_string(),
            Engine::MergeTree(o) => {
                let ob = ["tuple()", "k", "s", "(k, t)"][o as usize];
                format!("MergeTree ORDER BY {ob} SETTINGS allow_nullable_key = 1")
            }
        };
        v.push(format!("CREATE TABLE {} ({}) ENGINE = {}", tname(i), cols.join(", "), eng));
        let chunks = (t.chunks as usize).max(1);
        if !t.rows.is_empty() {
            let per = t.rows.len().div_ceil(chunks);
            for ch in t.rows.chunks(per) {
                let vals: Vec<String> = ch.iter().map(|r| format!("({})", r.iter().map(|x| x.sql()).collect::<Vec<_>>().join(", "))).collect();
                v.push(format!("INSERT INTO {} VALUES {}", tname(i), vals.join(", ")));
            }
        }
        if let Some(b) = &t.bulk {
            let exprs: Vec<String> = (0..4)
                .map(|c| {
                    let ty = t.tys[c];
                    let x = format!("((number * {} + {}) % {})", b.mul[c], c, b.modu[c]);
                    let x = if ty.base.is_num() { x } else { format!("toString({x})") };
                    let x = if ty.nullable && b.null_every[c] > 0 { format!("if(number % {} = 0, NULL, {x})", b.null_every[c]) } else { x };
                    format!("CAST({x} AS {})", ty.render())
                })
                .collect();
            v.push(format!("INSERT INTO {} SELECT {} FROM numbers({})", tname(i), exprs.join(", "), b.n));
        }
    }
    v
}

pub fn render_side(s: &Side) -> String {
    let x = format!("{}.{}", tname(s.tab), COLS[s.col]);
    match s.fx {
        Fx::None => x,
        Fx::Plus1 => format!("({x} + 1)"),
        Fx::Mod3 => format!("({x} % 3)"),
        Fx::ToStr => format!("toString({x})"),
        Fx::Lower => format!("lower({x})"),
        Fx::Len => format!("length({x})"),
    }
}

pub fn render_atom(a: &Atom) -> String {
    match a {
        Atom::Eq(l, r) => format!("{} = {}", render_side(l), render_side(r)),
        Atom::NotDistinct(l, r, false) => format!("isNotDistinctFrom({}, {})", render_side(l), render_side(r)),
        Atom::NotDistinct(l, r, true) => {
            let (a, b) = (render_side(l), render_side(r));
            format!("({a} = {b} OR ({a} IS NULL AND {b} IS NULL))")
        }
        Atom::Cmp(op, l, r) => format!("{} {} {}", render_side(l), op.sql(), render_side(r)),
        Atom::Filt(t, c, p) => {
            let x = format!("{}.{}", tname(*t), COLS[*c]);
            match p {
                Pred::IsNull => format!("{x} IS NULL"),
                Pred::NotNull => format!("{x} IS NOT NULL"),
                Pred::EqLit(v) => format!("{x} = {}", v.sql()),
                Pred::NeLit(v) => format!("{x} != {}", v.sql()),
                Pred::GtLit(v) => format!("{x} > {}", v.sql()),
            }
        }
    }
}

fn kw(j: &Join) -> String {
    let k = match j.kind {
        Kind::Inner => "INNER",
        Kind::Left => "LEFT",
        Kind::Right => "RIGHT",
        Kind::Full => "FULL",
        Kind::Cross => return "CROSS JOIN".into(),
        Kind::Paste => return "PASTE JOIN".into(),
    };
    let s = match j.strict {
        Strict::All => "ALL",
        Strict::Any => "ANY",
        Strict::Semi => "SEMI",
        Strict::Anti => "ANTI",
        Strict::Asof => "ASOF",
    };
    format!("{k} {s} JOIN")
}

/// what the result is compared on
#[derive(Clone, Debug, PartialEq)]
pub enum Item {
    Col(usize, usize),
    Merged(usize),
    Side(Side),
}

/// projection items; None = the result is not deterministic, compare nothing
pub fn projection(c: &Case) -> Option<Vec<Item>> {
    let all = projection_all(c)?;
    let kept: Vec<Item> = all.iter().enumerate().filter(|(i, _)| *i >= 64 || c.sel >> i & 1 == 1).map(|(_, x)| x.clone()).collect();
    Some(if kept.is_empty() { all[..1].to_vec() } else { kept })
}

/// keys of a `Join`-engine table that can replace the right table of the first JOIN, if the JOIN qualifies
pub fn join_engine_keys(c: &Case) -> Option<Vec<usize>> {
    if c.q.joins.len() != 1 || c.view.is_some() {
        return None;
    }
    let j = &c.q.joins[0];
    match (j.strict, j.kind) {
        (Strict::All, Kind::Inner | Kind::Left | Kind::Right | Kind::Full) => {}
        (Strict::Any | Strict::Semi | Strict::Anti, Kind::Left) => {}
        _ => return None,
    }
    let keys: Vec<usize> = match &j.cond {
        Cond::Using(u) => u.clone(),
        Cond::On(d) if d.len() == 1 => {
            let mut k = vec![];
            for a in &d[0] {
                match a {
                    Atom::Eq(l, r) if l.fx == Fx::None && r.fx == Fx::None && l.tab != r.tab => k.push(if l.tab == 1 { l.col } else { r.col }),
                    _ => return None,
                }
            }
            k
        }
        _ => return None,
    };
    // a `Join`-engine table is joined by its storage keys only: a key that needs a cast is rejected with
    // INCOMPATIBLE_TYPE_OF_JOIN / NO_COMMON_TYPE, so keep the key types identical
    let pairs: Vec<(usize, usize)> = match &j.cond {
        Cond::Using(u) => u.iter().map(|&k| (k, k)).collect(),
        Cond::On(d) => d[0]
            .iter()
            .map(|a| match a {
                Atom::Eq(l, r) => if l.tab == 0 { (l.col, r.col) } else { (r.col, l.col) },
                _ => unreachable!(),
            })
            .collect(),
        _ => vec![],
    };
    if pairs.iter().any(|&(a, b)| c.tables[0].tys[a] != c.tables[1].tys[b]) {
        return None;
    }
    let mut u = keys.clone();
    u.sort();
    u.dedup();
    if u.len() != keys.len() {
        return None;
    }
    Some(keys)
}

fn projection_all(c: &Case) -> Option<Vec<Item>> {
    if c.full_proj {
        return Some((0..c.tables.len()).flat_map(|t| (0..4).map(move |col| Item::Col(t, col))).collect());
    }
    let j = &c.q.joins[0];
    let ntab = c.tables.len();
    let all = |tabs: &[usize]| -> Vec<Item> { tabs.iter().flat_map(|&t| (0..4).map(move |col| Item::Col(t, col))).collect() };
    let using: Vec<Item> = match &j.cond {
        // with a third table the merged name is ambiguous (t2 has the same column names)
        Cond::Using(cols) if ntab == 2 => cols.iter().map(|&c| Item::Merged(c)).collect(),
        _ => vec![],
    };
    Some(match (j.strict, j.kind) {
        (_, Kind::Paste) => return None,
        (Strict::All | Strict::Anti, _) => {
            let mut v = using;
            v.extend(all(&(0..ntab).collect::<Vec<_>>()));
            v
        }
        (Strict::Any | Strict::Semi, Kind::Left) => {
            let mut v = using;
            v.extend(all(&[0]));
            v
        }
        (Strict::Any | Strict::Semi, Kind::Right) => all(&[1]),
        (Strict::Any, Kind::Inner) => {
            // one row per matching key: compare the left key expressions only
            match &j.cond {
                Cond::Using(_) => using,
                Cond::On(d) if d.len() == 1 && d[0].iter().all(|a| matches!(a, Atom::Eq(..))) => d[0]
                    .iter()
                    .map(|a| match a {
                        Atom::Eq(l, r) => Item::Side(if l.tab == 0 { *l } else { *r }),
                        _ => unreachable!(),
                    })
                    .collect(),
                _ => return None,
            }
        }
        (Strict::Asof, _) => {
            let mut v = all(&[0]);
            v.push(Item::Col(1, 2));
            v
        }
        _ => return None,
    })
}

pub fn render_query(c: &Case, settings: &[(String, String)], variant: bool) -> String {
    let items = projection(c).unwrap_or_else(|| vec![Item::Col(0, 0)]);
    let exprs: Vec<String> = items
        .iter()
        .map(|it| match it {
            Item::Col(t, col) => format!("{}.{}", tname(*t), COLS[*col]),
            Item::Merged(col) => COLS[*col].to_string(),
            Item::Side(s) => render_side(s),
        })
        .collect();
    let sel = match c.agg {
        0 => exprs.iter().enumerate().map(|(i, e)| format!("{e} AS c{i}")).collect::<Vec<_>>().join(", "),
        1 => "count() AS n".to_string(),
        _ => format!("count() AS n, sum(cityHash64({})) AS h", exprs.join(", ")),
    };
    let left = match (c.dist, variant) {
        (false, _) => tname(0),
        (true, false) => "(SELECT * FROM t0 UNION ALL SELECT * FROM t0) AS t0".to_string(),
        (true, true) => format!("remote('127.0.0.{{1,2}}:{}', currentDatabase(), t0) AS t0", TCP_PORT.load(std::sync::atomic::Ordering::Relaxed)),
    };
    let mut s = format!("SELECT {sel} FROM {left}");
    for (i, j) in c.q.joins.iter().enumerate() {
        let rt = if i == 0 && variant && c.variant.join_engine {
            "t1j AS t1".to_string()
        } else if let (0, Some(v)) = (i, &c.view) {
            format!("({}) AS t1", render_view(v))
        } else {
            tname(i + 1)
        };
        let global = if c.dist && variant { "GLOBAL " } else { "" };
        s.push_str(&format!(" {global}{} {rt}", kw(j)));
        match &j.cond {
            Cond::None => {}
            Cond::Using(cols) => s.push_str(&format!(" USING ({})", cols.iter().map(|&c| COLS[c]).collect::<Vec<_>>().join(", "))),
            Cond::On(d) => {
                let parts: Vec<String> = d.iter().map(|conj| conj.iter().map(render_atom).collect::<Vec<_>>().join(" AND ")).collect();
                let on = if parts.len() == 1 { parts[0].clone() } else { parts.iter().map(|p| format!("({p})")).collect::<Vec<_>>().join(" OR ") };
                s.push_str(&format!(" ON {on}"));
            }
        }
    }
    if let Some(w) = &c.q.wh {
        s.push_str(&format!(" WHERE {}", render_atom(w)));
    }
    if let (0, Some(n)) = (c.agg, c.limit) {
        let ob: Vec<String> = (0..items.len()).map(|i| format!("c{i}")).collect();
        s.push_str(&format!(" ORDER BY {} LIMIT {n}", ob.join(", ")));
    }
    if !settings.is_empty() {
        s.push_str(" SETTINGS ");
        s.push_str(&settings.iter().map(|(k, v)| format!("{k} = {}", if v.parse::<f64>().is_ok() { v.clone() } else { chdriver::lit(v) })).collect::<Vec<_>>().join(", "));
    }
    s.push_str(" FORMAT TSVWithNamesAndTypes");
    s
}

pub fn base_settings(c: &Case) -> Vec<(String, String)> {
    let mut v = vec![];
    if c.join_use_nulls {
        v.push(("join_use_nulls".into(), "1".into()));
    }
    // PASTE JOIN depends on the row order: keep one thread on both sides
    if c.q.joins[0].kind == Kind::Paste {
        v.push(("max_threads".into(), "1".into()));
    }
    v
}

pub fn variant_settings(c: &Case) -> Vec<(String, String)> {
    let mut v = base_settings(c);
    if let Some(a) = &c.variant.algo {
        v.push(("join_algorithm".into(), a.name.clone()));
        // `grace_hash` needs a spill threshold (join_algorithm docs)
        v.extend(a.extra.iter().cloned());
    }
    for t in &c.variant.toggles {
        if !v.iter().any(|(k, _)| *k == t.0) {
            v.push(t.clone());
        }
    }
    v
}

pub fn variant_tag(c: &Case) -> String {
    let mut s = c.variant.algo.as_ref().map_or("none".to_string(), |a| a.name.replace(',', "_"));
    if c.variant.toggles.len() == 1 {
        s.push_str("__");
        s.push_str(&c.variant.toggles[0].0);
    }
    if c.variant.join_engine {
        s.push_str("__join_engine");
    }
    if c.view.is_some() {
        s.push_str("__view");
    }
    if c.dist {
        s.push_str("__dist");
    }
    s
}

// ---------------------------------------------------------------- validity and shrinking

pub fn valid(c: &Case) -> bool {
    c.tables.len() == c.q.joins.len() + 1
        && c.tables.iter().all(|t| t.rows.iter().all(|r| (0..4).all(|i| t.tys[i].holds(&r[i]))) && t.tys[0].base.is_num() && t.tys[2].base.is_num() && !t.tys[1].base.is_num())
        && c.q.joins.iter().all(|j| match &j.cond {
            Cond::On(d) => !d.is_empty() && d.iter().all(|x| !x.is_empty()),
            Cond::Using(u) => !u.is_empty(),
            Cond::None => true,
        })
        && refs_ok(c)
        && (!c.variant.join_engine || join_engine_keys(c).is_some())
        && (!c.dist || dist_ok(c))
}

fn refs_ok(c: &Case) -> bool {
    let n = c.tables.len();
    let atom_ok = |a: &Atom| match a {
        Atom::Eq(l, r) | Atom::NotDistinct(l, r, _) | Atom::Cmp(_, l, r) => l.tab < n && r.tab < n,
        Atom::Filt(t, _, _) => *t < n,
    };
    c.q.wh.as_ref().map_or(true, atom_ok)
        && c.q.joins.iter().all(|j| match &j.cond {
            Cond::On(d) => d.iter().flatten().all(atom_ok),
            _ => true,
        })
}

fn simpler_types(ty: Ty) -> Vec<Ty> {
    let mut v = vec![];
    if ty.lc {
        v.push(Ty { lc: false, ..ty });
    }
    if ty.nullable {
        v.push(Ty { nullable: false, ..ty });
    }
    if ty.base == Base::Fixed2 {
        v.push(Ty { base: Base::Str, ..ty });
    }
    if ty.base.is_num() && ty.base != Base::Int32 {
        v.push(Ty { base: Base::Int32, ..ty });
        if ty.base != Base::Int64 {
            v.push(Ty { base: Base::Int64, ..ty });
        }
    }
    let _ = NUM_BASES;
    v
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    let mut try_ = |x: Case| -> ControlFlow<()> {
        if x != *c && valid(&x) {
            visit(x)
        } else {
            ControlFlow::Continue(())
        }
    };
    // second join, bulk data and rows first: they make each later step cheaper
    if c.q.joins.len() > 1 {
        let mut x = c.clone();
        x.q.joins.pop();
        x.tables.pop();
        if x.q.wh.as_ref().is_some_and(|w| match w {
            Atom::Eq(l, r) | Atom::NotDistinct(l, r, _) | Atom::Cmp(_, l, r) => l.tab == 2 || r.tab == 2,
            Atom::Filt(t, _, _) => *t == 2,
        }) {
            x.q.wh = None;
        }
        try_(x)?;
    }
    for (i, t) in c.tables.iter().enumerate() {
        if let Some(b) = &t.bulk {
            let mut x = c.clone();
            x.tables[i].bulk = None;
            try_(x)?;
            if b.n > 10 {
                let mut x = c.clone();
                x.tables[i].bulk.as_mut().unwrap().n = b.n / 4;
                try_(x)?;
            }
        }
    }
    for (i, t) in c.tables.iter().enumerate() {
        let n = t.rows.len();
        if n > 1 {
            let mut x = c.clone();
            x.tables[i].rows.truncate(n / 2);
            try_(x)?;
            let mut x = c.clone();
            x.tables[i].rows.drain(..n / 2);
            try_(x)?;
        }
        for r in 0..n {
            let mut x = c.clone();
            x.tables[i].rows.remove(r);
            try_(x)?;
        }
    }
    if c.q.wh.is_some() {
        try_(Case { q: Query { wh: None, ..c.q.clone() }, ..c.clone() })?;
    }
    if c.agg != 0 {
        try_(Case { agg: 0, ..c.clone() })?;
        if c.agg == 2 {
            try_(Case { agg: 1, ..c.clone() })?;
        }
    }
    if c.limit.is_some() {
        try_(Case { limit: None, ..c.clone() })?;
    }
    if c.sel != u64::MAX {
        try_(Case { sel: u64::MAX, ..c.clone() })?;
    }
    if c.variant.join_engine {
        let mut x = c.clone();
        x.variant.join_engine = false;
        try_(x)?;
    }
    if c.dist {
        try_(Case { dist: false, ..c.clone() })?;
    }
    if let Some(v) = &c.view {
        try_(Case { view: None, ..c.clone() })?;
        if let View::GroupBy { keys, modifier, use_nulls } = v {
            if *modifier != 0 {
                try_(Case { view: Some(View::GroupBy { keys: keys.clone(), modifier: 0, use_nulls: *use_nulls }), ..c.clone() })?;
            }
            if *use_nulls {
                try_(Case { view: Some(View::GroupBy { keys: keys.clone(), modifier: *modifier, use_nulls: false }), ..c.clone() })?;
            }
            if keys.len() > 1 {
                for k in 0..keys.len() {
                    let mut kk = keys.clone();
                    kk.remove(k);
                    try_(Case { view: Some(View::GroupBy { keys: kk, modifier: *modifier, use_nulls: *use_nulls }), ..c.clone() })?;
                }
            }
        }
    }
    // variant: localize to the fewest settings
    if !c.variant.toggles.is_empty() {
        for k in 0..c.variant.toggles.len() {
            let mut x = c.clone();
            x.variant.toggles.remove(k);
            try_(x)?;
        }
    }
    if let Some(a) = &c.variant.algo {
        for k in 0..a.extra.len() {
            let mut x = c.clone();
            x.variant.algo.as_mut().unwrap().extra.remove(k);
            try_(x)?;
        }
        if !c.variant.toggles.is_empty() {
            let mut x = c.clone();
            x.variant.algo = None;
            try_(x)?;
        }
    }
    if c.join_use_nulls {
        try_(Case { join_use_nulls: false, ..c.clone() })?;
    }
    // query structure
    for (ji, j) in c.q.joins.iter().enumerate() {
        let with = |f: &dyn Fn(&mut Join)| {
            let mut x = c.clone();
            f(&mut x.q.joins[ji]);
            x
        };
        match &j.cond {
            Cond::On(d) => {
                if d.len() > 1 {
                    for k in 0..d.len() {
                        let one = d[k].clone();
                        try_(with(&|j| j.cond = Cond::On(vec![one.clone()])))?;
                    }
                }
                for (di, conj) in d.iter().enumerate() {
                    if conj.len() > 1 {
                        for k in 0..conj.len() {
                            try_(with(&|j| {
                                if let Cond::On(d) = &mut j.cond {
                                    d[di].remove(k);
                                }
                            }))?;
                        }
                    }
                    for (k, a) in conj.iter().enumerate() {
                        let simpler: Vec<Atom> = match a {
                            Atom::NotDistinct(l, r, or) => {
                                let mut v = vec![Atom::Eq(*l, *r)];
                                if *or {
                                    v.push(Atom::NotDistinct(*l, *r, false));
                                }
                                v
                            }
                            Atom::Eq(l, r) if l.fx != Fx::None || r.fx != Fx::None => {
                                vec![Atom::Eq(Side { fx: Fx::None, ..*l }, Side { fx: Fx::None, ..*r }), Atom::Eq(Side { fx: Fx::None, ..*l }, *r), Atom::Eq(*l, Side { fx: Fx::None, ..*r })]
                            }
                            _ => vec![],
                        };
                        for s in simpler {
                            try_(with(&|j| {
                                if let Cond::On(d) = &mut j.cond {
                                    d[di][k] = s.clone();
                                }
                            }))?;
                        }
                    }
                }
            }
            Cond::Using(u) if u.len() > 1 => {
                for k in 0..u.len() {
                    let mut u2 = u.clone();
                    u2.remove(k);
                    try_(with(&|j| j.cond = Cond::Using(u2.clone())))?;
                }
            }
            _ => {}
        }
        if j.strict != Strict::All && j.strict != Strict::Asof {
            try_(with(&|j| {
                j.strict = Strict::All;
            }))?;
        }
        let kinds: &[Kind] = match j.kind {
            Kind::Full => &[Kind::Left, Kind::Inner],
            Kind::Right => &[Kind::Left, Kind::Inner],
            Kind::Left if j.strict != Strict::Semi && j.strict != Strict::Anti => &[Kind::Inner],
            _ => &[],
        };
        for &k in kinds {
            try_(with(&|j| j.kind = k))?;
        }
    }
    // tables: engines, chunks, types, values
    for (i, t) in c.tables.iter().enumerate() {
        let with = |f: &dyn Fn(&mut Table)| {
            let mut x = c.clone();
            f(&mut x.tables[i]);
            x
        };
        if t.engine != Engine::Memory {
            try_(with(&|t| t.engine = Engine::Memory))?;
        }
        if t.chunks > 1 {
            try_(with(&|t| t.chunks = 1))?;
        }
        for col in 0..4 {
            for ty in simpler_types(t.tys[col]) {
                try_(with(&|t| t.tys[col] = ty))?;
            }
        }
        for r in 0..t.rows.len() {
            for col in 0..4 {
                let v = &t.rows[r][col];
                let simple = match v {
                    V::I(x) if *x != 0 && *x != 1 => vec![V::I(0), V::I(1)],
                    V::S(b) if b.iter().any(|&c| c != 0 && c != b'a') => {
                        let mut a = b"a".to_vec();
                        if t.tys[col].base == Base::Fixed2 {
                            a.resize(2, 0);
                        }
                        vec![V::S(a)]
                    }
                    _ => vec![],
                };
                for s in simple {
                    try_(with(&|t| t.rows[r][col] = s.clone()))?;
                }
            }
        }
    }
    ControlFlow::Continue(())
}
