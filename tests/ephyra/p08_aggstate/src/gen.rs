//! Typed generator of aggregation cases: a table of typed data split into partitions, and one aggregate
//! expression (base function + combinators) that is valid for the column type by construction.
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Ty { I8, I32, I64, U8, U64, I128, F64, F32, D9, D38, NI32, Str, LcStr, NStr, Date, DT64, NF64, LcNStr, FStr, Enum, Bool }

pub const TYS: &[Ty] = &[Ty::I8, Ty::I32, Ty::I64, Ty::U8, Ty::U64, Ty::I128, Ty::F64, Ty::F32, Ty::D9, Ty::D38, Ty::NI32, Ty::Str, Ty::LcStr, Ty::NStr, Ty::Date, Ty::DT64, Ty::NF64, Ty::LcNStr, Ty::FStr, Ty::Enum, Ty::Bool];

/// special float values, encoded as out-of-range small values
pub const F_NAN: i128 = 1_000_001;
pub const F_INF: i128 = 1_000_002;
pub const F_NINF: i128 = 1_000_003;
pub const F_NZERO: i128 = 1_000_004;

pub const INT: u32 = 1;
pub const UINT: u32 = 2;
pub const FLT: u32 = 4;
pub const DEC: u32 = 8;
pub const STR: u32 = 16;
pub const DATE: u32 = 32;
pub const NUM: u32 = INT | UINT | FLT | DEC;
pub const INTG: u32 = INT | UINT;
pub const ORD: u32 = NUM | STR | DATE;
pub const ALL: u32 = ORD;

pub const STRS: &[&str] = &["", "a", "b", "ab", "ba", "abc", "z", "\u{e9}", "zz", "a b"];

impl Ty {
    pub fn sql(self) -> &'static str {
        match self {
            Ty::I8 => "Int8", Ty::I32 => "Int32", Ty::I64 => "Int64", Ty::U8 => "UInt8", Ty::U64 => "UInt64",
            Ty::I128 => "Int128", Ty::F64 => "Float64", Ty::F32 => "Float32", Ty::D9 => "Decimal(9, 2)",
            Ty::D38 => "Decimal(38, 5)", Ty::NI32 => "Nullable(Int32)", Ty::Str => "String",
            Ty::LcStr => "LowCardinality(String)", Ty::NStr => "Nullable(String)", Ty::Date => "Date",
            Ty::DT64 => "DateTime64(3)",
            Ty::NF64 => "Nullable(Float64)",
            Ty::LcNStr => "LowCardinality(Nullable(String))",
            Ty::FStr => "FixedString(3)",
            Ty::Enum => "Enum8('' = 0, 'a' = 1, 'b' = 2, 'ab' = 3, 'ba' = 4, 'abc' = 5, 'z' = 6, '\u{e9}' = 7, 'zz' = 8, 'a b' = 9)",
            Ty::Bool => "Bool",
        }
    }
    pub fn class(self) -> u32 {
        match self {
            Ty::I8 | Ty::I32 | Ty::I64 | Ty::I128 | Ty::NI32 => INT,
            Ty::U8 | Ty::U64 | Ty::Bool => UINT,
            Ty::F64 | Ty::F32 | Ty::NF64 => FLT,
            Ty::D9 | Ty::D38 => DEC,
            Ty::Str | Ty::LcStr | Ty::NStr | Ty::LcNStr | Ty::FStr | Ty::Enum => STR,
            Ty::Date | Ty::DT64 => DATE,
        }
    }
    pub fn nullable(self) -> bool { matches!(self, Ty::NI32 | Ty::NStr | Ty::NF64 | Ty::LcNStr) }
    fn edges(self) -> &'static [i128] {
        match self {
            Ty::I8 => &[-128, 127],
            Ty::I32 | Ty::NI32 => &[i32::MIN as i128, i32::MAX as i128],
            Ty::I64 => &[i64::MIN as i128, i64::MAX as i128],
            Ty::U8 => &[0, 255],
            Ty::U64 => &[u64::MAX as i128],
            Ty::I128 => &[i128::MIN, i128::MAX],
            _ => &[],
        }
    }
    /// literal of value `v`: small values are -20..=20 (0..=40 for unsigned and positional types)
    pub fn lit(self, v: Option<i128>) -> String {
        let Some(v) = v else { return "NULL".into() };
        if self == Ty::Bool {
            return if v % 2 == 1 { "true".into() } else { "false".into() };
        }
        match v {
            F_NAN => return "nan".into(),
            F_INF => return "inf".into(),
            F_NINF => return "-inf".into(),
            F_NZERO => return "-0.".into(),
            _ => {}
        }
        match self.class() {
            INT | UINT => v.to_string(),
            FLT | DEC => format!("{}", v as f64 / 4.0),
            STR => chdriver::lit(STRS[(v.rem_euclid(STRS.len() as i128)) as usize]),
            _ => {
                let d = v.rem_euclid(60) as u32;
                if self == Ty::Date {
                    if d < 31 { format!("'2020-01-{:02}'", d + 1) } else { format!("'2020-02-{:02}'", d - 30) }
                } else {
                    let ms = d * 1500;
                    format!("'2020-01-01 00:{:02}:{:02}.{:03}'", ms / 60000, (ms / 1000) % 60, ms % 1000)
                }
            }
        }
    }
    /// SQL expression of the value for an UInt expression `e` in 0..=40 (bulk rows)
    pub fn expr(self, e: &str) -> String {
        let t = self.sql();
        let inner = match self.class() {
            INT => format!("CAST(toInt64({e}) - 20 AS {t})"),
            UINT if self == Ty::Bool => format!("CAST(({e}) % 2 AS Bool)"),
            UINT => format!("CAST({e} AS {t})"),
            FLT | DEC => format!("CAST((toInt64({e}) - 20) / 4 AS {t})"),
            STR => {
                let arr: Vec<String> = STRS.iter().map(|s| chdriver::lit(s)).collect();
                format!("CAST(arrayElement([{}], ({e}) % {} + 1) AS {t})", arr.join(", "), STRS.len())
            }
            _ => {
                if self == Ty::Date {
                    format!("CAST(toDate('2020-01-01') + {e} AS Date)")
                } else {
                    format!("toDateTime64('2020-01-01 00:00:00', 3) + toIntervalMillisecond(({e}) * 1500)")
                }
            }
        };
        if self.nullable() { format!("if(({e}) % 5 = 0, NULL, {inner})") } else { inner }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Row {
    pub k: u8,
    pub p: u8,
    pub c: bool,
    pub w: u8,
    pub x: Option<i128>,
    pub x2: Option<i128>,
    pub ax: Vec<Option<i128>>,
    pub km: Vec<u8>,
}

/// argument slots of a base function
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum A { X, X2, Y, W, Kc, Km, Ax }

pub const TOL: u32 = 1; // floating point result: compare with a tolerance
pub const SET: u32 = 2; // result is an unordered set: arraySort it, no ForEach/Map/Resample/Tuple
pub const SIMPLE: u32 = 4; // usable as SimpleAggregateFunction
pub const NOMAPC: u32 = 8; // `<name>Map` is another function: no Map combinator
pub const TUP: u32 = 16; // -Tuple combinator allowed
pub const NOWRAP: u32 = 32; // no Array/ForEach/Map combinator

pub struct F {
    pub name: &'static str,
    pub args: &'static [A],
    pub mask: u32,
    pub flags: u32,
    pub params: fn(&mut Source) -> Vec<String>,
}

fn p0(_: &mut Source) -> Vec<String> { vec![] }
fn plevel(g: &mut Source) -> Vec<String> { vec![g.pick(&["0", "0.1", "0.25", "0.5", "0.75", "0.9", "1"]).to_string()] }
fn plevel_inner(g: &mut Source) -> Vec<String> { vec![g.pick(&["0.1", "0.25", "0.5", "0.75", "0.9"]).to_string()] }
fn plevels(g: &mut Source) -> Vec<String> { let mut v = plevel(g); v.extend(plevel(g)); v }
fn pn(g: &mut Source) -> Vec<String> { vec![g.int(1u32..=6).to_string()] }
fn ptopk(_: &mut Source) -> Vec<String> { vec!["100".into()] }

pub const FUNCS: &[F] = &[
    F { name: "count", args: &[], mask: ALL, flags: NOWRAP, params: p0 },
    F { name: "count", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "sum", args: &[A::X], mask: NUM, flags: SIMPLE | NOMAPC | TUP, params: p0 },
    F { name: "sumWithOverflow", args: &[A::X], mask: INTG, flags: SIMPLE, params: p0 },
    F { name: "sumKahan", args: &[A::X], mask: FLT | INTG, flags: 0, params: p0 },
    F { name: "avg", args: &[A::X], mask: NUM, flags: TUP, params: p0 },
    F { name: "min", args: &[A::X], mask: ORD, flags: SIMPLE | NOMAPC | TUP, params: p0 },
    F { name: "max", args: &[A::X], mask: ORD, flags: SIMPLE | NOMAPC | TUP, params: p0 },
    F { name: "any", args: &[A::Kc], mask: ALL, flags: SIMPLE, params: p0 },
    F { name: "anyLast", args: &[A::Kc], mask: ALL, flags: SIMPLE, params: p0 },
    F { name: "anyHeavy", args: &[A::Kc], mask: ALL, flags: 0, params: p0 },
    F { name: "singleValueOrNull", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqExact", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqExact", args: &[A::X, A::W], mask: ALL, flags: 0, params: p0 },
    F { name: "uniq", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqCombined", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqHLL12", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqTheta", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqUpTo", args: &[A::X], mask: ALL, flags: 0, params: pn },
    F { name: "groupArraySorted", args: &[A::X], mask: ORD, flags: 0, params: pn },
    F { name: "groupBitAnd", args: &[A::X], mask: INTG, flags: SIMPLE, params: p0 },
    F { name: "groupBitOr", args: &[A::X], mask: INTG, flags: SIMPLE, params: p0 },
    F { name: "groupBitXor", args: &[A::X], mask: INTG, flags: SIMPLE, params: p0 },
    F { name: "groupBitmap", args: &[A::X], mask: UINT, flags: 0, params: p0 },
    F { name: "groupUniqArray", args: &[A::X], mask: ALL, flags: SET, params: p0 },
    F { name: "groupArray", args: &[A::X], mask: ALL, flags: SET, params: p0 },
    F { name: "topK", args: &[A::X], mask: ALL, flags: SET, params: ptopk },
    F { name: "groupArrayIntersect", args: &[A::Ax], mask: ALL, flags: SET | NOWRAP, params: p0 },
    F { name: "quantileExact", args: &[A::X], mask: NUM | DATE, flags: 0, params: plevel },
    F { name: "quantileExactLow", args: &[A::X], mask: NUM | DATE, flags: 0, params: plevel },
    F { name: "quantileExactHigh", args: &[A::X], mask: NUM | DATE, flags: 0, params: plevel },
    F { name: "quantilesExact", args: &[A::X], mask: NUM | DATE, flags: 0, params: plevels },
    F { name: "medianExact", args: &[A::X], mask: NUM | DATE, flags: 0, params: p0 },
    F { name: "quantileExactWeighted", args: &[A::X, A::W], mask: NUM | DATE, flags: 0, params: plevel },
    F { name: "quantileExactInclusive", args: &[A::X], mask: INTG | FLT, flags: TOL, params: plevel },
    F { name: "quantileExactExclusive", args: &[A::X], mask: INTG | FLT, flags: TOL, params: plevel_inner },
    F { name: "argMin", args: &[A::X, A::Y], mask: ALL, flags: 0, params: p0 },
    F { name: "argMax", args: &[A::X, A::Y], mask: ALL, flags: 0, params: p0 },
    F { name: "varPop", args: &[A::X], mask: NUM, flags: TOL, params: p0 },
    F { name: "varSamp", args: &[A::X], mask: NUM, flags: TOL, params: p0 },
    F { name: "stddevPop", args: &[A::X], mask: NUM, flags: TOL, params: p0 },
    F { name: "stddevSamp", args: &[A::X], mask: NUM, flags: TOL, params: p0 },
    F { name: "skewPop", args: &[A::X], mask: NUM, flags: TOL, params: p0 },
    F { name: "kurtPop", args: &[A::X], mask: NUM, flags: TOL, params: p0 },
    F { name: "covarPop", args: &[A::X, A::Y], mask: NUM, flags: TOL, params: p0 },
    F { name: "covarSamp", args: &[A::X, A::Y], mask: NUM, flags: TOL, params: p0 },
    F { name: "corr", args: &[A::X, A::Y], mask: NUM, flags: TOL, params: p0 },
    F { name: "simpleLinearRegression", args: &[A::X, A::Y], mask: NUM, flags: TOL, params: p0 },
    F { name: "rankCorr", args: &[A::X, A::Y], mask: NUM, flags: TOL, params: p0 },
    F { name: "entropy", args: &[A::X], mask: ALL, flags: TOL, params: p0 },
    F { name: "cramersV", args: &[A::X, A::W], mask: ALL, flags: TOL, params: p0 },
    F { name: "theilsU", args: &[A::X, A::W], mask: ALL, flags: TOL, params: p0 },
    F { name: "avgWeighted", args: &[A::X, A::W], mask: NUM, flags: 0, params: p0 },
    F { name: "sumCount", args: &[A::X], mask: NUM, flags: 0, params: p0 },
    F { name: "maxIntersections", args: &[A::X, A::X2], mask: INTG | FLT, flags: 0, params: p0 },
    F { name: "sumMap", args: &[A::Km, A::Ax], mask: NUM, flags: SIMPLE | NOWRAP, params: p0 },
    F { name: "sumMapWithOverflow", args: &[A::Km, A::Ax], mask: INTG, flags: NOWRAP, params: p0 },
    F { name: "quantileBFloat16", args: &[A::X], mask: INTG | FLT, flags: 0, params: plevel },
    F { name: "quantileBFloat16Weighted", args: &[A::X, A::W], mask: INTG | FLT, flags: 0, params: plevel },
    F { name: "quantileTiming", args: &[A::X], mask: INTG | FLT, flags: 0, params: plevel },
    F { name: "quantilesExactLow", args: &[A::X], mask: NUM | DATE, flags: 0, params: plevels },
    F { name: "medianExactWeighted", args: &[A::X, A::W], mask: NUM | DATE, flags: 0, params: p0 },
    F { name: "quantileInterpolatedWeighted", args: &[A::X, A::W], mask: NUM, flags: TOL, params: plevel },
    F { name: "quantileExactWeightedInterpolated", args: &[A::X, A::W], mask: NUM, flags: TOL, params: plevel },
    F { name: "uniqCombined64", args: &[A::X], mask: ALL, flags: 0, params: p0 },
    F { name: "uniqExact", args: &[A::X, A::X2], mask: ALL, flags: 0, params: p0 },
    F { name: "boundingRatio", args: &[A::Y, A::X], mask: INTG | FLT, flags: TOL, params: p0 },
    F { name: "contingency", args: &[A::X, A::W], mask: ALL, flags: TOL, params: p0 },
    F { name: "first_value", args: &[A::Kc], mask: ALL, flags: 0, params: p0 },
    F { name: "any_respect_nulls", args: &[A::Kc], mask: ALL, flags: SIMPLE, params: p0 },
    F { name: "argMin", args: &[A::X2, A::Y], mask: ALL, flags: 0, params: p0 },
    F { name: "minMap", args: &[A::Km, A::Ax], mask: NUM, flags: SIMPLE | NOWRAP, params: p0 },
    F { name: "maxMap", args: &[A::Km, A::Ax], mask: NUM, flags: SIMPLE | NOWRAP, params: p0 },
];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Agg {
    pub f: usize,
    pub params: Vec<String>,
    pub tuple: bool,
    pub distinct: bool,
    /// 0 none, 1 Array, 2 ForEach, 3 Map
    pub wrap: u8,
    /// 0 none, 1 ArgMin, 2 ArgMax
    pub argm: u8,
    pub iff: bool,
    /// 0 none, 1 OrNull, 2 OrDefault
    pub orn: u8,
    pub resample: Option<(u8, u8, u8)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Variant {
    Threads1, Threads8, Block(u32), TwoLevel, Spill, InOrder, Jit, RewritesOn, RewritesOff, OldAnalyzer,
    /// distributed: prefer_localhost_replica, distributed_aggregation_memory_efficient, two-level
    Remote(bool, bool, bool),
    /// distributed + in order + memory bound merging
    RemoteInOrder,
    AggMT,
    SimpleMT,
    /// `WITH TOTALS`: the totals row is the global result
    Totals,
    /// 0 ROLLUP, 1 CUBE, 2 GROUPING SETS ((kk), ()); group_by_use_nulls
    Rollup(u8, bool),
    /// 0 OVER (PARTITION BY kk), 1 full frame ordered by y, 2 running frame (last row)
    Window(u8),
    /// aggregate projection on a copy of the table
    Projection,
    /// a random combination of aggregation settings, drawn from this seed
    Mix(u32),
    /// states computed by the old release (26.6, `clickhouse local`) are read by the server under test
    OldStates,
}

/// GROUP BY key expressions (each exercises another hash table method); `kk` in the queries
pub const KEYS: &[&str] = &[
    "k", "toString(k)", "nullIf(k, 1)", "toLowCardinality(toString(k))", "(k, c)", "toUInt64(k) * 1000000007",
    "toFixedString(toString(k), 1)", "(toString(k), toUInt128(k))",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fmt { Native, RowBinary, TSV, CSV, JSONEachRow, Values, Cast }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Case {
    pub ty: Ty,
    pub nk: u8,
    pub np: u8,
    pub granularity: u32,
    pub rows: Vec<Row>,
    /// extra rows from `numbers(N)`
    pub bulk: u32,
    pub agg: Agg,
    pub variants: Vec<Variant>,
    pub fmts: Vec<Fmt>,
    /// index into KEYS
    pub key: u8,
    /// `PARTITION BY p`
    pub part_by_p: bool,
}

fn gen_val(g: &mut Source, ty: Ty) -> Option<i128> {
    if ty.nullable() && g.bool_with(0.2) {
        return None;
    }
    if ty.class() == FLT && g.bool_with(0.04) {
        return Some(*g.weighted(&[(3, F_NAN), (2, F_INF), (2, F_NINF), (1, F_NZERO)]));
    }
    let e = ty.edges();
    if !e.is_empty() && g.bool_with(0.04) {
        return Some(*g.pick(e));
    }
    let v = i128::from(g.int(-20i64..=20));
    Some(if matches!(ty.class(), UINT | STR | DATE) { v + 20 } else { v })
}

pub fn applicable(f: &F, ty: Ty) -> bool {
    // statistics over (x, y Int32) do not accept Decimal or Int128 x; avgWeighted has no Decimal value with UInt weight
    let two_num = matches!(f.name, "corr" | "covarPop" | "covarSamp" | "simpleLinearRegression" | "rankCorr");
    if two_num && matches!(ty, Ty::D9 | Ty::D38 | Ty::I128) {
        return false;
    }
    if f.name == "avgWeighted" && ty.class() == DEC {
        return false;
    }
    f.mask & ty.class() != 0
}

pub fn gen_agg(g: &mut Source, ty: Ty) -> Agg {
    let cands: Vec<usize> = (0..FUNCS.len()).filter(|&i| applicable(&FUNCS[i], ty)).collect();
    let f = cands[g.index(cands.len())];
    let fd = &FUNCS[f];
    let params = (fd.params)(g);
    let single_x = fd.args == [A::X];
    let tuple = fd.flags & TUP != 0 && g.bool_with(0.1);
    let mut wrap = 0u8;
    if !tuple && fd.flags & NOWRAP == 0 && g.bool_with(0.35) {
        wrap = *g.pick(&[1u8, 1, 2, 3]);
        if wrap == 2 && fd.flags & SET != 0 { wrap = 1; }
        if wrap == 3 && (!single_x || fd.flags & (NOMAPC | SET) != 0) { wrap = 1; }
        if wrap == 1 && fd.args.contains(&A::Kc) && g.bool() { wrap = 0; }
    }
    let distinct = g.bool_with(0.2);
    let argm = if g.bool_with(0.12) { g.int(1u8..=2) } else { 0 };
    let iff = g.bool_with(0.35);
    let orn = if g.bool_with(0.2) { g.int(1u8..=2) } else { 0 };
    let resample = if fd.flags & SET == 0 && g.bool_with(0.12) {
        let s = g.int(0u8..=3);
        Some((s, s + g.int(1u8..=9), g.int(1u8..=4)))
    } else {
        None
    };
    let (distinct, argm, resample) = if fd.args.is_empty() { (false, 0, None) } else { (distinct, argm, resample) };
    Agg { f, params, tuple, distinct, wrap, argm, iff, orn, resample }
}

pub fn gen_case(g: &mut Source) -> Case {
    let ty = *g.pick(TYS);
    let nk = g.int(1u8..=4);
    let np = g.int(1u8..=4);
    let nrows = *g.weighted(&[(1, 0usize), (6, 8), (3, 60)]);
    let nrows = if nrows == 0 { 0 } else { g.int(1..=nrows) };
    let mut rows = Vec::new();
    for _ in 0..nrows {
        let len = g.int(0usize..=3);
        let mut ax = Vec::new();
        let mut km = Vec::new();
        for _ in 0..len {
            ax.push(gen_val(g, ty));
            km.push(g.int(0u8..=4));
        }
        rows.push(Row {
            k: g.int(0..nk),
            p: g.int(0..np),
            c: g.bool(),
            w: g.int(0u8..=9),
            x: gen_val(g, ty),
            x2: gen_val(g, ty),
            ax,
            km,
        });
    }
    let bulk = *g.weighted(&[(12, 0u32), (2, 3000), (1, 70000)]);
    let granularity = *g.weighted(&[(3, 8192u32), (1, 1), (1, 3), (1, 64)]);
    let agg = gen_agg(g, ty);
    let all = [
        Variant::Threads1, Variant::Threads8, Variant::Block(1), Variant::TwoLevel, Variant::Spill, Variant::InOrder,
        Variant::Jit, Variant::RewritesOn, Variant::RewritesOff, Variant::OldAnalyzer, Variant::Remote(true, false, false),
        Variant::RemoteInOrder, Variant::AggMT, Variant::SimpleMT, Variant::Totals, Variant::Rollup(0, false),
        Variant::Window(0), Variant::Mix(0), Variant::Mix(0), Variant::Mix(0), Variant::OldStates, Variant::OldStates,
    ];
    let nv = g.int(1usize..=5);
    let mut variants = Vec::new();
    for _ in 0..nv {
        let mut v = *g.pick(&all);
        if v == Variant::Block(1) {
            v = Variant::Block(*g.pick(&[1u32, 2, 3, 7, 100, 65536]));
        }
        if let Variant::Remote(..) = v {
            v = Variant::Remote(g.bool(), g.bool(), g.bool());
        }
        if let Variant::Rollup(..) = v {
            v = Variant::Rollup(g.int(0u8..=2), g.bool());
        }
        if let Variant::Window(_) = v {
            v = Variant::Window(g.int(0u8..=2));
        }
        if let Variant::Mix(_) = v {
            v = Variant::Mix(g.int(1u32..=1_000_000));
        }
        if !variants.contains(&v) {
            variants.push(v);
        }
    }
    let nf = g.int(0usize..=2);
    let mut fmts = Vec::new();
    for _ in 0..nf {
        let f = *g.pick(&[Fmt::Native, Fmt::RowBinary, Fmt::TSV, Fmt::CSV, Fmt::JSONEachRow, Fmt::Values, Fmt::Cast]);
        if !fmts.contains(&f) {
            fmts.push(f);
        }
    }
    let key = if g.bool() { 0 } else { g.int(1u8..=(KEYS.len() - 1) as u8) };
    let part_by_p = g.bool_with(0.3);
    Case { ty, nk, np, granularity, rows, bulk, agg, variants, fmts, key, part_by_p }
}

/// strictly smaller candidates: fewer variants/formats/rows/combinators, simpler values
pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    if c.bulk > 0 {
        visit(Case { bulk: 0, ..c.clone() })?;
        if c.bulk > 3000 { visit(Case { bulk: 3000, ..c.clone() })?; }
    }
    for i in 0..c.variants.len() {
        if c.variants.len() > 1 {
            let mut d = c.clone();
            d.variants.remove(i);
            visit(d)?;
        }
    }
    for i in 0..c.fmts.len() {
        let mut d = c.clone();
        d.fmts.remove(i);
        visit(d)?;
    }
    // combinators
    let a = &c.agg;
    let try_agg = |b: Agg, visit: &mut dyn FnMut(Case) -> ControlFlow<()>| visit(Case { agg: b, ..c.clone() });
    if a.resample.is_some() { try_agg(Agg { resample: None, ..a.clone() }, visit)?; }
    if a.orn != 0 { try_agg(Agg { orn: 0, ..a.clone() }, visit)?; }
    if a.iff { try_agg(Agg { iff: false, ..a.clone() }, visit)?; }
    if a.argm != 0 { try_agg(Agg { argm: 0, ..a.clone() }, visit)?; }
    if a.wrap != 0 { try_agg(Agg { wrap: 0, ..a.clone() }, visit)?; }
    if a.distinct { try_agg(Agg { distinct: false, ..a.clone() }, visit)?; }
    if a.tuple { try_agg(Agg { tuple: false, ..a.clone() }, visit)?; }
    if c.granularity != 8192 { visit(Case { granularity: 8192, ..c.clone() })?; }
    if c.key != 0 { visit(Case { key: 0, ..c.clone() })?; }
    if c.part_by_p { visit(Case { part_by_p: false, ..c.clone() })?; }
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
    if c.np > 1 && c.rows.iter().all(|r| r.p < c.np - 1) { visit(Case { np: c.np - 1, ..c.clone() })?; }
    if c.nk > 1 && c.rows.iter().all(|r| r.k < c.nk - 1) { visit(Case { nk: c.nk - 1, ..c.clone() })?; }
    // values toward simple ones
    for i in 0..n {
        let r = &c.rows[i];
        let mut cands: Vec<Row> = Vec::new();
        if !r.ax.is_empty() { cands.push(Row { ax: vec![], km: vec![], ..r.clone() }); }
        if r.x != Some(0) && r.x.is_some() { cands.push(Row { x: Some(simpler(r.x.unwrap())), ..r.clone() }); }
        if r.x2 != Some(0) && r.x2.is_some() { cands.push(Row { x2: Some(simpler(r.x2.unwrap())), ..r.clone() }); }
        if r.p > 0 { cands.push(Row { p: 0, ..r.clone() }); }
        if r.k > 0 { cands.push(Row { k: 0, ..r.clone() }); }
        if r.w > 0 { cands.push(Row { w: 0, ..r.clone() }); }
        if !r.c { cands.push(Row { c: true, ..r.clone() }); }
        for nr in cands {
            let mut d = c.clone();
            d.rows[i] = nr;
            visit(d)?;
        }
    }
    ControlFlow::Continue(())
}

fn simpler(v: i128) -> i128 {
    if v.abs() > 40 { if v > 0 { 20 } else { -20 } } else { v / 2 }
}
