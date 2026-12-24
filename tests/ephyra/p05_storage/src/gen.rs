//! Case model, generator, renderer and shrinker for physical-layout equivalence.
//! A case = a column set, one reference table (Memory), 1-2 MergeTree variants with generated physical
//! design, a sequence of identical writes, and read queries compared as multisets (or ordered lists).
use ephyra::prelude::*;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Kind {
    I8,
    U8,
    I32,
    U64,
    I64,
    NI32,
    F64,
    Dec,
    Str,
    LcStr,
    LcNStr,
    Date,
    DT,
    ArrI,
    ArrS,
    Tup,
    MapSI,
    Json(u8),
    Dyn(u8),
    Var,
}

pub const KINDS: &[(u32, Kind)] = &[
    (3, Kind::I8),
    (3, Kind::U8),
    (6, Kind::I32),
    (4, Kind::U64),
    (3, Kind::I64),
    (5, Kind::NI32),
    (3, Kind::F64),
    (3, Kind::Dec),
    (7, Kind::Str),
    (3, Kind::LcStr),
    (4, Kind::LcNStr),
    (3, Kind::Date),
    (3, Kind::DT),
    (4, Kind::ArrI),
    (3, Kind::ArrS),
    (4, Kind::Tup),
    (4, Kind::MapSI),
    (2, Kind::Json(0)),
    (2, Kind::Json(1)),
    (2, Kind::Json(2)),
    (1, Kind::Json(3)),
    (2, Kind::Dyn(0)),
    (1, Kind::Dyn(1)),
    (3, Kind::Var),
];

impl Kind {
    pub fn sql_type(self) -> &'static str {
        match self {
            Kind::I8 => "Int8",
            Kind::U8 => "UInt8",
            Kind::I32 => "Int32",
            Kind::U64 => "UInt64",
            Kind::I64 => "Int64",
            Kind::NI32 => "Nullable(Int32)",
            Kind::F64 => "Float64",
            Kind::Dec => "Decimal(18, 4)",
            Kind::Str => "String",
            Kind::LcStr => "LowCardinality(String)",
            Kind::LcNStr => "LowCardinality(Nullable(String))",
            Kind::Date => "Date",
            Kind::DT => "DateTime('UTC')",
            Kind::ArrI => "Array(Int32)",
            Kind::ArrS => "Array(String)",
            Kind::Tup => "Tuple(a Int32, b Nullable(String))",
            Kind::MapSI => "Map(String, Int32)",
            Kind::Json(0) => "JSON",
            Kind::Json(1) => "JSON(max_dynamic_paths = 1)",
            Kind::Json(2) => "JSON(a.b Int64)",
            Kind::Json(_) => "JSON(max_dynamic_paths = 0, max_dynamic_types = 1)",
            Kind::Dyn(0) => "Dynamic",
            Kind::Dyn(_) => "Dynamic(max_types = 1)",
            Kind::Var => "Variant(Int64, String)",
        }
    }
    /// usable directly in ORDER BY / GROUP BY / min / max with a deterministic printed value
    pub fn scalar(self) -> bool {
        !matches!(self, Kind::ArrI | Kind::ArrS | Kind::Tup | Kind::MapSI | Kind::Json(_) | Kind::Dyn(_) | Kind::Var)
    }
    pub fn int(self) -> bool {
        matches!(self, Kind::I8 | Kind::U8 | Kind::I32 | Kind::U64 | Kind::I64 | Kind::NI32)
    }
    pub fn keyable(self) -> bool {
        self.scalar() && !matches!(self, Kind::NI32 | Kind::LcNStr)
    }
    pub fn stringy(self) -> bool {
        matches!(self, Kind::Str | Kind::LcStr | Kind::LcNStr)
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum VT {
    Int(i64, i64),
    Float,
    Dec,
    Str,
    Date,
    DT,
    Flag,
}

const WORDS: &[&str] = &["foo", "bar", "baz", "hello", "world", "x", "y", "abc", "def", "Foo", "a1", "z_z"];
const STRS: &[&str] = &["", "a", "ab", "foo bar", "foo-baz", "x y z", "hello world", "bar", "Foo", "abc def ghi", "a%b", "_", "hello", "world foo", "baz,bar;x"];
/// explicit tokenizer argument of hasAnyTokens/hasAllTokens/hasPhrase: without it the function uses the
/// tokenizer of the column's text index (documented), which a Memory reference cannot reproduce
pub const TOKENIZERS: &[&str] = &["'splitByNonAlpha'", "'splitByNonAlpha'", "'splitByString'", "'ngrams'", "'array'"];
const KEYS: &[&str] = &["k1", "k2", "k3", "kx"];

pub fn str_lit(g: &mut Source) -> String {
    if g.bool_with(0.7) {
        chdriver::lit(g.pick(STRS))
    } else {
        let n = g.int(1usize..=3);
        let mut v = vec![];
        for _ in 0..n {
            v.push(*g.pick(WORDS));
        }
        chdriver::lit(&v.join(*g.pick(&[" ", "-", ", ", "_"])))
    }
}

fn int_in(g: &mut Source, lo: i64, hi: i64) -> i64 {
    if g.bool_with(0.5) {
        0
    } else {
        g.int(lo..=hi)
    }
}

fn date_lit(g: &mut Source) -> String {
    format!("'2020-0{}-{:02}'", g.int(1u32..=3), g.int(1u32..=28))
}
fn dt_lit(g: &mut Source) -> String {
    format!("'2020-01-0{} {:02}:{:02}:00'", g.int(1u32..=3), g.int(0u32..=23), g.pick(&[0u32, 30, 59]))
}

fn json_lit(g: &mut Source, typed_ab: bool) -> String {
    let mut parts = vec![];
    if g.bool_with(0.8) {
        let mut inner = vec![];
        if g.bool_with(0.8) {
            if typed_ab || g.bool_with(0.7) {
                inner.push(format!("\"b\":{}", g.int(-3i64..=5)));
            } else {
                inner.push(format!("\"b\":\"{}\"", g.pick(WORDS)));
            }
        }
        if g.bool_with(0.5) {
            inner.push(format!("\"c\":\"{}\"", g.pick(WORDS)));
        }
        parts.push(format!("\"a\":{{{}}}", inner.join(",")));
    }
    if g.bool_with(0.5) {
        match g.int(0u32..=3) {
            0 => parts.push(format!("\"e\":{}", g.int(0i64..=9))),
            1 => parts.push(format!("\"e\":\"{}\"", g.pick(WORDS))),
            2 => parts.push(format!("\"e\":[{}, {}]", g.int(0i64..=3), g.int(0i64..=3))),
            _ => parts.push("\"e\":1.5".to_string()),
        }
    }
    if g.bool_with(0.3) {
        parts.push(format!("\"k{}\":{}", g.int(0u32..=6), g.int(0i64..=3)));
    }
    format!("'{{{}}}'", parts.join(","))
}

/// a literal value of the column kind; `dens` = probability of the default value (sparse serialization)
pub fn value_lit(g: &mut Source, k: Kind, dens: f64) -> String {
    if g.bool_with(dens) {
        return default_lit(k).to_string();
    }
    match k {
        Kind::I8 => g.pick(&["-128", "127", "-1", "1", "5", "-7", "100"]).to_string(),
        Kind::U8 => g.pick(&["255", "1", "2", "3", "128", "17"]).to_string(),
        Kind::I32 => int_in(g, -20, 20).to_string(),
        Kind::U64 => {
            if g.bool_with(0.05) {
                "18446744073709551615".into()
            } else {
                g.int(0u64..=60).to_string()
            }
        }
        Kind::I64 => {
            if g.bool_with(0.05) {
                g.pick(&["-9223372036854775808", "9223372036854775807"]).to_string()
            } else {
                g.int(-1000i64..=1000).to_string()
            }
        }
        Kind::NI32 => {
            if g.bool_with(0.3) {
                "NULL".into()
            } else {
                int_in(g, -10, 10).to_string()
            }
        }
        Kind::F64 => g.pick(&["1.5", "-2.25", "3", "1e10", "inf", "-inf", "nan", "0.1", "7"]).to_string(),
        Kind::Dec => g.pick(&["1.5", "-2.25", "3.0001", "99999.9999", "-0.0001", "7"]).to_string(),
        Kind::Str | Kind::LcStr => str_lit(g),
        Kind::LcNStr => {
            if g.bool_with(0.3) {
                "NULL".into()
            } else {
                str_lit(g)
            }
        }
        Kind::Date => date_lit(g),
        Kind::DT => dt_lit(g),
        Kind::ArrI => {
            let n = g.int(0usize..=4);
            let v: Vec<String> = (0..n).map(|_| g.int(-3i32..=5).to_string()).collect();
            format!("[{}]", v.join(", "))
        }
        Kind::ArrS => {
            let n = g.int(0usize..=3);
            let v: Vec<String> = (0..n).map(|_| str_lit(g)).collect();
            format!("[{}]", v.join(", "))
        }
        Kind::Tup => {
            let b = if g.bool_with(0.3) { "NULL".to_string() } else { str_lit(g) };
            format!("({}, {})", int_in(g, -5, 5), b)
        }
        Kind::MapSI => {
            let n = g.int(0usize..=3);
            let mut ks: Vec<&str> = vec![];
            for _ in 0..n {
                let k = *g.pick(KEYS);
                if !ks.contains(&k) {
                    ks.push(k);
                }
            }
            let v: Vec<String> = ks.iter().map(|k| format!("'{}': {}", k, g.int(-3i32..=5))).collect();
            format!("{{{}}}", v.join(", "))
        }
        Kind::Json(v) => json_lit(g, v == 2),
        Kind::Dyn(_) => match g.int(0u32..=4) {
            0 => "NULL".into(),
            1 => g.int(-3i64..=9).to_string(),
            2 => str_lit(g),
            3 => format!("[{}, {}]", g.int(0i64..=3), g.int(0i64..=3)),
            _ => "2.5".into(),
        },
        Kind::Var => match g.int(0u32..=2) {
            0 => "NULL".into(),
            1 => format!("{}::Int64", g.int(-3i64..=9)),
            _ => format!("{}::String", str_lit(g)),
        },
    }
}

pub fn default_lit(k: Kind) -> &'static str {
    match k {
        Kind::I8 | Kind::U8 | Kind::I32 | Kind::U64 | Kind::I64 | Kind::F64 | Kind::Dec => "0",
        Kind::NI32 | Kind::LcNStr | Kind::Dyn(_) | Kind::Var => "NULL",
        Kind::Str | Kind::LcStr => "''",
        Kind::Date => "'1970-01-01'",
        Kind::DT => "'1970-01-01 00:00:00'",
        Kind::ArrI | Kind::ArrS => "[]",
        Kind::Tup => "(0, NULL)",
        Kind::MapSI => "{}",
        Kind::Json(_) => "'{}'",
    }
}

/// deterministic SQL expression of `number` for bulk inserts (`h` = per-row hash)
pub fn bulk_expr(k: Kind, id: u32, salt: u32, dens: u8) -> String {
    let h = format!("cityHash64(number, {salt}, {id})");
    let v = match k {
        Kind::I8 => format!("toInt8(({h} % 256) - 128)"),
        Kind::U8 => format!("toUInt8({h} % 256)"),
        Kind::I32 => format!("toInt32({h} % 41) - 20"),
        Kind::U64 => format!("{h} % 61"),
        Kind::I64 => format!("toInt64({h} % 2001) - 1000"),
        Kind::NI32 => format!("if({h} % 3 = 0, NULL, toInt32({h} % 21) - 10)"),
        Kind::F64 => format!("[1.5, -2.25, 3, 1e10, inf, -inf, nan, 0.1, 7][{h} % 9 + 1]"),
        Kind::Dec => format!("toDecimal64(toInt64({h} % 200001) - 100000, 4) / 10"),
        Kind::Str => format!("['', 'a', 'ab', 'foo bar', 'foo-baz', 'x y z', 'hello world', 'bar', 'Foo', 'abc def ghi'][{h} % 10 + 1] || if({h} % 7 = 0, toString({h} % 13), '')"),
        Kind::LcStr => format!("toString({h} % 17)"),
        Kind::LcNStr => format!("if({h} % 4 = 0, NULL, ['foo', 'bar baz', 'x', ''][{h} % 4 + 1])"),
        Kind::Date => format!("toDate('2020-01-01') + {h} % 90"),
        Kind::DT => format!("toDateTime('2020-01-01 00:00:00', 'UTC') + {h} % 300000"),
        Kind::ArrI => format!("arrayMap(x -> toInt32(cityHash64(x, {h}) % 9) - 3, range({h} % 5))"),
        Kind::ArrS => format!("arrayMap(x -> ['foo', 'bar', 'hello world', 'x'][cityHash64(x, {h}) % 4 + 1], range({h} % 4))"),
        Kind::Tup => format!("tuple(toInt32({h} % 11) - 5, if({h} % 3 = 0, NULL, toString({h} % 5)))"),
        Kind::MapSI => format!("mapFromArrays(arrayMap(x -> 'k' || toString(x), range({h} % 4)), arrayMap(x -> toInt32(x + {h} % 3), range({h} % 4)))"),
        Kind::Json(v) => {
            if v == 2 {
                format!("('{{\"a\":{{\"b\":' || toString({h} % 7) || '}}, \"k' || toString({h} % 5) || '\":1}}')")
            } else {
                format!("if({h} % 2 = 0, '{{\"a\":{{\"b\":' || toString({h} % 7) || '}}}}', '{{\"a\":{{\"b\":\"' || toString({h} % 3) || 'x\", \"c\":\"foo\"}}, \"e\":' || toString({h} % 4) || ', \"k' || toString({h} % 5) || '\":1}}')")
            }
        }
        Kind::Dyn(_) => format!("multiIf({h} % 4 = 0, NULL::Dynamic, {h} % 4 = 1, (toInt64({h} % 9))::Dynamic, {h} % 4 = 2, toString({h} % 5)::Dynamic, [toInt64({h} % 3)]::Dynamic)"),
        Kind::Var => format!("multiIf({h} % 3 = 0, NULL::Variant(Int64, String), {h} % 3 = 1, (toInt64({h} % 9))::Variant(Int64, String), toString({h} % 5)::Variant(Int64, String))"),
    };
    if dens == 0 {
        v
    } else {
        let d = if k == Kind::MapSI { "map()" } else { default_lit(k) };
        format!("if(cityHash64(number, {salt}, {id}, 7) % 10 < {dens}, {d}, {v})")
    }
}

/// scalar views of a column: (template with `{c}`, value type of the result)
pub fn views(k: Kind) -> Vec<(&'static str, VT)> {
    match k {
        Kind::I8 => vec![("{c}", VT::Int(-130, 130)), ("intDiv({c}, 7)", VT::Int(-20, 20))],
        Kind::U8 => vec![("{c}", VT::Int(-5, 300)), ("{c} % 4", VT::Int(0, 3))],
        Kind::I32 => vec![("{c}", VT::Int(-25, 25)), ("intDiv({c}, 7)", VT::Int(-4, 4)), ("-{c}", VT::Int(-25, 25)), ("{c} % 5", VT::Int(-4, 4))],
        Kind::U64 => vec![("{c}", VT::Int(0, 70)), ("intDiv({c}, 10)", VT::Int(0, 7))],
        Kind::I64 => vec![("{c}", VT::Int(-1100, 1100)), ("intDiv({c}, 100)", VT::Int(-11, 11))],
        Kind::NI32 => vec![("{c}", VT::Int(-12, 12)), ("{c}.null", VT::Flag), ("ifNull({c}, 0)", VT::Int(-12, 12))],
        Kind::F64 => vec![("{c}", VT::Float)],
        Kind::Dec => vec![("{c}", VT::Dec)],
        Kind::Str => vec![("{c}", VT::Str), ("length({c})", VT::Int(0, 14)), ("lower({c})", VT::Str), ("substring({c}, 1, 2)", VT::Str)],
        Kind::LcStr => vec![("{c}", VT::Str), ("length({c})", VT::Int(0, 3))],
        Kind::LcNStr => vec![("{c}", VT::Str), ("isNull({c})", VT::Flag)],
        Kind::Date => vec![("{c}", VT::Date), ("toYYYYMM({c})", VT::Int(202001, 202004)), ("toDayOfMonth({c})", VT::Int(1, 31))],
        Kind::DT => vec![("{c}", VT::DT), ("toStartOfHour({c})", VT::DT), ("toDate({c})", VT::Date)],
        Kind::ArrI => vec![("{c}.size0", VT::Int(0, 5)), ("{c}[1]", VT::Int(-4, 6)), ("arraySum({c})", VT::Int(-10, 20))],
        Kind::ArrS => vec![("{c}.size0", VT::Int(0, 4)), ("{c}[1]", VT::Str)],
        Kind::Tup => vec![("{c}.a", VT::Int(-6, 6)), ("{c}.b", VT::Str), ("{c}.b.null", VT::Flag)],
        Kind::MapSI => vec![("{c}['k1']", VT::Int(-4, 6)), ("{c}.size0", VT::Int(0, 4)), ("{c}['k2']", VT::Int(-4, 6))],
        Kind::Json(2) => vec![("{c}.a.b", VT::Int(-4, 7)), ("{c}.k1.:Int64", VT::Int(0, 2)), ("{c}.a.c.:String", VT::Str)],
        Kind::Json(_) => vec![("{c}.a.b.:Int64", VT::Int(-4, 7)), ("{c}.a.b.:String", VT::Str), ("{c}.a.c.:String", VT::Str), ("{c}.e.:Int64", VT::Int(0, 9)), ("{c}.k1.:Int64", VT::Int(0, 2))],
        Kind::Dyn(_) => vec![("{c}.Int64", VT::Int(-4, 10)), ("{c}.String", VT::Str), ("dynamicType({c})", VT::Str)],
        Kind::Var => vec![("{c}.Int64", VT::Int(-4, 10)), ("{c}.String", VT::Str), ("variantType({c})", VT::Str)],
    }
}

/// non-scalar subcolumn/whole-value selections (printed, compared as text)
pub fn select_extras(k: Kind) -> Vec<&'static str> {
    match k {
        Kind::ArrI | Kind::ArrS => vec!["{c}", "{c}.size0"],
        Kind::Tup => vec!["{c}", "{c}.a", "{c}.b", "{c}.b.null"],
        Kind::MapSI => vec!["{c}", "{c}.keys", "{c}.values", "{c}['k1']"],
        Kind::Json(2) => vec!["{c}", "{c}.a.b", "{c}.a", "{c}.^a", "{c}.e"],
        Kind::Json(_) => vec!["{c}", "{c}.a.b", "{c}.a", "{c}.^a", "{c}.e", "{c}.a.b.:Int64", "dynamicType({c}.e)"],
        Kind::Dyn(_) => vec!["{c}", "{c}.Int64", "{c}.String", "{c}.`Array(Int64)`", "dynamicType({c})", "{c}.Int64.null"],
        Kind::Var => vec!["{c}", "{c}.Int64", "{c}.String", "variantType({c})"],
        Kind::NI32 => vec!["{c}", "{c}.null"],
        Kind::LcNStr => vec!["{c}", "isNull({c})"],
        _ => vec!["{c}"],
    }
}

fn lit_of(g: &mut Source, vt: VT) -> String {
    match vt {
        VT::Int(lo, hi) => {
            if g.bool_with(0.08) {
                g.pick(&["-1", "256", "-129", "2147483648", "18446744073709551615", "-9223372036854775808", "2.5", "-0.5", "1e20", "NULL"]).to_string()
            } else {
                g.int(lo..=hi).to_string()
            }
        }
        VT::Float => g.pick(&["0", "1.5", "-2.25", "1e10", "inf", "-inf", "nan", "3", "0.1"]).to_string(),
        VT::Dec => g.pick(&["0", "1.5", "-2.25", "3.0001", "-0.0001", "7", "100"]).to_string(),
        VT::Str => str_lit(g),
        VT::Date => {
            if g.bool_with(0.1) {
                "'1970-01-01'".into()
            } else {
                date_lit(g)
            }
        }
        VT::DT => {
            if g.bool_with(0.1) {
                "'1970-01-01 00:00:00'".into()
            } else {
                dt_lit(g)
            }
        }
        VT::Flag => g.pick(&["0", "1"]).to_string(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Term {
    pub s: String,
    pub refs: Vec<u32>,
}

impl Term {
    fn of(tpl: &str, c: &Col) -> Term {
        Term { s: tpl.replace("{c}", &c.name()), refs: vec![c.id] }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Pred {
    Atom(Term),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
    Not(Box<Pred>),
}

impl Pred {
    pub fn render(&self) -> String {
        match self {
            Pred::Atom(t) => t.s.clone(),
            Pred::And(a, b) => format!("({} AND {})", a.render(), b.render()),
            Pred::Or(a, b) => format!("({} OR {})", a.render(), b.render()),
            Pred::Not(a) => format!("NOT ({})", a.render()),
        }
    }
    pub fn refs(&self, out: &mut Vec<u32>) {
        match self {
            Pred::Atom(t) => out.extend(&t.refs),
            Pred::And(a, b) | Pred::Or(a, b) => {
                a.refs(out);
                b.refs(out);
            }
            Pred::Not(a) => a.refs(out),
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Col {
    pub id: u32,
    pub kind: Kind,
    pub dens: u8,
}

impl Col {
    pub fn name(&self) -> String {
        format!("c{}", self.id)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct KeyExpr {
    pub t: Term,
    pub desc: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Index {
    pub t: Term,
    pub typ: String,
    pub gran: u32,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Proj {
    pub body: Term,
    #[serde(default)]
    pub settings: Vec<(String, String)>,
    /// aggregate projection: (group term, sum term, minmax term)
    pub agg: Option<(Term, Term, Term)>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Layout {
    pub replacing: bool,
    pub order_by: Vec<KeyExpr>,
    pub pk_len: Option<usize>,
    pub partition: Option<Term>,
    pub indexes: Vec<Index>,
    pub projs: Vec<Proj>,
    pub codecs: Vec<(u32, String)>,
    pub settings: Vec<(String, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Batch {
    Rows { seq0: u64, rows: Vec<Vec<String>> },
    Bulk { seq0: u64, n: u64, salt: u32 },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Op {
    Insert(Batch),
    Optimize,
    Delete(Pred),
    Update { col: u32, val: String, pred: Pred },
    MutDelete(Pred),
    Reattach,
    /// compare one query at this point of the write sequence (the same query text runs again later:
    /// stale caches such as the query condition cache show up as a difference)
    Check(Query),
    /// ALTER ... ADD INDEX / ADD PROJECTION on one variant after data exists (older parts lack it)
    AddIndex { v: usize, ix: Index, materialize: bool },
    AddProj { v: usize, p: Proj, materialize: bool },
    /// ALTER TABLE ... MODIFY COLUMN to a wider type, on every table (reference included)
    Modify { col: u32, to: String },
}

pub fn widen(k: Kind) -> &'static [&'static str] {
    match k {
        Kind::I8 => &["Int32", "Nullable(Int16)"],
        Kind::U8 => &["UInt64", "Int16"],
        Kind::I32 => &["Int64", "Nullable(Int32)", "Int128"],
        Kind::U64 => &["Int128", "Nullable(UInt64)"],
        Kind::I64 => &["Int128", "Nullable(Int64)"],
        Kind::NI32 => &["Nullable(Int64)"],
        Kind::F64 => &["Nullable(Float64)"],
        Kind::Dec => &["Decimal(38, 4)", "Decimal(18, 6)"],
        Kind::Str => &["LowCardinality(String)", "Nullable(String)", "LowCardinality(Nullable(String))"],
        Kind::LcStr => &["String", "LowCardinality(Nullable(String))"],
        Kind::LcNStr => &["Nullable(String)"],
        Kind::Date => &["Date32", "DateTime('UTC')"],
        Kind::DT => &["DateTime64(3, 'UTC')"],
        Kind::ArrI => &["Array(Int64)", "Array(Nullable(Int32))"],
        Kind::ArrS => &["Array(LowCardinality(String))", "Array(Nullable(String))"],
        Kind::Tup => &["Tuple(a Int64, b Nullable(String))"],
        Kind::MapSI => &["Map(String, Int64)", "Map(LowCardinality(String), Int32)"],
        Kind::Json(_) => &["JSON(max_dynamic_paths = 2)", "JSON(a.b Nullable(Int64))"],
        Kind::Dyn(_) => &["Dynamic(max_types = 3)", "Dynamic(max_types = 0)"],
        Kind::Var => &["Variant(Int64, String, Float64)", "Dynamic"],
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Shape {
    Plain,
    Count,
    Agg { keys: Vec<Term>, aggs: Vec<Term> },
    Ordered { order: Vec<(Term, bool)>, limit: u32 },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Query {
    pub sel: Vec<Term>,
    pub pre: Option<Pred>,
    pub wh: Option<Pred>,
    pub shape: Shape,
    pub fin: bool,
    pub settings: Vec<(String, String)>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Case {
    pub cols: Vec<Col>,
    pub variants: Vec<Layout>,
    pub ops: Vec<Op>,
    pub queries: Vec<Query>,
    pub insert_settings: Vec<(String, String)>,
}

// ---------------------------------------------------------------- generation

fn pick_col<'a>(g: &mut Source, cols: &'a [Col], f: impl Fn(&Col) -> bool) -> Option<&'a Col> {
    let c: Vec<&Col> = cols.iter().filter(|c| f(c)).collect();
    if c.is_empty() {
        None
    } else {
        Some(c[g.index(c.len())])
    }
}

fn key_term(g: &mut Source, c: &Col) -> Term {
    let tpl: &str = match c.kind {
        Kind::I8 | Kind::I32 | Kind::I64 => g.pick(&["{c}", "{c}", "intDiv({c}, 7)", "-{c}", "{c} % 3"]),
        Kind::U8 | Kind::U64 => g.pick(&["{c}", "{c}", "intDiv({c}, 7)", "{c} % 4"]),
        Kind::Date => g.pick(&["{c}", "toYYYYMM({c})", "toDayOfWeek({c})"]),
        Kind::DT => g.pick(&["{c}", "toStartOfHour({c})", "toDate({c})"]),
        Kind::Str | Kind::LcStr => g.pick(&["{c}", "{c}", "substring({c}, 1, 1)", "length({c})", "lower({c})"]),
        Kind::Tup => g.pick(&["{c}.a", "{c}.b"]),
        Kind::Json(2) => "{c}.a.b",
        Kind::ArrI | Kind::ArrS => g.pick(&["length({c})", "{c}.size0"]),
        Kind::MapSI => g.pick(&["{c}['k1']", "length({c})"]),
        _ => "{c}",
    };
    Term::of(tpl, c)
}

fn part_term(g: &mut Source, c: &Col) -> Term {
    let tpl: &str = match c.kind {
        Kind::I8 | Kind::I32 | Kind::I64 => g.pick(&["{c} % 3", "intDiv({c}, 500)", "sign({c})"]),
        Kind::U8 | Kind::U64 => g.pick(&["{c} % 3", "intDiv({c}, 100)"]),
        Kind::NI32 => "{c} % 2",
        Kind::Date => g.pick(&["toYYYYMM({c})", "toMonday({c})"]),
        Kind::DT => g.pick(&["toYYYYMM({c})", "toDate({c}) > '2020-01-02'"]),
        Kind::Str | Kind::LcStr | Kind::LcNStr => g.pick(&["length({c}) > 3", "cityHash64({c}) % 3", "substring({c}, 1, 1) = 'f'"]),
        Kind::Tup => "{c}.a > 0",
        _ => "cityHash64({c}) % 2",
    };
    Term::of(tpl, c)
}

fn index_for(g: &mut Source, c: &Col) -> Option<Index> {
    let gran = *g.pick(&[1u32, 1, 2, 4]);
    let v: Vec<(&str, VT)> = views(c.kind).into_iter().filter(|(t, _)| !t.contains(".null")).collect();
    let mut opts: Vec<(String, String)> = vec![];
    let (vt, _) = v[g.index(v.len())];
    let view = vt.to_string();
    opts.push((view.clone(), "minmax".into()));
    opts.push((view.clone(), format!("set({})", g.pick(&[0u32, 1, 3, 100]))));
    if matches!(c.kind, Kind::I32 | Kind::U64 | Kind::I64 | Kind::Str | Kind::LcStr | Kind::Date | Kind::ArrI | Kind::ArrS | Kind::NI32 | Kind::LcNStr | Kind::U8) {
        opts.push(("{c}".into(), format!("bloom_filter{}", g.pick(&["", "(0.01)", "(0.5)"]))));
    }
    if matches!(c.kind, Kind::Str | Kind::ArrS | Kind::LcStr) {
        opts.push(("{c}".into(), format!("ngrambf_v1({}, 256, 2, 0)", g.pick(&[2u32, 3]))));
        opts.push(("{c}".into(), "tokenbf_v1(256, 2, 0)".into()));
        for _ in 0..3 {
            opts.push(("{c}".into(), format!("text(tokenizer = {})", g.pick(&["splitByNonAlpha", "splitByNonAlpha", "splitByString", "ngrams(3)", "array"]))));
        }
    }
    if c.kind == Kind::MapSI {
        opts.push(("mapKeys({c})".into(), g.pick(&["bloom_filter", "tokenbf_v1(256, 2, 0)", "text(tokenizer = array)"]).to_string()));
        opts.push(("mapValues({c})".into(), "bloom_filter".into()));
        opts.push(("{c}".into(), "text(tokenizer = keyValuePairs)".into()));
    }
    if matches!(c.kind, Kind::Json(_)) {
        opts.push(("JSONAllPaths({c})".into(), "bloom_filter".into()));
    }
    let (t, typ) = opts[g.index(opts.len())].clone();
    Some(Index { t: Term::of(&t, c), typ, gran })
}

const VARIANT_SETTINGS: &[(&str, &[&str])] = &[
    ("index_granularity", &["1", "2", "3", "7", "16", "128", "8192"]),
    ("index_granularity_bytes", &["0", "1024", "4096", "10485760"]),
    ("min_bytes_for_wide_part", &["0", "0", "1000000000"]),
    ("min_rows_for_wide_part", &["0", "5", "1000"]),
    ("ratio_of_defaults_for_sparse_serialization", &["0", "0.1", "0.5", "0.9375", "1"]),
    ("use_const_adaptive_granularity", &["0", "1"]),
    ("enable_index_granularity_compression", &["0", "1"]),
    ("string_serialization_version", &["single_stream", "with_size_stream"]),
    ("nullable_serialization_version", &["basic", "allow_sparse"]),
    ("map_serialization_version", &["basic", "with_buckets"]),
    ("map_serialization_version_for_zero_level_parts", &["basic", "with_buckets"]),
    ("max_buckets_in_map", &["1", "2", "4", "32"]),
    ("map_buckets_strategy", &["constant", "sqrt", "linear"]),
    ("map_buckets_min_avg_size", &["0", "1", "32"]),
    ("object_serialization_version", &["v1", "v2", "v3"]),
    ("object_shared_data_serialization_version", &["map", "map_with_buckets", "advanced", "advanced_chunked"]),
    ("object_shared_data_serialization_version_for_small_parts", &["map", "map_with_buckets", "advanced"]),
    ("object_shared_data_buckets_for_compact_part", &["1", "2", "8"]),
    ("object_shared_data_buckets_for_wide_part", &["1", "4", "32"]),
    ("dynamic_serialization_version", &["v1", "v2", "v3"]),
    ("serialization_info_version", &["basic", "with_types"]),
    ("write_marks_for_substreams_in_compact_parts", &["0", "1"]),
    ("use_compact_variant_discriminators_serialization", &["0", "1"]),
    ("add_minmax_index_for_numeric_columns", &["0", "1"]),
    ("add_minmax_index_for_string_columns", &["0", "1"]),
    ("add_minmax_index_for_temporal_columns", &["0", "1"]),
    ("compress_marks", &["0", "1"]),
    ("compress_primary_key", &["0", "1"]),
    ("primary_key_lazy_load", &["0", "1"]),
    ("compact_parts_max_granules_to_buffer", &["1", "128"]),
    ("merge_max_block_size", &["3", "8192"]),
    ("vertical_merge_algorithm_min_rows_to_activate", &["1", "131072"]),
    ("vertical_merge_algorithm_min_columns_to_activate", &["1", "11"]),
    ("text_index_serialization_version", &["v1_with_codec", "v2_with_positions"]),
    ("propagate_types_serialization_versions_to_nested_types", &["0", "1"]),
    ("patch_parts_version", &["v1", "v2"]),
    ("write_marks_for_substreams_in_compact_parts", &["0"]),
    ("nullable_serialization_version", &["allow_sparse"]),
    ("min_bytes_for_wide_part", &["0", "1000000000"]),
    ("apply_patches_on_merge", &["0", "1"]),
];

const PROJ_SETTINGS: &[(&str, &[&str])] = &[
    ("index_granularity", &["1", "2", "5", "8192"]),
    ("index_granularity_bytes", &["1024", "10485760"]),
    ("min_bytes_for_wide_part", &["0", "1000000000"]),
    ("min_rows_for_wide_part", &["0", "4"]),
    ("ratio_of_defaults_for_sparse_serialization", &["0", "0.5", "1"]),
    ("add_minmax_index_for_numeric_columns", &["0", "1"]),
    ("add_minmax_index_for_string_columns", &["0", "1"]),
    ("write_marks_for_substreams_in_compact_parts", &["0", "1"]),
    ("serialization_info_version", &["basic", "with_types"]),
];

fn proj_settings(g: &mut Source) -> Vec<(String, String)> {
    let mut v: Vec<(String, String)> = vec![];
    if g.bool_with(0.4) {
        for _ in 0..g.int(1usize..=3) {
            let (k, vs) = PROJ_SETTINGS[g.index(PROJ_SETTINGS.len())];
            if !v.iter().any(|(a, _)| a == k) {
                v.push((k.to_string(), g.pick(vs).to_string()));
            }
        }
    }
    v
}

fn codec_for(g: &mut Source, k: Kind) -> Option<String> {
    let mut opts: Vec<&str> = vec!["ZSTD(1)", "LZ4HC(9)", "NONE", "LZ4", "ZSTD(3)"];
    match k {
        Kind::I8 | Kind::U8 | Kind::I32 | Kind::U64 | Kind::I64 | Kind::Date | Kind::DT => opts.extend(["Delta, ZSTD(1)", "DoubleDelta", "T64", "T64, LZ4", "Delta(1), LZ4"]),
        Kind::F64 => opts.extend(["Gorilla", "Gorilla, ZSTD(1)", "FPC", "Delta, LZ4"]),
        Kind::Dec => opts.extend(["Delta, ZSTD(1)", "T64", "DoubleDelta"]),
        _ => {}
    }
    Some(g.pick(&opts).to_string())
}

fn gen_layout(g: &mut Source, cols: &[Col], replacing: bool) -> Layout {
    let mut l = Layout { replacing, order_by: vec![], pk_len: None, partition: None, indexes: vec![], projs: vec![], codecs: vec![], settings: vec![] };
    let nkey = *g.weighted(&[(1, 0usize), (4, 1), (3, 2), (2, 3)]);
    let mut nullable_key = false;
    for _ in 0..nkey {
        let pick = if g.bool_with(0.1) {
            pick_col(g, cols, |c| c.kind.scalar() || matches!(c.kind, Kind::Tup | Kind::Json(2)))
        } else {
            pick_col(g, cols, |c| c.kind.keyable() || matches!(c.kind, Kind::Tup | Kind::Json(2) | Kind::ArrI | Kind::ArrS | Kind::MapSI))
        };
        if let Some(c) = pick {
            if matches!(c.kind, Kind::NI32 | Kind::LcNStr) {
                nullable_key = true;
            }
            let t = key_term(g, c);
            if !l.order_by.iter().any(|k| k.t == t) {
                l.order_by.push(KeyExpr { t, desc: g.bool_with(0.15) });
            }
        }
    }
    if replacing && l.order_by.is_empty() {
        if let Some(c) = pick_col(g, cols, |c| c.kind.keyable()) {
            l.order_by.push(KeyExpr { t: Term::of("{c}", c), desc: false });
        }
    }
    if l.order_by.len() > 1 && g.bool_with(0.3) {
        l.pk_len = Some(g.int(1..=l.order_by.len() - 1));
    }
    // ReplacingMergeTree: FINAL deduplicates across partitions while merges do not (finding F2), so for
    // replacing variants the partition expression is restricted to sorting-key identity columns
    let ident: Vec<u32> = l.order_by.iter().filter(|k| k.t.refs.len() == 1 && cols.iter().any(|c| c.id == k.t.refs[0] && c.name() == k.t.s)).map(|k| k.t.refs[0]).collect();
    if g.bool_with(0.4) {
        if let Some(c) = pick_col(g, cols, |c| (c.kind.scalar() || c.kind == Kind::Tup) && (!replacing || ident.contains(&c.id))) {
            if matches!(c.kind, Kind::NI32 | Kind::LcNStr) {
                nullable_key = true;
            }
            l.partition = Some(part_term(g, c));
        }
    }
    let nidx = *g.weighted(&[(2, 0usize), (3, 1), (3, 2), (2, 4)]);
    for i in 0..nidx {
        let c = &cols[g.index(cols.len())];
        if let Some(ix) = index_for(g, c) {
            if !l.indexes.iter().any(|x| x.t == ix.t && x.typ == ix.typ) && i < 6 {
                l.indexes.push(ix);
            }
        }
    }
    l.projs = gen_layout_projs(g, cols);
    for c in cols {
        if g.bool_with(0.25) {
            if let Some(cd) = codec_for(g, c.kind) {
                l.codecs.push((c.id, cd));
            }
        }
    }
    let nset = g.int(0usize..=8);
    for _ in 0..nset {
        let (k, vs) = VARIANT_SETTINGS[g.index(VARIANT_SETTINGS.len())];
        if !l.settings.iter().any(|(a, _)| a == k) {
            l.settings.push((k.to_string(), g.pick(vs).to_string()));
        }
    }
    if nullable_key {
        l.settings.push(("allow_nullable_key".into(), "1".into()));
    }
    l
}

fn gen_layout_projs(g: &mut Source, cols: &[Col]) -> Vec<Proj> {
    let mut l = Layout { replacing: false, order_by: vec![], pk_len: None, partition: None, indexes: vec![], projs: vec![], codecs: vec![], settings: vec![] };
    let nproj = *g.weighted(&[(3, 0usize), (3, 1), (1, 2)]);
    for _ in 0..nproj {
        if g.bool_with(0.5) {
            let gcol = pick_col(g, cols, |c| c.kind.scalar());
            let scol = pick_col(g, cols, |c| c.kind.int() || c.kind == Kind::Dec);
            let mcol = pick_col(g, cols, |c| c.kind.scalar() && c.kind != Kind::F64);
            if let (Some(gc), Some(sc), Some(mc)) = (gcol, scol, mcol) {
                let gt = Term::of(g.pick(&["{c}", "{c}"]), gc);
                let st = Term::of("{c}", sc);
                let mt = Term::of("{c}", mc);
                let body = Term {
                    s: format!("SELECT {}, count(), sum({}), min({}), max({}) GROUP BY {}", gt.s, st.s, mt.s, mt.s, gt.s),
                    refs: vec![gc.id, sc.id, mc.id],
                };
                l.projs.push(Proj { body, settings: proj_settings(g), agg: Some((gt, st, mt)) });
            }
        } else if let Some(c) = pick_col(g, cols, |c| c.kind.keyable()) {
            let k = key_term(g, c);
            let body = match g.int(0u32..=3) {
                0 => Term { s: format!("SELECT * ORDER BY {}", k.s), refs: k.refs.clone() },
                3 => {
                    let wc = &cols[g.index(cols.len())];
                    let w = Pred::Atom(gen_atom(g, wc));
                    let mut refs = k.refs.clone();
                    w.refs(&mut refs);
                    Term { s: format!("SELECT * WHERE {} ORDER BY {}", w.render(), k.s), refs }
                }
                1 => Term { s: format!("SELECT _part_offset ORDER BY {}", k.s), refs: k.refs.clone() },
                _ => {
                    let o = &cols[g.index(cols.len())];
                    let mut refs = k.refs.clone();
                    refs.push(o.id);
                    refs.extend(&k.refs);
                    Term { s: format!("SELECT {}, {} ORDER BY {}", c.name(), o.name(), k.s), refs: vec![c.id, o.id] }
                }
            };
            l.projs.push(Proj { body, settings: proj_settings(g), agg: None });
        }
    }
    l.projs
}

pub fn gen_pred(g: &mut Source, cols: &[Col], depth: u32) -> Pred {
    if depth > 0 && g.bool_with(0.35) {
        let a = gen_pred(g, cols, depth - 1);
        let b = gen_pred(g, cols, depth - 1);
        return match g.int(0u32..=4) {
            0 | 1 => Pred::And(Box::new(a), Box::new(b)),
            2 | 3 => Pred::Or(Box::new(a), Box::new(b)),
            _ => Pred::Not(Box::new(a)),
        };
    }
    let c = &cols[g.index(cols.len())];
    Pred::Atom(gen_atom(g, c))
}

fn gen_atom(g: &mut Source, c: &Col) -> Term {
    let n = c.name();
    // whole-column predicates first
    let special: Option<String> = match c.kind {
        Kind::ArrI if g.bool_with(0.5) => Some(match g.int(0u32..=3) {
            0 => format!("has({n}, {})", g.int(-3i32..=5)),
            1 => format!("hasAny({n}, [{}, {}])", g.int(-3i32..=5), g.int(-3i32..=5)),
            2 => format!("empty({n})"),
            _ => format!("hasAll({n}, [{}])", g.int(-3i32..=5)),
        }),
        Kind::ArrS if g.bool_with(0.5) => Some(match g.int(0u32..=3) {
            0 => format!("has({n}, {})", str_lit(g)),
            1 => format!("hasAnyTokens({n}, [{}], {})", str_lit(g), g.pick(TOKENIZERS)),
            2 => format!("notEmpty({n})"),
            _ => format!("hasAllTokens({n}, {}, {})", str_lit(g), g.pick(TOKENIZERS)),
        }),
        Kind::MapSI if g.bool_with(0.5) => Some(match g.int(0u32..=3) {
            0 => format!("mapContains({n}, '{}')", g.pick(KEYS)),
            1 => format!("has(mapValues({n}), {})", g.int(-3i32..=5)),
            2 => format!("{n}['{}'] = {}", g.pick(KEYS), g.int(-3i32..=5)),
            _ => format!("mapContainsKeyLike({n}, 'k%')"),
        }),
        Kind::NI32 | Kind::LcNStr | Kind::Dyn(_) | Kind::Var if g.bool_with(0.2) => Some(format!("{n} IS {}NULL", if g.bool() { "NOT " } else { "" })),
        _ => None,
    };
    if let Some(s) = special {
        return Term { s, refs: vec![c.id] };
    }
    let v = views(c.kind);
    let (tpl, vt) = v[g.index(v.len())];
    let e = tpl.replace("{c}", &n);
    let s = match vt {
        VT::Flag => {
            if g.bool() {
                e
            } else {
                format!("NOT {e}")
            }
        }
        VT::Str if g.bool_with(0.5) => {
            let w = *g.pick(WORDS);
            match g.int(0u32..=10) {
                0 => format!("{e} LIKE '%{}%'", &w[..1]),
                1 => format!("startsWith({e}, '{}')", &w[..w.len().min(2)]),
                2 => format!("endsWith({e}, '{}')", &w[w.len() - 1..]),
                3 => format!("hasToken({e}, '{}')", w.replace('_', "")),
                4 => format!("hasAnyTokens({e}, ['{w}', '{}'], {})", g.pick(WORDS), g.pick(TOKENIZERS)),
                5 => format!("hasAllTokens({e}, '{w} {}', {})", g.pick(WORDS), g.pick(TOKENIZERS)),
                6 => format!("hasPhrase({e}, '{w} {}'{})", g.pick(WORDS), if g.bool() { format!(", {}", g.pick(TOKENIZERS)) } else { String::new() }),
                7 => format!("match({e}, '{}.')", &w[..1]),
                8 => format!("position({e}, '{}') > 0", &w[..1]),
                9 => format!("multiSearchAny({e}, ['{}', '{}'])", w, g.pick(WORDS)),
                _ => format!("{e} NOT LIKE '%{}%'", &w[..1]),
            }
        }
        _ => match g.int(0u32..=10) {
            10 => format!("{e} {}IN (SELECT {e} FROM {REF} WHERE seq % {} = {})", if g.bool_with(0.2) { "NOT " } else { "" }, g.int(2u32..=5), g.int(0u32..=1)),
            0..=4 => format!("{e} {} {}", g.pick(&["=", "!=", "<", "<=", ">", ">="]), lit_of(g, vt)),
            5 | 6 => {
                let k = g.int(1usize..=4);
                let l: Vec<String> = (0..k).map(|_| lit_of(g, vt)).collect();
                format!("{e} {}IN ({})", if g.bool_with(0.2) { "NOT " } else { "" }, l.join(", "))
            }
            7 => format!("{e} BETWEEN {} AND {}", lit_of(g, vt), lit_of(g, vt)),
            8 => format!("{e} IS NULL"),
            _ => format!("{e} = {e}"),
        },
    };
    Term { s, refs: vec![c.id] }
}

fn gen_select(g: &mut Source, cols: &[Col], scalar_only: bool) -> Vec<Term> {
    let n = g.int(1usize..=4);
    let mut out: Vec<Term> = vec![];
    for _ in 0..n {
        let c = if scalar_only {
            let Some(c) = pick_col(g, cols, |c| c.kind.scalar()) else { break };
            c
        } else {
            &cols[g.index(cols.len())]
        };
        let tpl = if scalar_only {
            let v = views(c.kind);
            v[g.index(v.len())].0
        } else {
            let ex = select_extras(c.kind);
            ex[g.index(ex.len())]
        };
        let t = Term::of(tpl, c);
        if !out.contains(&t) {
            out.push(t);
        }
    }
    if out.is_empty() {
        out.push(Term { s: "seq".into(), refs: vec![] });
    }
    out
}

const QUERY_SETTINGS: &[(&str, &[&str])] = &[
    ("max_threads", &["1", "2", "4"]),
    ("max_block_size", &["1", "3", "100", "65409"]),
    ("optimize_read_in_order", &["0", "1"]),
    ("optimize_aggregation_in_order", &["0", "1"]),
    ("optimize_use_projections", &["0", "1"]),
    ("optimize_use_implicit_projections", &["0", "1"]),
    ("use_skip_indexes", &["0", "1"]),
    ("use_skip_indexes_if_final", &["0", "1"]),
    ("use_skip_indexes_on_data_read", &["0", "1"]),
    ("use_query_condition_cache", &["0", "1"]),
    ("optimize_move_to_prewhere", &["0", "1"]),
    ("optimize_move_to_prewhere_if_final", &["0", "1"]),
    ("optimize_trivial_count_query", &["0", "1"]),
    ("query_plan_direct_read_from_text_index", &["0", "1"]),
    ("query_plan_text_index_add_hint", &["0", "1"]),
    ("secondary_indices_enable_bulk_filtering", &["0", "1"]),
    ("enable_vertical_final", &["0", "1"]),
    ("do_not_merge_across_partitions_select_final", &["0", "1"]),
    ("split_parts_ranges_into_intersecting_and_non_intersecting_final", &["0", "1"]),
    ("read_in_order_two_level_merge_threshold", &["0", "100"]),
    ("merge_tree_min_rows_for_concurrent_read", &["1", "20163"]),
    ("max_streams_to_max_threads_ratio", &["1", "8"]),
    ("optimize_functions_to_subcolumns", &["0", "1"]),
    ("query_plan_optimize_lazy_materialization", &["0", "1"]),
    ("query_plan_max_limit_for_lazy_materialization", &["0", "10"]),
    ("allow_experimental_parallel_reading_from_replicas", &["0"]),
    ("apply_prewhere_after_final", &["0", "1"]),
    ("use_primary_key", &["0", "1"]),
    ("force_data_skipping_indices", &[""]),
    ("query_plan_merge_filters", &["0", "1"]),
    ("query_plan_reuse_storage_ordering_for_window_functions", &["0", "1"]),
    ("read_in_order_use_virtual_row", &["0", "1"]),
    ("optimize_on_insert", &["0", "1"]),
    ("use_skip_indexes_for_disjunctions", &["0", "1"]),
    ("use_skip_indexes_for_top_k", &["0", "1"]),
    ("use_top_k_dynamic_filtering", &["0", "1"]),
];

pub fn gen_query(g: &mut Source, cols: &[Col], layouts: &[Layout]) -> Query {
    let any_repl = layouts.iter().any(|l| l.replacing);
    let mut q = Query { sel: vec![], pre: None, wh: None, shape: Shape::Plain, fin: any_repl && g.bool_with(0.7), settings: vec![] };
    if g.bool_with(0.6) {
        q.wh = Some(gen_pred(g, cols, 2));
    }
    if g.bool_with(0.25) {
        q.pre = Some(gen_pred(g, cols, 1));
    }
    // aim at an aggregate projection
    let agg_proj = layouts.iter().flat_map(|l| l.projs.iter()).filter_map(|p| p.agg.clone()).collect::<Vec<_>>();
    let shape_pick = g.int(0u32..=9);
    if !agg_proj.is_empty() && shape_pick < 3 {
        let (gt, st, mt) = agg_proj[g.index(agg_proj.len())].clone();
        let mut aggs = vec![Term { s: "count()".into(), refs: vec![] }];
        if g.bool() {
            aggs.push(Term { s: format!("sum({})", st.s), refs: st.refs.clone() });
        }
        if g.bool() {
            aggs.push(Term { s: format!("{}({})", g.pick(&["min", "max"]), mt.s), refs: mt.refs.clone() });
        }
        let keys = if g.bool_with(0.85) { vec![gt.clone()] } else { vec![] };
        if g.bool_with(0.6) {
            // projection-compatible filter: only on the group key
            let c = cols.iter().find(|c| gt.refs.contains(&c.id)).unwrap();
            q.wh = Some(Pred::Atom(gen_atom(g, c)));
        }
        if g.bool_with(0.6) {
            q.pre = None;
        }
        q.sel = vec![];
        q.shape = Shape::Agg { keys, aggs };
        return with_settings(g, q);
    }
    match shape_pick {
        3 => q.shape = Shape::Count,
        4 | 5 => {
            let nk = g.int(0usize..=2);
            let mut keys = vec![];
            // GROUP BY a sorting-key prefix (optimize_aggregation_in_order)
            if let Some(l) = layouts.first() {
                if g.bool_with(0.4) {
                    let np = g.int(0..=l.order_by.len());
                    for k in &l.order_by[..np] {
                        if k.t.refs.iter().all(|r| cols.iter().any(|c| c.id == *r && c.kind.scalar())) {
                            keys.push(k.t.clone());
                        }
                    }
                }
            }
            for _ in 0..nk {
                if let Some(c) = pick_col(g, cols, |c| c.kind.scalar()) {
                    let v = views(c.kind);
                    let t = Term::of(v[g.index(v.len())].0, c);
                    if !keys.contains(&t) {
                        keys.push(t);
                    }
                }
            }
            let na = g.int(1usize..=3);
            let mut aggs = vec![];
            for _ in 0..na {
                let c = &cols[g.index(cols.len())];
                let v = views(c.kind);
                let (tpl, vt) = v[g.index(v.len())];
                let e = tpl.replace("{c}", &c.name());
                let s = match (vt, g.int(0u32..=6)) {
                    (VT::Int(..), 0 | 1) => format!("sum({e})"),
                    (VT::Dec, 0 | 1) => format!("sum({e})"),
                    (VT::Float, 2 | 3) => format!("uniqExact({e})"),
                    (_, 2) => format!("min({e})"),
                    (_, 3) => format!("max({e})"),
                    (_, 4) => format!("uniqExact({e})"),
                    (_, 5) => format!("count({e})"),
                    (_, _) => format!("countIf({})", gen_atom(g, c).s),
                };
                aggs.push(Term { s, refs: vec![c.id] });
            }
            q.shape = Shape::Agg { keys, aggs };
        }
        6 | 7 => {
            // ORDER BY key prefix (read-in-order) then every selected column: a total order on the output
            q.sel = gen_select(g, cols, true);
            let mut order = vec![];
            if let Some(l) = layouts.first() {
                let np = g.int(0..=l.order_by.len());
                let rev = g.bool_with(0.3);
                for k in &l.order_by[..np] {
                    let ok = k.t.refs.iter().all(|r| cols.iter().any(|c| c.id == *r && c.kind.scalar()));
                    if ok {
                        order.push((k.t.clone(), k.desc ^ rev));
                    }
                }
            }
            for t in &q.sel {
                order.push((t.clone(), g.bool_with(0.3)));
            }
            q.shape = Shape::Ordered { order, limit: *g.pick(&[1u32, 3, 10, 100, 100000]) };
        }
        _ => q.sel = gen_select(g, cols, false),
    }
    with_settings(g, q)
}

fn with_settings(g: &mut Source, mut q: Query) -> Query {
    let n = g.int(0usize..=6);
    for _ in 0..n {
        let (k, vs) = QUERY_SETTINGS[g.index(QUERY_SETTINGS.len())];
        if k == "force_data_skipping_indices" {
            continue;
        }
        if !q.settings.iter().any(|(a, _)| a == k) {
            q.settings.push((k.to_string(), g.pick(vs).to_string()));
        }
    }
    q
}

fn dedup_settings(s: &mut Vec<(String, String)>) {
    let mut seen: Vec<String> = vec![];
    s.retain(|(k, _)| {
        if seen.contains(k) {
            false
        } else {
            seen.push(k.clone());
            true
        }
    });
}

fn replacing_key_cols(case_cols: &[Col], layouts: &[Layout]) -> Option<Vec<u32>> {
    // columns that appear as bare identity sorting-key expressions of every replacing variant
    let reps: Vec<&Layout> = layouts.iter().filter(|l| l.replacing).collect();
    if reps.is_empty() {
        return None;
    }
    let mut out = vec![];
    for c in case_cols {
        if reps.iter().all(|l| l.order_by.iter().any(|k| k.t.s == c.name())) {
            out.push(c.id);
        }
    }
    Some(out)
}

pub fn gen_case(g: &mut Source) -> Case {
    let ncols = g.int(2usize..=6);
    let mut cols = vec![];
    for i in 0..ncols {
        let kind = *g.weighted(KINDS);
        let dens = *g.weighted(&[(5, 0u8), (2, 5), (2, 9), (1, 10)]);
        cols.push(Col { id: i as u32, kind, dens });
    }
    let nv = *g.weighted(&[(3, 1usize), (2, 2)]);
    let mut variants = vec![];
    for _ in 0..nv {
        let rep = g.bool_with(0.2);
        variants.push(gen_layout(g, &cols, rep));
    }
    let mut ops = vec![];
    let mut seq = 1u64;
    let nops = g.int(1usize..=6);
    let upd_ok = g.bool_with(0.7);
    if upd_ok {
        for v in variants.iter_mut() {
            v.settings.push(("enable_block_number_column".into(), "1".into()));
            v.settings.push(("enable_block_offset_column".into(), "1".into()));
        }
    }
    for v in variants.iter_mut() {
        if g.bool_with(0.15) {
            // allow later ADD PROJECTION ops with mutations
            v.settings.push(("lightweight_mutation_projection_mode".into(), "'rebuild'".into()));
            v.settings.push(("deduplicate_merge_projection_mode".into(), "'rebuild'".into()));
        }
        dedup_settings(&mut v.settings);
        if v.order_by.iter().any(|k| k.desc) {
            v.settings.push(("allow_experimental_reverse_key".into(), "1".into()));
        }
        if !v.projs.is_empty() && !v.settings.iter().any(|(k, _)| k == "lightweight_mutation_projection_mode") {
            v.settings.push(("lightweight_mutation_projection_mode".into(), "'rebuild'".into()));
            v.settings.push(("deduplicate_merge_projection_mode".into(), "'rebuild'".into()));
        }
    }
    let rk = replacing_key_cols(&cols, &variants);
    for i in 0..nops {
        let w = if i == 0 { 0 } else { *g.weighted(&[(6, 0u32), (2, 6), (2, 8), (3, 10), (1, 11), (1, 12), (2, 13)]) };
        match w {
            0..=5 => {
                if g.bool_with(0.15) {
                    let n = *g.pick(&[100u64, 1000, 9000, 70000]);
                    ops.push(Op::Insert(Batch::Bulk { seq0: seq, n, salt: g.int(0u32..=1000) }));
                    seq += n;
                } else {
                    let n = g.int(1usize..=12);
                    let rows: Vec<Vec<String>> = (0..n).map(|_| cols.iter().map(|c| value_lit(g, c.kind, c.dens as f64 / 10.0)).collect()).collect();
                    ops.push(Op::Insert(Batch::Rows { seq0: seq, rows }));
                    seq += n as u64;
                }
            }
            6 | 7 => ops.push(Op::Optimize),
            8 | 9 => {
                let dc: Vec<Col> = match &rk {
                    Some(ids) => cols.iter().filter(|c| ids.contains(&c.id)).cloned().collect(),
                    None => cols.clone(),
                };
                if !dc.is_empty() {
                    let p = gen_pred(g, &dc, 1);
                    if g.bool_with(0.75) {
                        ops.push(Op::Delete(p))
                    } else {
                        ops.push(Op::MutDelete(p))
                    }
                }
            }
            10 if upd_ok => {
                let keyish: Vec<u32> = variants
                    .iter()
                    .flat_map(|l| l.order_by.iter().flat_map(|k| k.t.refs.clone()).chain(l.partition.iter().flat_map(|p| p.refs.clone())))
                    .collect();
                if let Some(c) = pick_col(g, &cols, |c| !keyish.contains(&c.id)) {
                    let mut val = value_lit(g, c.kind, 0.2);
                    if c.kind == Kind::MapSI {
                        // map literals `{...}` are only valid in VALUES
                        val = format!("map({})", val.trim_matches(|x| x == '{' || x == '}').replace(": ", ", "));
                        if val == "map()" {
                            val = "map()::Map(String, Int32)".into();
                        }
                    }
                    let p = gen_pred(g, &cols, 1);
                    ops.push(Op::Update { col: c.id, val, pred: p });
                }
            }
            11 => {
                let v = g.index(variants.len());
                if g.bool() {
                    let c = &cols[g.index(cols.len())];
                    if let Some(ix) = index_for(g, c) {
                        ops.push(Op::AddIndex { v, ix, materialize: g.bool_with(0.4) });
                    }
                } else {
                    let tmp = gen_layout_projs(g, &cols);
                    if let Some(p) = tmp.into_iter().next() {
                        ops.push(Op::AddProj { v, p, materialize: g.bool_with(0.4) });
                    }
                }
            }
            13 => {
                let c = &cols[g.index(cols.len())];
                ops.push(Op::Modify { col: c.id, to: g.pick(widen(c.kind)).to_string() });
            }
            _ => ops.push(Op::Reattach),
        }
    }
    let nq = g.int(2usize..=8);
    let queries: Vec<Query> = (0..nq).map(|_| gen_query(g, &cols, &variants)).collect();
    // interleave checks after writes, with the query condition cache on
    let mut ops2 = vec![];
    for op in ops {
        let write = !matches!(op, Op::Insert(_)) || g.bool_with(0.3);
        ops2.push(op);
        if write && g.bool_with(0.5) {
            let mut q = queries[g.index(queries.len())].clone();
            q.settings.retain(|(k, _)| k != "use_query_condition_cache");
            q.settings.push(("use_query_condition_cache".into(), "1".into()));
            ops2.push(Op::Check(q));
        }
    }
    let ops = ops2;
    let mut insert_settings = vec![];
    if g.bool_with(0.3) {
        insert_settings.push(("max_insert_block_size".into(), g.pick(&["2", "5", "1000"]).to_string()));
        insert_settings.push(("min_insert_block_size_rows".into(), "1".into()));
    }
    Case { cols, variants, ops, queries, insert_settings }
}

// ---------------------------------------------------------------- validity and rendering

impl Case {
    pub fn col(&self, id: u32) -> Option<&Col> {
        self.cols.iter().find(|c| c.id == id)
    }
    /// every referenced column exists (shrinking may remove columns)
    pub fn valid(&self) -> bool {
        let mut refs = vec![];
        self.refs(&mut refs);
        if !refs.iter().all(|r| self.col(*r).is_some()) || self.cols.is_empty() || self.variants.is_empty() {
            return false;
        }
        for op in &self.ops {
            if let Op::Insert(Batch::Rows { rows, .. }) = op {
                if rows.iter().any(|r| r.len() != self.cols.len()) {
                    return false;
                }
            }
        }
        // deletes on replacing variants only over identity key columns
        if let Some(ids) = replacing_key_cols(&self.cols, &self.variants) {
            for op in &self.ops {
                if let Op::Delete(p) | Op::MutDelete(p) = op {
                    let mut r = vec![];
                    p.refs(&mut r);
                    if !r.iter().all(|x| ids.contains(x)) {
                        return false;
                    }
                }
            }
            if self.variants.iter().any(|l| l.replacing && l.order_by.is_empty()) {
                return false;
            }
            for l in self.variants.iter().filter(|l| l.replacing) {
                if let Some(p) = &l.partition {
                    let ok = p.refs.iter().all(|r| l.order_by.iter().any(|k| self.col(*r).map(|c| c.name() == k.t.s).unwrap_or(false)));
                    if !ok {
                        return false;
                    }
                }
            }
        }
        true
    }
    pub fn refs(&self, out: &mut Vec<u32>) {
        for l in &self.variants {
            for k in &l.order_by {
                out.extend(&k.t.refs);
            }
            if let Some(p) = &l.partition {
                out.extend(&p.refs);
            }
            for i in &l.indexes {
                out.extend(&i.t.refs);
            }
            for p in &l.projs {
                out.extend(&p.body.refs);
            }
            for (c, _) in &l.codecs {
                out.push(*c);
            }
        }
        for op in &self.ops {
            match op {
                Op::AddIndex { ix, .. } => out.extend(&ix.t.refs),
                Op::AddProj { p, .. } => out.extend(&p.body.refs),
                Op::Delete(p) | Op::MutDelete(p) => p.refs(out),
                Op::Update { col, pred, .. } => {
                    out.push(*col);
                    pred.refs(out)
                }
                Op::Modify { col, .. } => out.push(*col),
                _ => {}
            }
        }
        for q in &self.queries {
            for t in &q.sel {
                out.extend(&t.refs);
            }
            if let Some(p) = &q.pre {
                p.refs(out);
            }
            if let Some(p) = &q.wh {
                p.refs(out);
            }
            match &q.shape {
                Shape::Agg { keys, aggs } => {
                    for t in keys.iter().chain(aggs) {
                        out.extend(&t.refs);
                    }
                }
                Shape::Ordered { order, .. } => {
                    for (t, _) in order {
                        out.extend(&t.refs);
                    }
                }
                _ => {}
            }
        }
        for op in &self.ops {
            if let Op::Check(q) = op {
                let tmp = Case { cols: vec![], variants: vec![], ops: vec![], queries: vec![q.clone()], insert_settings: vec![] };
                tmp.refs(out);
            }
        }
    }
}

pub const REF: &str = "ref_t";
pub fn vname(i: usize) -> String {
    format!("mt{i}")
}

pub fn render_create(c: &Case, table: &str, layout: Option<&Layout>) -> String {
    let mut defs = vec!["seq UInt64".to_string()];
    for col in &c.cols {
        let mut d = format!("{} {}", col.name(), col.kind.sql_type());
        if let Some(l) = layout {
            if let Some((_, cd)) = l.codecs.iter().find(|(id, _)| *id == col.id) {
                d.push_str(&format!(" CODEC({cd})"));
            }
        }
        defs.push(d);
    }
    let Some(l) = layout else {
        return format!("CREATE TABLE {table} ({}) ENGINE = Memory", defs.join(", "));
    };
    for (i, ix) in l.indexes.iter().enumerate() {
        defs.push(format!("INDEX i{i} {} TYPE {} GRANULARITY {}", ix.t.s, ix.typ, ix.gran));
    }
    for (i, p) in l.projs.iter().enumerate() {
        let ws = if p.settings.is_empty() {
            String::new()
        } else {
            let st: Vec<String> = p.settings.iter().map(|(k, v)| format!("{k} = {}", quote_setting(v))).collect();
            format!(" WITH SETTINGS ({})", st.join(", "))
        };
        defs.push(format!("PROJECTION p{i} ({}){ws}", p.body.s));
    }
    let eng = if l.replacing { "ReplacingMergeTree(seq)" } else { "MergeTree" };
    let order: Vec<String> = l.order_by.iter().map(|k| if k.desc { format!("{} DESC", k.t.s) } else { k.t.s.clone() }).collect();
    let mut s = format!("CREATE TABLE {table} ({}) ENGINE = {eng}", defs.join(", "));
    if let Some(p) = &l.partition {
        s.push_str(&format!(" PARTITION BY {}", p.s));
    }
    if order.is_empty() {
        s.push_str(" ORDER BY tuple()");
    } else {
        s.push_str(&format!(" ORDER BY ({})", order.join(", ")));
    }
    if let Some(n) = l.pk_len {
        if n < l.order_by.len() {
            let pk: Vec<String> = l.order_by[..n].iter().map(|k| k.t.s.clone()).collect();
            s.push_str(&format!(" PRIMARY KEY ({})", pk.join(", ")));
        }
    }
    if !l.settings.is_empty() {
        let st: Vec<String> = l.settings.iter().map(|(k, v)| format!("{k} = {}", quote_setting(v))).collect();
        s.push_str(&format!(" SETTINGS {}", st.join(", ")));
    }
    s
}

fn quote_setting(v: &str) -> String {
    if v.starts_with('\'') || v.parse::<f64>().is_ok() {
        v.to_string()
    } else {
        format!("'{v}'")
    }
}

pub fn render_insert(c: &Case, table: &str, b: &Batch) -> String {
    let names: Vec<String> = std::iter::once("seq".to_string()).chain(c.cols.iter().map(|c| c.name())).collect();
    match b {
        Batch::Rows { seq0, rows } => {
            let vals: Vec<String> = rows.iter().enumerate().map(|(i, r)| format!("({}, {})", seq0 + i as u64, r.join(", "))).collect();
            format!("INSERT INTO {table} ({}) VALUES {}", names.join(", "), vals.join(", "))
        }
        Batch::Bulk { seq0, n, salt } => {
            let exprs: Vec<String> = std::iter::once(format!("{seq0} + number"))
                .chain(c.cols.iter().map(|col| format!("{} AS {}", bulk_expr(col.kind, col.id, *salt, col.dens), col.name())))
                .collect();
            format!("INSERT INTO {table} ({}) SELECT {} FROM numbers({n})", names.join(", "), exprs.join(", "))
        }
    }
}

/// statements of one op, for the reference table and for a variant
pub fn render_op(c: &Case, op: &Op, table: &str, is_ref: bool) -> Vec<String> {
    match op {
        Op::Insert(b) => vec![render_insert(c, table, b)],
        Op::Optimize => {
            if is_ref {
                vec![]
            } else {
                vec![format!("OPTIMIZE TABLE {table} FINAL")]
            }
        }
        Op::Delete(p) => {
            if is_ref {
                vec![format!("ALTER TABLE {table} DELETE WHERE {} SETTINGS mutations_sync = 1", p.render())]
            } else {
                vec![format!("DELETE FROM {table} WHERE {}", p.render())]
            }
        }
        Op::MutDelete(p) => vec![format!("ALTER TABLE {table} DELETE WHERE {} SETTINGS mutations_sync = 1", p.render())],
        Op::Update { col, val, pred } => {
            let n = c.col(*col).map(|c| c.name()).unwrap_or_default();
            if is_ref {
                vec![format!("ALTER TABLE {table} UPDATE {n} = {val} WHERE {} SETTINGS mutations_sync = 1", pred.render())]
            } else {
                vec![format!("UPDATE {table} SET {n} = {val} WHERE {}", pred.render())]
            }
        }
        Op::Check(_) => vec![],
        Op::Modify { col, to } => {
            let n = c.col(*col).map(|c| c.name()).unwrap_or_default();
            vec![format!("ALTER TABLE {table} MODIFY COLUMN {n} {to} SETTINGS mutations_sync = 1")]
        }
        Op::AddIndex { v, ix, materialize } => {
            if is_ref || table != vname(*v) {
                return vec![];
            }
            let mut r = vec![format!("ALTER TABLE {table} ADD INDEX ia{} {} TYPE {} GRANULARITY {}", c.ops.iter().position(|o| o == op).unwrap_or(0), ix.t.s, ix.typ, ix.gran)];
            if *materialize {
                r.push(format!("ALTER TABLE {table} MATERIALIZE INDEX ia{} SETTINGS mutations_sync = 1", c.ops.iter().position(|o| o == op).unwrap_or(0)));
            }
            r
        }
        Op::AddProj { v, p, materialize } => {
            if is_ref || table != vname(*v) {
                return vec![];
            }
            let n = c.ops.iter().position(|o| o == op).unwrap_or(0);
            let ws = if p.settings.is_empty() {
                String::new()
            } else {
                let st: Vec<String> = p.settings.iter().map(|(k, v)| format!("{k} = {}", quote_setting(v))).collect();
                format!(" WITH SETTINGS ({})", st.join(", "))
            };
            let mut r = vec![format!("ALTER TABLE {table} ADD PROJECTION pa{n} ({}){ws}", p.body.s)];
            if *materialize {
                r.push(format!("ALTER TABLE {table} MATERIALIZE PROJECTION pa{n} SETTINGS mutations_sync = 1"));
            }
            r
        }
        Op::Reattach => {
            if is_ref {
                vec![]
            } else {
                vec![format!("DETACH TABLE {table}"), format!("ATTACH TABLE {table}")]
            }
        }
    }
}

/// the query text for a source (table name, or the FINAL-equivalent subquery for the reference)
pub fn render_query(q: &Query, from: &str, final_kw: bool, merge_pre: bool) -> String {
    let fin = if final_kw { " FINAL" } else { "" };
    let mut w = vec![];
    let mut pre = String::new();
    if let Some(p) = &q.pre {
        if merge_pre {
            w.push(p.render());
        } else {
            pre = format!(" PREWHERE {}", p.render());
        }
    }
    if let Some(p) = &q.wh {
        w.push(p.render());
    }
    let wh = if w.is_empty() { String::new() } else { format!(" WHERE {}", w.join(" AND ")) };
    match &q.shape {
        Shape::Plain => {
            let s: Vec<&str> = q.sel.iter().map(|t| t.s.as_str()).collect();
            format!("SELECT {} FROM {from}{fin}{pre}{wh}", s.join(", "))
        }
        Shape::Count => format!("SELECT count() FROM {from}{fin}{pre}{wh}"),
        Shape::Agg { keys, aggs } => {
            let k: Vec<&str> = keys.iter().map(|t| t.s.as_str()).collect();
            let a: Vec<&str> = aggs.iter().map(|t| t.s.as_str()).collect();
            let sel: Vec<&str> = k.iter().chain(a.iter()).copied().collect();
            let gb = if k.is_empty() { String::new() } else { format!(" GROUP BY {}", k.join(", ")) };
            format!("SELECT {} FROM {from}{fin}{pre}{wh}{gb}", sel.join(", "))
        }
        Shape::Ordered { order, limit } => {
            let s: Vec<&str> = q.sel.iter().map(|t| t.s.as_str()).collect();
            let o: Vec<String> = order.iter().map(|(t, d)| format!("{}{}", t.s, if *d { " DESC" } else { "" })).collect();
            format!("SELECT {} FROM {from}{fin}{pre}{wh} ORDER BY {} LIMIT {limit}", s.join(", "), o.join(", "))
        }
    }
}

/// the reference source equivalent to `FINAL` on a ReplacingMergeTree(seq) variant: the row with the
/// greatest `seq` per (partition, sorting key)
pub fn ref_final_source(l: &Layout) -> String {
    let mut by: Vec<String> = l.order_by.iter().map(|k| k.t.s.clone()).collect();
    if let Some(p) = &l.partition {
        by.push(p.s.clone());
    }
    format!("(SELECT * FROM {REF} ORDER BY seq DESC LIMIT 1 BY {})", by.join(", "))
}

// ---------------------------------------------------------------- shrinking

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    // fewer queries: each one alone first
    if c.queries.len() > 1 {
        for i in 0..c.queries.len() {
            visit(Case { queries: vec![c.queries[i].clone()], ..c.clone() })?;
        }
    }
    if c.variants.len() > 1 {
        for i in 0..c.variants.len() {
            visit(Case { variants: vec![c.variants[i].clone()], ..c.clone() })?;
        }
    }
    // fewer ops
    for i in 0..c.ops.len() {
        let mut y = c.clone();
        y.ops.remove(i);
        if !y.ops.is_empty() {
            visit(y)?;
        }
    }
    if !c.insert_settings.is_empty() {
        visit(Case { insert_settings: vec![], ..c.clone() })?;
    }
    // unreferenced columns
    let mut refs = vec![];
    c.refs(&mut refs);
    for (i, col) in c.cols.iter().enumerate() {
        if !refs.contains(&col.id) && c.cols.len() > 1 {
            let mut y = c.clone();
            y.cols.remove(i);
            for op in y.ops.iter_mut() {
                if let Op::Insert(Batch::Rows { rows, .. }) = op {
                    for r in rows.iter_mut() {
                        r.remove(i);
                    }
                }
            }
            visit(y)?;
        }
    }
    // layout simplification
    for (vi, l) in c.variants.iter().enumerate() {
        let mut with = |f: &dyn Fn(&mut Layout)| {
            let mut y = c.clone();
            f(&mut y.variants[vi]);
            visit(y)
        };
        for i in 0..l.projs.len() {
            with(&|l| {
                l.projs.remove(i);
            })?;
            if !l.projs[i].settings.is_empty() {
                with(&|l| l.projs[i].settings.clear())?;
            }
        }
        for i in 0..l.indexes.len() {
            with(&|l| {
                l.indexes.remove(i);
            })?;
        }
        if l.partition.is_some() {
            with(&|l| l.partition = None)?;
        }
        if l.pk_len.is_some() {
            with(&|l| l.pk_len = None)?;
        }
        for i in (0..l.order_by.len()).rev() {
            with(&|l| {
                l.order_by.remove(i);
                if let Some(n) = l.pk_len {
                    if n >= l.order_by.len() {
                        l.pk_len = None;
                    }
                }
            })?;
        }
        for i in 0..l.order_by.len() {
            if l.order_by[i].desc {
                with(&|l| l.order_by[i].desc = false)?;
            }
        }
        for i in 0..l.codecs.len() {
            with(&|l| {
                l.codecs.remove(i);
            })?;
        }
        for i in 0..l.settings.len() {
            with(&|l| {
                l.settings.remove(i);
            })?;
        }
        if l.replacing && c.queries.iter().all(|q| !q.fin) {
            with(&|l| l.replacing = false)?;
        }
    }
    // smaller batches
    for (oi, op) in c.ops.iter().enumerate() {
        match op {
            Op::Insert(Batch::Rows { seq0, rows }) if rows.len() > 1 => {
                let h = rows.len() / 2;
                for part in [&rows[..h], &rows[h..]] {
                    let mut y = c.clone();
                    y.ops[oi] = Op::Insert(Batch::Rows { seq0: *seq0, rows: part.to_vec() });
                    visit(y)?;
                }
                for r in 0..rows.len() {
                    let mut v = rows.clone();
                    v.remove(r);
                    let mut y = c.clone();
                    y.ops[oi] = Op::Insert(Batch::Rows { seq0: *seq0, rows: v });
                    visit(y)?;
                }
            }
            Op::Insert(Batch::Bulk { seq0, n, salt }) if *n > 1 => {
                for m in [n / 10, n / 2, n - 1] {
                    if m >= 1 && m < *n {
                        let mut y = c.clone();
                        y.ops[oi] = Op::Insert(Batch::Bulk { seq0: *seq0, n: m, salt: *salt });
                        visit(y)?;
                    }
                }
            }
            Op::Delete(p) | Op::MutDelete(p) | Op::Update { pred: p, .. } => {
                let mk = |np: Pred| -> Op {
                    match op {
                        Op::Delete(_) => Op::Delete(np),
                        Op::MutDelete(_) => Op::MutDelete(np),
                        Op::Update { col, val, .. } => Op::Update { col: *col, val: val.clone(), pred: np },
                        _ => unreachable!(),
                    }
                };
                let mut subs = vec![];
                sub_preds(p, &mut subs);
                for s in subs {
                    let mut y = c.clone();
                    y.ops[oi] = mk(s);
                    visit(y)?;
                }
                if let Op::Delete(p) = op {
                    let mut y = c.clone();
                    y.ops[oi] = Op::MutDelete(p.clone());
                    visit(y)?;
                }
            }
            _ => {}
        }
    }
    // simpler cell values
    for (oi, op) in c.ops.iter().enumerate() {
        if let Op::Insert(Batch::Rows { seq0, rows }) = op {
            for (ri, r) in rows.iter().enumerate() {
                for (ci, v) in r.iter().enumerate() {
                    let d = default_lit(c.cols[ci].kind);
                    if v != d {
                        let mut rows2 = rows.clone();
                        rows2[ri][ci] = d.to_string();
                        let mut y = c.clone();
                        y.ops[oi] = Op::Insert(Batch::Rows { seq0: *seq0, rows: rows2 });
                        visit(y)?;
                    }
                }
            }
        }
    }
    // query simplification
    for (qi, q) in c.queries.iter().enumerate() {
        let mut with = |f: &dyn Fn(&mut Query)| {
            let mut y = c.clone();
            f(&mut y.queries[qi]);
            visit(y)
        };
        for i in 0..q.settings.len() {
            with(&|q| {
                q.settings.remove(i);
            })?;
        }
        if q.pre.is_some() {
            with(&|q| q.pre = None)?;
            let mut subs = vec![];
            sub_preds(q.pre.as_ref().unwrap(), &mut subs);
            for s in subs {
                with(&|q| q.pre = Some(s.clone()))?;
            }
        }
        if q.wh.is_some() {
            with(&|q| q.wh = None)?;
            let mut subs = vec![];
            sub_preds(q.wh.as_ref().unwrap(), &mut subs);
            for s in subs {
                with(&|q| q.wh = Some(s.clone()))?;
            }
        }
        if q.sel.len() > 1 && !matches!(q.shape, Shape::Ordered { .. }) {
            for i in 0..q.sel.len() {
                with(&|q| {
                    q.sel.remove(i);
                })?;
            }
        }
        match &q.shape {
            Shape::Agg { keys, aggs } => {
                for i in 0..keys.len() {
                    with(&|q| {
                        if let Shape::Agg { keys, .. } = &mut q.shape {
                            keys.remove(i);
                        }
                    })?;
                }
                if aggs.len() > 1 {
                    for i in 0..aggs.len() {
                        with(&|q| {
                            if let Shape::Agg { aggs, .. } = &mut q.shape {
                                aggs.remove(i);
                            }
                        })?;
                    }
                }
            }
            Shape::Ordered { order, limit } => {
                let nsel = q.sel.len();
                let npre = order.len() - nsel;
                for i in 0..npre {
                    with(&|q| {
                        if let Shape::Ordered { order, .. } = &mut q.shape {
                            order.remove(i);
                        }
                    })?;
                }
                if *limit > 1 {
                    let l2 = *limit / 2;
                    with(&|q| {
                        if let Shape::Ordered { limit, .. } = &mut q.shape {
                            *limit = l2;
                        }
                    })?;
                }
            }
            _ => {}
        }
    }
    ControlFlow::Continue(())
}

fn sub_preds(p: &Pred, out: &mut Vec<Pred>) {
    match p {
        Pred::And(a, b) | Pred::Or(a, b) => {
            out.push((**a).clone());
            out.push((**b).clone());
            let mut sa = vec![];
            sub_preds(a, &mut sa);
            for s in sa {
                out.push(match p {
                    Pred::And(..) => Pred::And(Box::new(s), b.clone()),
                    _ => Pred::Or(Box::new(s), b.clone()),
                });
            }
            let mut sb = vec![];
            sub_preds(b, &mut sb);
            for s in sb {
                out.push(match p {
                    Pred::And(..) => Pred::And(a.clone(), Box::new(s)),
                    _ => Pred::Or(a.clone(), Box::new(s)),
                });
            }
        }
        Pred::Not(a) => {
            out.push((**a).clone());
            let mut sa = vec![];
            sub_preds(a, &mut sa);
            for s in sa {
                out.push(Pred::Not(Box::new(s)));
            }
        }
        Pred::Atom(_) => {}
    }
}
