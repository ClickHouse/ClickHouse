//! Case generator for the NoREC oracle: an index-heavy MergeTree table, a sequence of data operations,
//! and predicates that are checked as `count() WHERE p` (optimizable) against `sum(if(p, 1, 0))`
//! (not optimizable: no filter, so no PREWHERE, key/skip-index analysis, partition pruning or
//! query condition cache).
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

/// database name: `P02_DB` (default `p02`), so two search processes can share the server
pub fn db() -> &'static str {
    static D: std::sync::OnceLock<String> = std::sync::OnceLock::new();
    D.get_or_init(|| std::env::var("P02_DB").unwrap_or_else(|_| "p02".into()))
}

// ---------------------------------------------------------------- schema

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Table {
    /// a: Int32, UInt16, Int64
    pub ta: u8,
    /// b: UInt8, Int16, Int32
    pub tb: u8,
    /// s: String, LowCardinality(String), FixedString(11), Nullable(String)
    pub ts: u8,
    /// d: Date, Date32, DateTime('UTC'), DateTime64(3, 'UTC')
    pub td: u8,
    /// n: Nullable(Int32), Nullable(Int64), Nullable(UInt8)
    pub tn: u8,
    pub order_by: Vec<KeyExpr>,
    pub pk_prefix: Option<usize>,
    pub partition: Part,
    pub indexes: Vec<Index>,
    pub gran: u32,
    pub wide: bool,
    /// enable_block_number_column/enable_block_offset_column (lightweight UPDATE)
    pub patch: bool,
    /// 0 MergeTree, 1 ReplacingMergeTree
    #[serde(default)]
    pub engine: u8,
    /// column statistics (minmax, uniq, tdigest, countmin) on a, b, d, f: part pruning by statistics
    #[serde(default)]
    pub stats: bool,
    /// bit 0: sparse serialization for every column; bit 1: automatic minmax indexes on all columns;
    /// bit 2: adaptive granularity by bytes (index_granularity_bytes = 1024); bit 3: DELETE as a lightweight update
    #[serde(default)]
    pub extra: u8,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum KeyExpr { A, B, S, D, N, F, IntDivA3, NegB, StartOfMonthD, ToDateD, LowerS, ModA4, HashA, SubstrS }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum Part { None, ModA3, YyyymmD, IntDivB3, FirstS, NIsNull, TupleMonthB2 }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Index { pub kind: IdxKind, pub target: IdxTarget, pub gran: u8 }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum IdxKind { Minmax, Set1, Set8, Bloom, Ngram, TokenBf, TextNonAlpha, TextNgrams, TextArray, TextSplitString }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum IdxTarget { A, B, S, D, F, N, Arr, LowerS, APlusB, ToDateD }

impl KeyExpr {
    fn sql(self) -> &'static str {
        match self {
            KeyExpr::A => "a", KeyExpr::B => "b", KeyExpr::S => "s", KeyExpr::D => "d", KeyExpr::N => "n", KeyExpr::F => "f",
            KeyExpr::IntDivA3 => "intDiv(a, 3)", KeyExpr::NegB => "negate(b)", KeyExpr::StartOfMonthD => "toStartOfMonth(d)",
            KeyExpr::ToDateD => "toDate(d)", KeyExpr::LowerS => "lower(s)", KeyExpr::ModA4 => "a % 4", KeyExpr::HashA => "cityHash64(a)",
            KeyExpr::SubstrS => "substring(s, 1, 2)",
        }
    }
    fn cols(self) -> &'static [char] {
        match self {
            KeyExpr::A | KeyExpr::IntDivA3 | KeyExpr::ModA4 | KeyExpr::HashA => &['a'],
            KeyExpr::B | KeyExpr::NegB => &['b'],
            KeyExpr::S | KeyExpr::LowerS | KeyExpr::SubstrS => &['s'],
            KeyExpr::D | KeyExpr::StartOfMonthD | KeyExpr::ToDateD => &['d'],
            KeyExpr::N => &['n'],
            KeyExpr::F => &['f'],
        }
    }
}

impl Part {
    fn sql(self) -> Option<&'static str> {
        Some(match self {
            Part::None => return None,
            Part::ModA3 => "a % 3", Part::YyyymmD => "toYYYYMM(d)", Part::IntDivB3 => "intDiv(b, 3)", Part::FirstS => "substring(s, 1, 1)",
            Part::NIsNull => "isNull(n)", Part::TupleMonthB2 => "(toMonth(d), b % 2)",
        })
    }
    fn cols(self) -> &'static [char] {
        match self {
            Part::None => &[], Part::ModA3 => &['a'], Part::YyyymmD => &['d'], Part::IntDivB3 => &['b'], Part::FirstS => &['s'],
            Part::NIsNull => &['n'], Part::TupleMonthB2 => &['d', 'b'],
        }
    }
}

impl IdxTarget {
    fn sql(self) -> &'static str {
        match self {
            IdxTarget::A => "a", IdxTarget::B => "b", IdxTarget::S => "s", IdxTarget::D => "d", IdxTarget::F => "f", IdxTarget::N => "n",
            IdxTarget::Arr => "arr", IdxTarget::LowerS => "lower(s)", IdxTarget::APlusB => "a + b", IdxTarget::ToDateD => "toDate(d)",
        }
    }
}

impl IdxKind {
    fn sql(self) -> &'static str {
        match self {
            IdxKind::Minmax => "minmax", IdxKind::Set1 => "set(1)", IdxKind::Set8 => "set(8)", IdxKind::Bloom => "bloom_filter",
            IdxKind::Ngram => "ngrambf_v1(3, 256, 2, 0)", IdxKind::TokenBf => "tokenbf_v1(256, 2, 0)",
            IdxKind::TextNonAlpha => "text(tokenizer = splitByNonAlpha)", IdxKind::TextNgrams => "text(tokenizer = ngrams(2))",
            IdxKind::TextArray => "text(tokenizer = array)", IdxKind::TextSplitString => "text(tokenizer = splitByString([' ', '_']))",
        }
    }
    fn targets(self) -> &'static [IdxTarget] {
        use IdxTarget::*;
        match self {
            IdxKind::Minmax => &[A, B, S, D, F, N, APlusB, ToDateD],
            IdxKind::Set1 | IdxKind::Set8 => &[A, B, S, D, N, APlusB, Arr],
            IdxKind::Bloom => &[A, B, S, D, N, Arr, LowerS],
            IdxKind::Ngram | IdxKind::TokenBf => &[S, LowerS, Arr],
            IdxKind::TextNonAlpha | IdxKind::TextNgrams | IdxKind::TextSplitString => &[S, LowerS],
            IdxKind::TextArray => &[S, LowerS, Arr],
        }
    }
}

pub fn type_a(t: &Table) -> &'static str { ["Int32", "UInt16", "Int64"][t.ta as usize] }
pub fn type_b(t: &Table) -> &'static str { ["UInt8", "Int16", "Int32"][t.tb as usize] }
pub fn type_s(t: &Table) -> &'static str { ["String", "LowCardinality(String)", "FixedString(11)", "Nullable(String)"][t.ts as usize] }
pub fn type_d(t: &Table) -> &'static str { ["Date", "Date32", "DateTime('UTC')", "DateTime64(3, 'UTC')"][t.td as usize] }
pub fn type_n(t: &Table) -> &'static str { ["Nullable(Int32)", "Nullable(Int64)", "Nullable(UInt8)"][t.tn as usize] }

fn key_cols(t: &Table) -> Vec<char> {
    let mut v: Vec<char> = t.order_by.iter().flat_map(|k| k.cols().iter().copied()).collect();
    v.extend(t.partition.cols());
    v
}

fn is_text(k: IdxKind) -> bool {
    matches!(k, IdxKind::TextNonAlpha | IdxKind::TextNgrams | IdxKind::TextArray | IdxKind::TextSplitString)
}

/// at most one text index per expression; no ngram/token bloom filter over Nullable(String)
fn valid_index(t: &Table, existing: &[&Index], ix: &Index) -> bool {
    if is_text(ix.kind) && existing.iter().any(|e| is_text(e.kind) && e.target == ix.target) {
        return false;
    }
    if matches!(ix.kind, IdxKind::Ngram | IdxKind::TokenBf) && t.ts == 3 && matches!(ix.target, IdxTarget::S | IdxTarget::LowerS) {
        return false;
    }
    if ix.kind == IdxKind::Bloom && ix.target == IdxTarget::D && t.td >= 1 {
        return false; // bloom_filter supports Date and DateTime only
    }
    true
}

pub fn render_create(t: &Table) -> String {
    #[allow(non_snake_case)]
    let DB = db();
    let st = |x: &str| if t.stats { format!(" STATISTICS({x})") } else { String::new() };
    let mut cols = vec![
        format!("a {}{}", type_a(t), st("minmax, uniq")), format!("b {}{}", type_b(t), st("minmax, tdigest, countmin")),
        format!("s {}", type_s(t)), format!("d {}{}", type_d(t), st("minmax")),
        format!("f Float64{}", st("minmax, tdigest")), "arr Array(String)".to_string(), format!("n {}{}", type_n(t), st("minmax")),
    ];
    let mut seen: Vec<&Index> = vec![];
    for (i, ix) in t.indexes.iter().enumerate() {
        if valid_index(t, &seen, ix) {
            cols.push(format!("INDEX i{i} {} TYPE {} GRANULARITY {}", ix.target.sql(), ix.kind.sql(), ix.gran));
            seen.push(ix);
        }
    }
    let ob = if t.order_by.is_empty() {
        "tuple()".to_string()
    } else {
        format!("({})", t.order_by.iter().map(|k| k.sql()).collect::<Vec<_>>().join(", "))
    };
    let eng = if t.engine == 1 { "ReplacingMergeTree" } else { "MergeTree" };
    let mut s = format!("CREATE TABLE {DB}.t ({}) ENGINE = {eng}", cols.join(", "));
    if let Some(p) = t.partition.sql() {
        s.push_str(&format!(" PARTITION BY {p}"));
    }
    s.push_str(&format!(" ORDER BY {ob}"));
    if let Some(k) = t.pk_prefix {
        if k >= 1 && k < t.order_by.len() {
            s.push_str(&format!(" PRIMARY KEY ({})", t.order_by[..k].iter().map(|k| k.sql()).collect::<Vec<_>>().join(", ")));
        }
    }
    s.push_str(&format!(
        " SETTINGS index_granularity = {}, allow_nullable_key = 1, allow_suspicious_low_cardinality_types = 1, min_bytes_for_wide_part = {}",
        t.gran,
        if t.wide { "0" } else { "1000000000" }
    ));
    if t.extra & 4 != 0 {
        s.push_str(", index_granularity_bytes = 1024, min_index_granularity_bytes = 100");
    } else if t.gran < 8192 {
        s.push_str(", index_granularity_bytes = 0");
    }
    if t.extra & 1 != 0 {
        s.push_str(", ratio_of_defaults_for_sparse_serialization = 0");
    }
    if t.extra & 2 != 0 {
        s.push_str(", add_minmax_index_for_numeric_columns = 1, add_minmax_index_for_string_columns = 1, add_minmax_index_for_temporal_columns = 1");
    }
    if t.patch {
        s.push_str(", enable_block_number_column = 1, enable_block_offset_column = 1");
    }
    s
}

fn gen_table(g: &mut Source) -> Table {
    let all_keys = [
        KeyExpr::A, KeyExpr::B, KeyExpr::S, KeyExpr::D, KeyExpr::N, KeyExpr::F, KeyExpr::IntDivA3, KeyExpr::NegB, KeyExpr::StartOfMonthD,
        KeyExpr::ToDateD, KeyExpr::LowerS, KeyExpr::ModA4, KeyExpr::HashA, KeyExpr::SubstrS,
    ];
    let nk = *g.weighted(&[(1, 0usize), (4, 1), (5, 2), (4, 3), (1, 4)]);
    let mut order_by: Vec<KeyExpr> = vec![];
    for _ in 0..nk {
        let k = *g.pick(&all_keys);
        if !order_by.contains(&k) {
            order_by.push(k);
        }
    }
    let partition = *g.weighted(&[
        (4, Part::None), (2, Part::ModA3), (3, Part::YyyymmD), (1, Part::IntDivB3), (1, Part::FirstS), (1, Part::NIsNull), (1, Part::TupleMonthB2),
    ]);
    let kinds = [
        IdxKind::Minmax, IdxKind::Set1, IdxKind::Set8, IdxKind::Bloom, IdxKind::Ngram, IdxKind::TokenBf, IdxKind::TextNonAlpha,
        IdxKind::TextNgrams, IdxKind::TextArray, IdxKind::TextSplitString,
    ];
    let ni = g.int(0usize..=4);
    let mut indexes = vec![];
    for _ in 0..ni {
        indexes.push(gen_index(g, &kinds));
    }
    let ts = *g.weighted(&[(4, 0u8), (3, 1), (1, 2), (1, 3)]);
    // Nullable(String) is not allowed in the sorting key without allow_nullable_key: it is set, fine
    Table {
        ta: *g.weighted(&[(4, 0u8), (2, 1), (1, 2)]),
        tb: *g.weighted(&[(3, 0u8), (1, 1), (1, 2)]),
        ts,
        td: *g.weighted(&[(3, 0u8), (1, 1), (2, 2), (1, 3)]),
        tn: *g.weighted(&[(3, 0u8), (1, 1), (1, 2)]),
        pk_prefix: if order_by.len() > 1 && g.bool_with(0.2) { Some(1) } else { None },
        order_by,
        partition,
        indexes,
        gran: *g.weighted(&[(3, 2u32), (3, 3), (2, 4), (1, 8), (1, 8192)]),
        wide: g.bool(),
        patch: g.bool_with(0.25),
        engine: *g.weighted(&[(3, 0u8), (1, 1)]),
        stats: g.bool_with(0.35),
        extra: g.int(0u8..=15) & g.int(0u8..=15),
    }
}

fn gen_index(g: &mut Source, kinds: &[IdxKind]) -> Index {
    let kind = *g.pick(kinds);
    let target = *g.pick(kind.targets());
    Index { kind, target, gran: *g.weighted(&[(4, 1u8), (2, 2), (1, 3)]) }
}

// ---------------------------------------------------------------- data operations

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Op {
    /// INSERT ... SELECT FROM numbers(n); mode: 0 hashed, 1 sorted by number, 2 low cardinality; small_blocks: many parts
    Insert { n: u32, seed: u32, mode: u8, small_blocks: bool },
    Optimize { fin: bool },
    /// lightweight DELETE FROM
    Delete(Pred),
    /// ALTER TABLE DELETE (mutation)
    AlterDelete(Pred),
    /// ALTER TABLE UPDATE col = expr (mutation); col index into UPDATABLE
    AlterUpdate(u8, Pred),
    /// lightweight UPDATE (patch parts)
    LwUpdate(u8, Pred),
    AddIndex(Index, bool),
}

const UPDATABLE: [(char, &str); 6] = [
    ('b', "b = b + 1"), ('f', "f = f * 2 + 1"), ('n', "n = NULL"), ('r', "arr = arrayPushBack(arr, 'z')"), ('s', "s = concat(s, 'x')"), ('a', "a = a + 1"),
];

fn data_exprs(t: &Table, seed: u32, mode: u8) -> Vec<String> {
    let h = |i: u32| format!("cityHash64(number, {seed}, {i})");
    let a = match mode {
        0 => format!("toInt64({} % 20) - 10", h(1)),
        1 => "toInt64(intDiv(number, 3)) - 5".to_string(),
        _ => format!("toInt64({} % 3)", h(1)),
    };
    let b = match mode {
        0 => format!("{} % 7", h(2)),
        1 => "number % 5".to_string(),
        _ => format!("{} % 2", h(2)),
    };
    let sp = "['', 'a', 'ab', 'abc', 'b', 'ba', 'hello world', 'foo_bar', 'x%y', 'Ab', 'hello', 'HELLO there', 'aaa']";
    let s = match mode {
        0 => format!("{sp}[1 + {} % 13]", h(3)),
        1 => format!("{sp}[1 + intDiv(number, 4) % 13]"),
        _ => format!("['a', 'hello world'][1 + {} % 2]", h(3)),
    };
    let days = match mode {
        0 => format!("{} % 400", h(4)),
        1 => "intDiv(number, 2) % 500".to_string(),
        _ => format!("{} % 3 * 31", h(4)),
    };
    let d = match t.td {
        0 => format!("toDate('2024-01-01') + {days}"),
        1 => format!("toDate32('2024-01-01') + {days}"),
        2 => format!("toDateTime('2024-01-01 00:00:00', 'UTC') + ({days}) * 86400 + {} % 86400", h(9)),
        _ => format!("toDateTime64('2024-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond((({days}) * 86400 + {} % 86400) * 1000 + {} % 1000)", h(9), h(10)),
    };
    let f = format!("multiIf({0} % 25 = 0, nan, {0} % 40 = 1, -0., {0} % 50 = 2, inf, (toInt64({0} % 21) - 10) / 4)", h(5));
    let arr = format!("arraySlice(['a', 'b', 'ab', 'hello', '', ' x'], 1 + {} % 5, {} % 4)", h(6), h(7));
    let nulls = if mode == 2 { 2 } else { 4 };
    let n = format!("if({0} % {nulls} = 0, NULL, toInt64({0} % 10) - 3)", h(8));
    let cast = |e: String, ty: &str| format!("CAST({e} AS {ty})");
    let s_ty = type_s(t);
    vec![
        cast(a, type_a(t)), cast(b, type_b(t)), cast(s, s_ty), cast(d, type_d(t)), f, arr,
        // Nullable(UInt8) from negative values: wrap, like INSERT does
        if t.tn == 2 { format!("CAST(if({0} % {nulls} = 0, NULL, toUInt8(toInt64({0} % 10) + 250)) AS Nullable(UInt8))", h(8)) } else { cast(n, type_n(t)) },
    ]
}

/// statements of an operation; `stop` says whether to bracket them with START/STOP MERGES
pub fn render_op(t: &Table, op: &Op, nidx: &mut usize, added: &mut Vec<Index>) -> Vec<String> {
    #[allow(non_snake_case)]
    let DB = db();
    let tn = format!("{DB}.t");
    let merges = |v: Vec<String>| {
        let mut o = vec![format!("SYSTEM START MERGES {tn}")];
        o.extend(v);
        o.push(format!("SYSTEM STOP MERGES {tn}"));
        o
    };
    match op {
        Op::Insert { n, seed, mode, small_blocks } => {
            let e = data_exprs(t, *seed, *mode);
            // 70000 rows (> max_block_size) only with granules of >= 8 rows: tiny granules make it too slow
            let n = if *n > 3000 && t.gran < 8 { 3000 } else { *n };
            let mut s = format!("INSERT INTO {tn} SELECT {} FROM numbers({n}) SETTINGS max_partitions_per_insert_block = 0", e.join(", "));
            if *small_blocks {
                s.push_str(", max_block_size = 7, max_insert_block_size = 7, min_insert_block_size_rows = 0, min_insert_block_size_bytes = 0");
            }
            vec![s]
        }
        Op::Optimize { fin } => merges(vec![format!("OPTIMIZE TABLE {tn}{}", if *fin { " FINAL" } else { "" })]),
        Op::Delete(p) => {
            let mode = if t.patch && t.extra & 8 != 0 { ", lightweight_delete_mode = 'lightweight_update_force'" } else { "" };
            merges(vec![format!("DELETE FROM {tn} WHERE ({}) AND b % 2 = 0 SETTINGS lightweight_deletes_sync = 2{mode}", p.sql(t))])
        }
        Op::AlterDelete(p) => merges(vec![format!("ALTER TABLE {tn} DELETE WHERE ({}) AND b % 2 = 1 SETTINGS mutations_sync = 2", p.sql(t))]),
        Op::AlterUpdate(c, p) | Op::LwUpdate(c, p) => {
            let mut keys = key_cols(t);
            if t.ts == 2 {
                keys.push('s'); // FixedString(11): concat overflows
            }
            // the first updatable column (from c on) that is not part of a key
            let Some((_, set)) = (0..UPDATABLE.len()).map(|i| UPDATABLE[(*c as usize + i) % UPDATABLE.len()]).find(|(col, _)| !keys.contains(col))
            else {
                return vec![];
            };
            if matches!(op, Op::LwUpdate(..)) {
                if !t.patch {
                    return vec![];
                }
                vec![format!("UPDATE {tn} SET {set} WHERE {} SETTINGS allow_experimental_lightweight_update = 1", p.sql(t))]
            } else {
                merges(vec![format!("ALTER TABLE {tn} UPDATE {set} WHERE {} SETTINGS mutations_sync = 2", p.sql(t))])
            }
        }
        Op::AddIndex(ix, mat) => {
            let existing: Vec<&Index> = t.indexes.iter().chain(added.iter()).collect();
            if !valid_index(t, &existing, ix) {
                return vec![];
            }
            added.push(ix.clone());
            let i = *nidx;
            *nidx += 1;
            let mut v = vec![format!("ALTER TABLE {tn} ADD INDEX i{i} {} TYPE {} GRANULARITY {}", ix.target.sql(), ix.kind.sql(), ix.gran)];
            if *mat {
                v = merges({
                    v.push(format!("ALTER TABLE {tn} MATERIALIZE INDEX i{i} SETTINGS mutations_sync = 2"));
                    v
                });
            }
            v
        }
    }
}

fn gen_op(g: &mut Source, first: bool) -> Op {
    let w: &[(u32, u8)] = if first { &[(12, 0), (2, 1), (2, 2), (1, 3), (1, 4), (2, 5), (1, 6)] } else { &[(4, 0), (2, 1), (2, 2), (1, 3), (1, 4), (2, 5), (1, 6)] };
    match *g.weighted(w) {
        0 => Op::Insert {
            n: *g.weighted(&[(1, 1u32), (3, 5), (5, 20), (5, 60), (3, 200), (1, 1000), (1, 70000)]),
            seed: g.int(0u32..=999),
            mode: *g.weighted(&[(3, 0u8), (2, 1), (1, 2)]),
            small_blocks: g.bool_with(0.15),
        },
        1 => Op::Optimize { fin: g.bool() },
        2 => Op::Delete(gen_pred(g, 1)),
        3 => Op::AlterDelete(gen_pred(g, 1)),
        4 => Op::AlterUpdate(g.int(0u8..=5), gen_pred(g, 1)),
        5 => Op::LwUpdate(g.int(0u8..=5), gen_pred(g, 1)),
        _ => {
            let kinds = [
                IdxKind::Minmax, IdxKind::Set8, IdxKind::Bloom, IdxKind::Ngram, IdxKind::TokenBf, IdxKind::TextNonAlpha, IdxKind::TextArray,
            ];
            Op::AddIndex(gen_index(g, &kinds), g.bool())
        }
    }
}

// ---------------------------------------------------------------- predicates

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Pred {
    Const(u8),
    Leaf(Leaf),
    Not(Box<Pred>),
    And(Vec<Pred>),
    Or(Vec<Pred>),
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum IntBase { A, B, N, LenS, YyyymmD, YearD, DayOfMonthD, RelDayD, LenArr }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum Wrap { Neg, IntDiv(i8), Plus(i8), Mul(i16), Mod(i8), Abs, ToUInt8, ToInt16, ToUInt32, ToFloat, ToDecimal, ToInt8 }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct IntTerm { pub base: IntBase, pub wraps: Vec<Wrap> }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum DateWrap { None, ToDate, StartOfMonth, Monday, StartOfYear, AddDays(i8), ToDate32 }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum StrTerm { S, Lower, Upper, Substr12, Concat, ToStringA, ToStringD, Reverse, ToStringN }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum CmpOp { Eq, Ne, Lt, Le, Gt, Ge }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Leaf {
    IntCmp(IntTerm, CmpOp, i64),
    IntBetween(IntTerm, i64, i64, bool),
    IntIn(IntTerm, Vec<i64>, bool),
    IntInSub(IntTerm, u8, i8, i8, bool),
    TupleIn(Vec<(i64, i64)>, bool),
    /// x IN (NULL, c...) for x in a, n: semantics depend on transform_null_in
    NullIn(u8, Vec<i8>, bool),
    /// x IN (SELECT x FROM t WHERE b = c): a set from the table itself (use_index_for_in_with_subqueries)
    InSelf(u8, i8, bool),
    /// a search function over an expression that has a text index: (target, function, needle, negate)
    Text(IdxTarget, u8, u8, bool),
    DateCmp(DateWrap, CmpOp, i16, u8),
    StrCmp(StrTerm, CmpOp, u8),
    StrIn(StrTerm, Vec<u8>, bool),
    Like(StrTerm, u8, bool, bool),
    Starts(StrTerm, u8, bool),
    Token(u8, Vec<u8>, bool),
    Arr(u8, Vec<u8>),
    ArrLen(CmpOp, i8),
    Null(u8, CmpOp, i8),
    FloatCmp(CmpOp, i8),
    FloatFn(u8),
    ColCmp(u8, CmpOp),
    Virtual(u8, CmpOp, i8),
    /// comparison of a sorting key expression of the table, as written in ORDER BY
    KeyCmp(KeyExpr, CmpOp, i16),
    KeyIn(KeyExpr, Vec<i16>, bool),
}

fn key_const(t: &Table, k: KeyExpr, v: i16) -> String {
    let int = |v: i16| if v >= 1000 { EDGES[(v - 1000) as usize % EDGES.len()].to_string() } else { v.to_string() };
    match k {
        KeyExpr::A | KeyExpr::B | KeyExpr::N | KeyExpr::IntDivA3 | KeyExpr::NegB | KeyExpr::ModA4 => int(v),
        KeyExpr::F => format!("{}", v as f64 / 4.0),
        KeyExpr::S | KeyExpr::LowerS | KeyExpr::SubstrS => chdriver::lit(STRS[v.rem_euclid(STRS.len() as i16) as usize]),
        KeyExpr::D | KeyExpr::ToDateD => chdriver::lit(&date_lit(v)),
        KeyExpr::StartOfMonthD => {
            let (y, m, _) = days_to_ymd(19723 + v as i64);
            chdriver::lit(&format!("{y:04}-{m:02}-01"))
        }
        KeyExpr::HashA => format!("cityHash64(CAST({} AS {}))", int(v), type_a(t)),
    }
}

fn gen_key_val(g: &mut Source, k: KeyExpr) -> i16 {
    match k {
        KeyExpr::D | KeyExpr::ToDateD | KeyExpr::StartOfMonthD => {
            if g.bool() { *g.pick(&[0i16, 1, 30, 31, 59, 60, 100, 365, 366, 399, 400, -1]) } else { g.int(-5i16..=405) }
        }
        KeyExpr::S | KeyExpr::LowerS | KeyExpr::SubstrS => g.int(0i16..=15),
        _ => {
            if g.bool_with(0.15) { 1000 + g.int(0i16..=15) } else { g.int(-12i16..=12) }
        }
    }
}

const STRS: [&str; 16] = ["", "a", "ab", "abc", "b", "ba", "hello", "hello world", "foo_bar", "x%y", "Ab", "z", "HELLO there", "aaa", "foo", "world"];
const PATS: [&str; 15] = ["a%", "%a", "%a%", "ab", "_b%", "hello%", "%world", "x\\\\%y", "%", "", "A%", "%o_b%", "h%o w%", "%\\\\_%", "%ll%"];
const TOKS: [&str; 9] = ["hello", "world", "foo", "bar", "a", "ab", "there", "HELLO", "x"];
const AVALS: [&str; 7] = ["a", "b", "ab", "hello", "", " x", "z"];
const EDGES: [i64; 16] = [127, 128, 255, 256, -128, -129, 32767, 32768, 65535, 65536, 65531, -32768, 2147483647, -2147483648, 4294967295, 4294967296];

impl CmpOp {
    fn sql(self) -> &'static str {
        match self { CmpOp::Eq => "=", CmpOp::Ne => "!=", CmpOp::Lt => "<", CmpOp::Le => "<=", CmpOp::Gt => ">", CmpOp::Ge => ">=" }
    }
}

fn gen_cmp(g: &mut Source) -> CmpOp {
    *g.weighted(&[(3, CmpOp::Eq), (1, CmpOp::Ne), (2, CmpOp::Lt), (2, CmpOp::Le), (2, CmpOp::Gt), (2, CmpOp::Ge)])
}

impl IntTerm {
    fn sql(&self, t: &Table) -> String {
        let mut s = match self.base {
            IntBase::A => "a".into(),
            IntBase::B => "b".into(),
            IntBase::N => "n".into(),
            IntBase::LenS => "length(s)".into(),
            IntBase::YyyymmD => "toYYYYMM(d)".into(),
            IntBase::YearD => "toYear(d)".into(),
            IntBase::DayOfMonthD => "toDayOfMonth(d)".into(),
            IntBase::RelDayD => "toRelativeDayNum(d)".into(),
            IntBase::LenArr => "length(arr)".into(),
        };
        let _ = t;
        for w in &self.wraps {
            s = match w {
                Wrap::Neg => format!("negate({s})"),
                Wrap::IntDiv(k) => format!("intDiv({s}, {k})"),
                Wrap::Plus(k) => format!("({s} + {k})"),
                Wrap::Mul(k) => format!("({s} * {k})"),
                Wrap::Mod(k) => format!("({s} % {k})"),
                Wrap::Abs => format!("abs({s})"),
                Wrap::ToUInt8 => format!("toUInt8({s})"),
                Wrap::ToInt16 => format!("toInt16({s})"),
                Wrap::ToUInt32 => format!("toUInt32({s})"),
                Wrap::ToFloat => format!("toFloat64({s})"),
                Wrap::ToDecimal => format!("toDecimal64({s}, 2)"),
                Wrap::ToInt8 => format!("toInt8({s})"),
            };
        }
        s
    }
}

fn gen_int_term(g: &mut Source) -> IntTerm {
    let base = *g.weighted(&[
        (6, IntBase::A), (4, IntBase::B), (3, IntBase::N), (1, IntBase::LenS), (2, IntBase::YyyymmD), (1, IntBase::YearD), (1, IntBase::DayOfMonthD),
        (1, IntBase::RelDayD), (1, IntBase::LenArr),
    ]);
    let nw = *g.weighted(&[(5, 0usize), (4, 1), (1, 2)]);
    let mut wraps = vec![];
    for _ in 0..nw {
        wraps.push(match g.int(0u8..=11) {
            0 => Wrap::Neg,
            1 => Wrap::IntDiv(*g.pick(&[2i8, 3, 7, -2])),
            2 => Wrap::Plus(*g.pick(&[1i8, -1, 5, 100, -100])),
            3 => Wrap::Mul(*g.pick(&[2i16, -3, 1000])),
            4 => Wrap::Mod(*g.pick(&[2i8, 3, 5])),
            5 => Wrap::Abs,
            6 => Wrap::ToUInt8,
            7 => Wrap::ToInt16,
            8 => Wrap::ToUInt32,
            9 => Wrap::ToFloat,
            10 => Wrap::ToDecimal,
            _ => Wrap::ToInt8,
        });
    }
    IntTerm { base, wraps }
}

fn int_const(g: &mut Source, base: IntBase) -> i64 {
    match g.int(0u8..=9) {
        0..=4 => match base {
            IntBase::YyyymmD => *g.pick(&[202312i64, 202401, 202402, 202403, 202406, 202412, 202501, 202502]),
            IntBase::YearD => g.int(2023i64..=2025),
            IntBase::DayOfMonthD => *g.pick(&[1i64, 2, 15, 28, 29, 30, 31]),
            IntBase::RelDayD => 19723 + *g.pick(&[-1i64, 0, 1, 30, 31, 60, 200, 399, 400]),
            _ => g.int(-12i64..=12),
        },
        5..=7 => g.int(-12i64..=12),
        _ => *g.pick(&EDGES),
    }
}

pub fn days_to_ymd(days: i64) -> (i64, u32, u32) {
    // days since 1970-01-01 -> civil date (Howard Hinnant)
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let m = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    (if m <= 2 { y + 1 } else { y }, m, d)
}

fn date_lit(k: i16) -> String {
    let (y, m, d) = days_to_ymd(19723 + k as i64);
    format!("{y:04}-{m:02}-{d:02}")
}

const STR_BASE: [StrTerm; 9] = [StrTerm::S, StrTerm::Lower, StrTerm::Upper, StrTerm::Substr12, StrTerm::Concat, StrTerm::ToStringA, StrTerm::ToStringD, StrTerm::Reverse, StrTerm::ToStringN];

impl StrTerm {
    fn sql(self) -> &'static str {
        match self {
            StrTerm::S => "s", StrTerm::Lower => "lower(s)", StrTerm::Upper => "upper(s)", StrTerm::Substr12 => "substring(s, 1, 2)",
            StrTerm::Concat => "concat(s, '_')", StrTerm::ToStringA => "toString(a)", StrTerm::ToStringD => "toString(d)",
            StrTerm::Reverse => "reverse(s)", StrTerm::ToStringN => "toString(n)",
        }
    }
}

fn gen_str_term(g: &mut Source) -> StrTerm {
    *g.weighted(&[
        (10, StrTerm::S), (3, StrTerm::Lower), (1, StrTerm::Upper), (2, StrTerm::Substr12), (1, StrTerm::Concat), (1, StrTerm::ToStringA),
        (1, StrTerm::ToStringD), (1, StrTerm::Reverse), (1, StrTerm::ToStringN),
    ])
}

fn str_const(g: &mut Source, t: StrTerm) -> u8 {
    // numbers/dates as strings for toString terms
    let _ = t;
    g.int(0u8..=(STRS.len() as u8 - 1))
}

fn str_lit(t: StrTerm, v: u8) -> String {
    match t {
        StrTerm::ToStringA | StrTerm::ToStringN => chdriver::lit(&format!("{}", v as i64 - 5)),
        StrTerm::ToStringD => chdriver::lit(&date_lit(v as i16 * 7)),
        _ => chdriver::lit(STRS[v as usize % STRS.len()]),
    }
}

fn arr_lit(v: &[u8]) -> String {
    format!("[{}]", v.iter().map(|i| chdriver::lit(AVALS[*i as usize % AVALS.len()])).collect::<Vec<_>>().join(", "))
}

impl Leaf {
    pub fn kind(&self) -> &'static str {
        match self {
            Leaf::IntCmp(..) => "int_cmp", Leaf::IntBetween(..) => "int_between", Leaf::IntIn(..) => "int_in", Leaf::IntInSub(..) => "int_in_sub",
            Leaf::TupleIn(..) => "tuple_in", Leaf::NullIn(..) => "null_in", Leaf::InSelf(..) => "in_self", Leaf::Text(..) => "text", Leaf::DateCmp(..) => "date_cmp", Leaf::StrCmp(..) => "str_cmp", Leaf::StrIn(..) => "str_in",
            Leaf::Like(..) => "like", Leaf::Starts(..) => "starts_ends", Leaf::Token(..) => "token", Leaf::Arr(..) => "arr", Leaf::ArrLen(..) => "arr_len",
            Leaf::Null(..) => "null", Leaf::FloatCmp(..) => "float_cmp", Leaf::FloatFn(..) => "float_fn", Leaf::ColCmp(..) => "col_cmp",
            Leaf::Virtual(..) => "virtual", Leaf::KeyCmp(..) => "key_cmp", Leaf::KeyIn(..) => "key_in",
        }
    }

    fn sql(&self, t: &Table) -> String {
        #[allow(non_snake_case)]
        let DB = db();
        match self {
            Leaf::IntCmp(x, op, c) => format!("{} {} {c}", x.sql(t), op.sql()),
            Leaf::IntBetween(x, lo, hi, neg) => format!("{} {}BETWEEN {lo} AND {hi}", x.sql(t), if *neg { "NOT " } else { "" }),
            Leaf::IntIn(x, cs, neg) => format!(
                "{} {}IN ({})",
                x.sql(t),
                if *neg { "NOT " } else { "" },
                cs.iter().map(|c| c.to_string()).collect::<Vec<_>>().join(", ")
            ),
            Leaf::IntInSub(x, n, mul, off, neg) => format!(
                "{} {}IN (SELECT toInt64(number) * {mul} + {off} FROM numbers({n}))",
                x.sql(t),
                if *neg { "NOT " } else { "" }
            ),
            Leaf::TupleIn(v, neg) => format!(
                "(a, b) {}IN ({})",
                if *neg { "NOT " } else { "" },
                v.iter().map(|(x, y)| format!("({x}, {y})")).collect::<Vec<_>>().join(", ")
            ),
            Leaf::NullIn(col, cs, neg) => format!(
                "{} {}IN (NULL{})",
                if col % 2 == 0 { "n" } else { "a" },
                if *neg { "NOT " } else { "" },
                cs.iter().map(|c| format!(", {c}")).collect::<String>()
            ),
            Leaf::Text(target, f, nd, neg) => {
                let x = target.sql();
                let tok = TOKS[*nd as usize % TOKS.len()];
                let tok2 = TOKS[(*nd as usize + 3) % TOKS.len()];
                let st = STRS[*nd as usize % STRS.len()];
                let e = if *target == IdxTarget::Arr {
                    match f % 6 {
                        0 => format!("has(arr, {})", chdriver::lit(AVALS[*nd as usize % AVALS.len()])),
                        1 => format!("hasAnyTokens(arr, [{}, {}])", chdriver::lit(tok), chdriver::lit(tok2)),
                        2 => format!("hasAllTokens(arr, [{}, {}])", chdriver::lit(tok), chdriver::lit(tok2)),
                        3 => format!("hasToken(arrayStringConcat(arr, ' '), {})", chdriver::lit(tok)),
                        4 => format!("hasAny(arr, [{}, {}])", chdriver::lit(AVALS[*nd as usize % AVALS.len()]), chdriver::lit(tok)),
                        _ => format!("hasAnyTokens(arr, {})", chdriver::lit(&format!("{tok} {tok2}"))),
                    }
                } else {
                    match f % 14 {
                        0 => format!("hasToken({x}, {})", chdriver::lit(tok)),
                        1 => format!("hasAnyTokens({x}, [{}, {}])", chdriver::lit(tok), chdriver::lit(tok2)),
                        2 => format!("hasAllTokens({x}, [{}, {}])", chdriver::lit(tok), chdriver::lit(tok2)),
                        3 => format!("hasAnyTokens({x}, {})", chdriver::lit(&format!("{tok} {tok2}"))),
                        4 => format!("hasAllTokens({x}, {})", chdriver::lit(st)),
                        5 => format!("hasPhrase({x}, {})", chdriver::lit(st)),
                        6 => format!("{x} LIKE {}", chdriver::lit(&format!("%{tok}%"))),
                        7 => format!("{x} = {}", chdriver::lit(st)),
                        8 => format!("startsWith({x}, {})", chdriver::lit(st)),
                        9 => format!("endsWith({x}, {})", chdriver::lit(st)),
                        10 => format!("{x} IN ({}, {})", chdriver::lit(st), chdriver::lit(tok)),
                        11 => format!("{x} LIKE {}", chdriver::lit(&format!("{tok}%"))),
                        12 => format!("hasTokenCaseInsensitive({x}, {})", chdriver::lit(tok)),
                        _ => format!("match({x}, {})", chdriver::lit(&format!("^{tok}"))),
                    }
                };
                if *neg { format!("NOT {e}") } else { e }
            }
            Leaf::InSelf(col, c, neg) => {
                let x = ["a", "s", "d", "n", "(a, s)"][*col as usize % 5];
                format!("{x} {}IN (SELECT {x} FROM {DB}.t WHERE b = {c})", if *neg { "NOT " } else { "" })
            }
            Leaf::DateCmp(w, op, k, form) => {
                let term = match w {
                    DateWrap::None => "d".to_string(),
                    DateWrap::ToDate => "toDate(d)".into(),
                    DateWrap::StartOfMonth => "toStartOfMonth(d)".into(),
                    DateWrap::Monday => "toMonday(d)".into(),
                    DateWrap::StartOfYear => "toStartOfYear(d)".into(),
                    DateWrap::AddDays(x) => format!("addDays(d, {x})"),
                    DateWrap::ToDate32 => "toDate32(d)".into(),
                };
                let c = match form {
                    0 => format!("toDate('2024-01-01') + {k}"),
                    1 => chdriver::lit(&date_lit(*k)),
                    2 if *w == DateWrap::None && t.td >= 2 => chdriver::lit(&format!("{} 12:00:00", date_lit(*k))),
                    // DateTime literal in the session time zone
                    4 => format!("toDateTime('{} 05:00:00')", date_lit(*k)),
                    _ => format!("toDateTime('{} 00:00:00', 'UTC') + {}", date_lit(*k), (*k as i64).rem_euclid(24) * 3600),
                };
                format!("{term} {} {c}", op.sql())
            }
            Leaf::StrCmp(x, op, v) => format!("{} {} {}", x.sql(), op.sql(), str_lit(*x, *v)),
            Leaf::StrIn(x, vs, neg) => format!(
                "{} {}IN ({})",
                x.sql(),
                if *neg { "NOT " } else { "" },
                vs.iter().map(|v| str_lit(*x, *v)).collect::<Vec<_>>().join(", ")
            ),
            Leaf::Like(x, p, neg, ilike) => format!(
                "{} {}{} '{}'",
                x.sql(),
                if *neg { "NOT " } else { "" },
                if *ilike { "ILIKE" } else { "LIKE" },
                PATS[*p as usize % PATS.len()]
            ),
            Leaf::Starts(x, v, ends) => format!("{}({}, {})", if *ends { "endsWith" } else { "startsWith" }, x.sql(), str_lit(StrTerm::S, *v)),
            Leaf::Token(kind, toks, lower) => {
                let col = if *lower { "lower(s)" } else { "s" };
                let tl = |i: &u8| chdriver::lit(TOKS[*i as usize % TOKS.len()]);
                match kind % 4 {
                    0 => format!("hasToken({col}, {})", tl(&toks[0])),
                    1 => format!("hasAnyTokens({col}, [{}])", toks.iter().map(tl).collect::<Vec<_>>().join(", ")),
                    2 => format!("hasAllTokens({col}, [{}])", toks.iter().map(tl).collect::<Vec<_>>().join(", ")),
                    _ => format!("hasTokenOrNull({col}, {})", tl(&toks[0])),
                }
            }
            Leaf::Arr(kind, vs) => {
                let one = chdriver::lit(AVALS[vs[0] as usize % AVALS.len()]);
                match kind % 9 {
                    0 => format!("has(arr, {one})"),
                    1 => format!("hasAny(arr, {})", arr_lit(vs)),
                    2 => format!("hasAll(arr, {})", arr_lit(vs)),
                    3 => "empty(arr)".into(),
                    4 => "notEmpty(arr)".into(),
                    5 => "has(arr, s)".into(),
                    6 => format!("arr = {}", arr_lit(vs)),
                    7 => format!("arrayExists(x -> startsWith(x, {one}), arr)"),
                    _ => format!("arr[1] = {one}"),
                }
            }
            Leaf::ArrLen(op, k) => format!("length(arr) {} {k}", op.sql()),
            Leaf::Null(kind, op, c) => match kind % 6 {
                0 => "n IS NULL".into(),
                1 => "n IS NOT NULL".into(),
                2 => format!("coalesce(n, {c}) {} 0", op.sql()),
                3 => format!("ifNull(n, 0) {} {c}", op.sql()),
                4 => format!("n {} {c}", op.sql()),
                _ => "s IS NULL".into(),
            },
            Leaf::FloatCmp(op, c) => {
                let c = match c {
                    100 => "nan".to_string(),
                    101 => "inf".into(),
                    102 => "-inf".into(),
                    c => format!("{}", *c as f64 / 4.0),
                };
                format!("f {} {c}", op.sql())
            }
            Leaf::FloatFn(k) => match k % 4 {
                0 => "isNaN(f)".into(),
                1 => "isFinite(f)".into(),
                2 => "isInfinite(f)".into(),
                _ => "f = f".into(),
            },
            Leaf::ColCmp(k, op) => match k % 4 {
                0 => format!("a {} b", op.sql()),
                1 => format!("a {} n", op.sql()),
                2 => format!("toDayOfMonth(d) {} b", op.sql()),
                _ => format!("length(s) {} length(arr)", op.sql()),
            },
            Leaf::Virtual(k, op, c) => match k % 4 {
                0 => format!("_part_offset {} {}", op.sql(), c.unsigned_abs()),
                1 => format!("_partition_id {} (SELECT min(_partition_id) FROM {DB}.t)", op.sql()),
                2 => format!("_part {} (SELECT min(_part) FROM {DB}.t)", op.sql()),
                _ => format!("_part_offset % 3 {} {}", op.sql(), c.unsigned_abs() % 3),
            },
            Leaf::KeyCmp(k, op, v) => format!("{} {} {}", k.sql(), op.sql(), key_const(t, *k, *v)),
            Leaf::KeyIn(k, vs, neg) => format!(
                "{} {}IN ({})",
                k.sql(),
                if *neg { "NOT " } else { "" },
                vs.iter().map(|v| key_const(t, *k, *v)).collect::<Vec<_>>().join(", ")
            ),
        }
    }
}

fn gen_leaf(g: &mut Source) -> Leaf {
    match *g.weighted(&[
        (10, 0u8), (2, 1), (3, 2), (2, 3), (1, 4), (5, 5), (4, 6), (2, 7), (4, 8), (2, 9), (3, 10), (3, 11), (1, 12), (3, 13), (2, 14), (1, 15),
        (1, 16), (2, 17), (2, 18), (2, 19),
    ]) {
        0 => {
            let x = gen_int_term(g);
            let c = int_const(g, x.base);
            Leaf::IntCmp(x, gen_cmp(g), c)
        }
        1 => {
            let x = gen_int_term(g);
            let lo = int_const(g, x.base);
            let hi = if g.bool() { lo + g.int(0i64..=6) } else { int_const(g, x.base) };
            Leaf::IntBetween(x, lo, hi, g.bool_with(0.3))
        }
        2 => {
            let x = gen_int_term(g);
            let k = g.int(1usize..=4);
            let cs = (0..k).map(|_| int_const(g, x.base)).collect();
            Leaf::IntIn(x, cs, g.bool_with(0.3))
        }
        3 => Leaf::IntInSub(gen_int_term(g), *g.pick(&[0u8, 1, 3, 10]), *g.pick(&[1i8, -1, 2, 3]), *g.pick(&[0i8, -5, 2]), g.bool_with(0.3)),
        4 => {
            let k = g.int(1usize..=3);
            Leaf::TupleIn((0..k).map(|_| (g.int(-10i64..=10), g.int(0i64..=7))).collect(), g.bool_with(0.3))
        }
        5 => {
            let w = *g.weighted(&[
                (4, DateWrap::None), (2, DateWrap::ToDate), (2, DateWrap::StartOfMonth), (1, DateWrap::Monday), (1, DateWrap::StartOfYear),
                (1, DateWrap::AddDays(0)), (1, DateWrap::ToDate32),
            ]);
            let w = if let DateWrap::AddDays(_) = w { DateWrap::AddDays(*g.pick(&[1i8, -1, 31])) } else { w };
            let k = if g.bool_with(0.6) { *g.pick(&[0i16, 1, 30, 31, 59, 60, 61, 100, 365, 366, 399, 400, -1, -365]) } else { g.int(-10i16..=420) };
            Leaf::DateCmp(w, gen_cmp(g), k, g.int(0u8..=4))
        }
        6 => {
            let x = gen_str_term(g);
            Leaf::StrCmp(x, gen_cmp(g), str_const(g, x))
        }
        7 => {
            let x = gen_str_term(g);
            let k = g.int(1usize..=4);
            Leaf::StrIn(x, (0..k).map(|_| str_const(g, x)).collect(), g.bool_with(0.3))
        }
        8 => Leaf::Like(*g.weighted(&[(6, StrTerm::S), (2, StrTerm::Lower), (1, StrTerm::ToStringA), (1, StrTerm::Concat)]), g.int(0u8..=(PATS.len() as u8 - 1)), g.bool_with(0.25), g.bool_with(0.2)),
        9 => Leaf::Starts(*g.weighted(&[(6, StrTerm::S), (2, StrTerm::Lower), (1, StrTerm::Upper)]), g.int(0u8..=15), g.bool_with(0.3)),
        10 => {
            let k = g.int(1usize..=3);
            Leaf::Token(g.int(0u8..=3), (0..k).map(|_| g.int(0u8..=8)).collect(), g.bool_with(0.3))
        }
        11 => {
            let k = g.int(1usize..=3);
            Leaf::Arr(g.int(0u8..=8), (0..k).map(|_| g.int(0u8..=6)).collect())
        }
        12 => Leaf::ArrLen(gen_cmp(g), g.int(0i8..=4)),
        13 => Leaf::Null(g.int(0u8..=5), gen_cmp(g), g.int(-4i8..=7)),
        14 => Leaf::FloatCmp(gen_cmp(g), if g.bool_with(0.15) { g.int(100i8..=102) } else { g.int(-12i8..=12) }),
        15 => Leaf::FloatFn(g.int(0u8..=3)),
        16 => Leaf::ColCmp(g.int(0u8..=3), gen_cmp(g)),
        19 => Leaf::InSelf(g.int(0u8..=4), g.int(0i8..=6), g.bool_with(0.3)),
        18 => {
            let k = g.int(0usize..=2);
            Leaf::NullIn(g.int(0u8..=1), (0..k).map(|_| g.int(-4i8..=7)).collect(), g.bool_with(0.4))
        }
        _ => Leaf::Virtual(g.int(0u8..=3), gen_cmp(g), g.int(0i8..=20)),
    }
}

pub fn gen_pred(g: &mut Source, depth: u32) -> Pred {
    gen_pred_k(g, depth, &Hints::default())
}

/// `keys`: sorting/partition key expressions of the table; leaves on them are preferred (pruning)
/// what the table offers for pruning: sorting key expressions and text-indexed expressions
#[derive(Default)]
pub struct Hints {
    pub keys: Vec<KeyExpr>,
    pub texts: Vec<IdxTarget>,
}

pub fn gen_pred_k(g: &mut Source, depth: u32, h: &Hints) -> Pred {
    let keys = &h.keys;
    let leaf = |g: &mut Source| {
        if !h.texts.is_empty() && g.bool_with(0.3) {
            Leaf::Text(*g.pick(&h.texts), g.int(0u8..=15), g.int(0u8..=15), g.bool_with(0.2))
        } else if !keys.is_empty() && g.bool_with(0.4) {
            let k = *g.pick(keys);
            if g.bool_with(0.75) {
                Leaf::KeyCmp(k, gen_cmp(g), gen_key_val(g, k))
            } else {
                let n = g.int(1usize..=3);
                Leaf::KeyIn(k, (0..n).map(|_| gen_key_val(g, k)).collect(), g.bool_with(0.3))
            }
        } else {
            gen_leaf(g)
        }
    };
    if depth == 0 {
        return Pred::Leaf(leaf(g));
    }
    match *g.weighted(&[(10, 0u8), (3, 1), (3, 2), (2, 3), (1, 4)]) {
        0 => Pred::Leaf(leaf(g)),
        1 => Pred::And((0..g.int(2usize..=3)).map(|_| gen_pred_k(g, depth - 1, h)).collect()),
        2 => Pred::Or((0..g.int(2usize..=3)).map(|_| gen_pred_k(g, depth - 1, h)).collect()),
        3 => Pred::Not(Box::new(gen_pred_k(g, depth - 1, h))),
        _ => Pred::Const(g.int(0u8..=2)),
    }
}

impl Pred {
    pub fn sql(&self, t: &Table) -> String {
        match self {
            Pred::Const(0) => "0".into(),
            Pred::Const(1) => "1".into(),
            Pred::Const(_) => "NULL".into(),
            Pred::Leaf(l) => l.sql(t),
            Pred::Not(p) => format!("NOT ({})", p.sql(t)),
            Pred::And(v) => v.iter().map(|p| format!("({})", p.sql(t))).collect::<Vec<_>>().join(" AND "),
            Pred::Or(v) => v.iter().map(|p| format!("({})", p.sql(t))).collect::<Vec<_>>().join(" OR "),
        }
    }
    pub fn leaves<'a>(&'a self, out: &mut Vec<&'a Leaf>) {
        match self {
            Pred::Leaf(l) => out.push(l),
            Pred::Not(p) => p.leaves(out),
            Pred::And(v) | Pred::Or(v) => v.iter().for_each(|p| p.leaves(out)),
            Pred::Const(_) => {}
        }
    }
}

// ---------------------------------------------------------------- checks and the case

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum From { T, Remote, Merge, Sub, View }

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum Shape { Count, Hash, Limit(u8), GroupBy }

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Check {
    pub pred: Pred,
    /// PREWHERE condition (only for T and Merge)
    pub pre: Option<Pred>,
    pub from: From,
    pub shape: Shape,
    /// run the optimized query twice (the second may use the query condition cache)
    pub twice: bool,
    /// FROM t FINAL (ReplacingMergeTree only; no explicit PREWHERE: it is applied before FINAL by design)
    #[serde(default)]
    pub fin: bool,
    /// run the check again with SECOND[i] changed on both sides
    #[serde(default)]
    pub second: Option<u8>,
}

/// settings that change the semantics of some predicates (NULL in IN, time zone of DateTime literals,
/// analyzer) or the plan; applied to both sides of the second run of a check
pub const SECOND: &[(&str, &str)] = &[
    ("transform_null_in", "1"),
    ("session_timezone", "'Asia/Kolkata'"),
    ("session_timezone", "'America/New_York'"),
    ("enable_analyzer", "0"),
    ("use_skip_indexes", "0"),
    ("max_threads", "1"),
    ("optimize_move_to_prewhere", "0"),
    ("cast_keep_nullable", "1"),
    ("use_query_condition_cache", "0"),
    ("query_plan_direct_read_from_text_index", "0"),
];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Case {
    pub table: Table,
    pub ops1: Vec<Op>,
    pub ops2: Vec<Op>,
    pub checks: Vec<Check>,
    pub settings: Vec<(String, String)>,
}

pub fn from_sql(f: From, tcp: u32) -> String {
    #[allow(non_snake_case)]
    let DB = db();
    match f {
        From::T => format!("{DB}.t"),
        From::Remote => format!("remote('127.0.0.{{1,2}}:{tcp}', {DB}, t)"),
        From::Merge => format!("merge('{DB}', '^t$')"),
        From::Sub => format!("(SELECT * FROM {DB}.t)"),
        From::View => format!("{DB}.v"),
    }
}

const HASH: &str = "sipHash64(a, b, s, d, f, arr, n)";

/// (optimized query, reference query)
pub fn render_check(c: &Check, t: &Table, tcp: u32, settings: &str) -> (String, String) {
    let fin = c.fin && t.engine == 1 && c.from == From::T;
    let from = if fin { format!("{} FINAL", from_sql(c.from, tcp)) } else { from_sql(c.from, tcp) };
    let p = c.pred.sql(t);
    let pre = match (&c.pre, c.from) {
        (Some(q), From::T | From::Merge) if !fin => Some(q.sql(t)),
        _ => None,
    };
    let pre_sql = pre.as_ref().map(|q| format!(" PREWHERE {q}")).unwrap_or_default();
    let cond = match &pre {
        Some(q) => format!("({q}) AND ({p})"),
        None => format!("{p}"),
    };
    match c.shape {
        Shape::Count => (
            format!("SELECT count() FROM {from}{pre_sql} WHERE {p}{settings}"),
            format!("SELECT sum(if({cond}, 1, 0)) FROM {from}{settings}"),
        ),
        Shape::Hash => (
            format!("SELECT count(), sum({HASH}) FROM {from}{pre_sql} WHERE {p}{settings}"),
            format!("SELECT countIf({cond}), sumIf({HASH}, {cond}) FROM {from}{settings}"),
        ),
        Shape::Limit(k) => (
            format!("SELECT count() FROM (SELECT 1 FROM {from}{pre_sql} WHERE {p} LIMIT {k}){settings}"),
            format!("SELECT least(sum(if({cond}, 1, 0)), {k}) FROM {from}{settings}"),
        ),
        Shape::GroupBy => (
            format!("SELECT b % 3 AS g, count() FROM {from}{pre_sql} WHERE {p} GROUP BY g ORDER BY g{settings}"),
            format!("SELECT b % 3 AS g, countIf({cond}) AS c FROM {from} GROUP BY g HAVING c > 0 ORDER BY g{settings}"),
        ),
    }
}

/// per-query settings; both sides get the same, so they do not change the reference semantics
pub const KNOBS: &[(&str, &[&str])] = &[
    ("enable_analyzer", &["0", "1"]),
    ("max_threads", &["1", "2"]),
    ("max_block_size", &["1", "3", "17"]),
    ("optimize_move_to_prewhere", &["0"]),
    ("query_plan_optimize_prewhere", &["0"]),
    ("use_skip_indexes_on_data_read", &["0"]),
    ("use_skip_indexes_for_disjunctions", &["0"]),
    ("use_query_condition_cache", &["0"]),
    ("query_plan_direct_read_from_text_index", &["0"]),
    ("use_lightweight_primary_key_index_analysis", &["0"]),
    ("use_partition_minmax_for_primary_key_pruning", &["0"]),
    ("optimize_trivial_count_query", &["0"]),
    ("optimize_use_implicit_projections", &["0"]),
    ("allow_reorder_prewhere_conditions", &["0"]),
    ("move_all_conditions_to_prewhere", &["0"]),
    ("enable_multiple_prewhere_read_steps", &["0"]),
    ("optimize_extract_common_expressions", &["0"]),
    ("optimize_and_compare_chain", &["0"]),
    ("convert_query_to_cnf", &["1"]),
    ("optimize_or_like_chain", &["0"]),
    ("transform_null_in", &["1"]),
    ("text_index_use_bloom_filter", &["0"]),
    ("query_condition_cache_store_conditions_as_plaintext", &["1"]),
    ("use_skip_indexes", &["0"]),
    ("use_primary_key", &["0"]),
    ("query_plan_optimize_count_from_text_index", &["0"]),
    ("merge_tree_read_split_ranges_into_intersecting_and_non_intersecting_injection_probability", &["0.5"]),
    ("max_streams_to_max_threads_ratio", &["8"]),
    ("optimize_use_projections", &["0"]),
    ("allow_experimental_analyzer", &["1"]),
    ("use_skip_indexes_if_final", &["0"]),
    ("optimize_move_to_prewhere_if_final", &["0"]),
    ("split_parts_ranges_into_intersecting_and_non_intersecting_final", &["0"]),
    ("split_intersecting_parts_ranges_into_layers_final", &["0"]),
];

pub fn gen_case(g: &mut Source) -> Case {
    let table = gen_table(g);
    let n1 = g.int(1usize..=5);
    let mut ops1 = vec![];
    for i in 0..n1 {
        ops1.push(gen_op(g, i == 0));
    }
    if !matches!(ops1[0], Op::Insert { .. }) {
        ops1.insert(0, Op::Insert { n: 50, seed: g.int(0u32..=999), mode: 0, small_blocks: false });
    }
    let n2 = *g.weighted(&[(3, 0usize), (2, 1), (1, 2)]);
    let ops2 = (0..n2).map(|_| gen_op(g, false)).collect();
    let nc = g.int(2usize..=6);
    let keys = Hints {
        keys: table.order_by.clone(),
        texts: table.indexes.iter().filter(|i| is_text(i.kind)).map(|i| i.target).collect(),
    };
    let mut checks = vec![];
    for _ in 0..nc {
        checks.push(Check {
            pred: gen_pred_k(g, 2, &keys),
            pre: if g.bool_with(0.2) { Some(gen_pred_k(g, 1, &keys)) } else { None },
            from: *g.weighted(&[(10, From::T), (2, From::Remote), (1, From::Merge), (1, From::Sub), (1, From::View)]),
            shape: *g.weighted(&[(6, Shape::Count), (3, Shape::Hash), (1, Shape::Limit(0)), (1, Shape::GroupBy)]),
            twice: g.bool_with(0.5),
            fin: table.engine == 1 && g.bool_with(0.7),
            second: if g.bool_with(0.35) { Some(g.int(0u8..=(SECOND.len() as u8 - 1))) } else { None },
        });
        if let Shape::Limit(_) = checks.last().unwrap().shape {
            checks.last_mut().unwrap().shape = Shape::Limit(*g.pick(&[1u8, 3, 10]));
        }
    }
    let ns = *g.weighted(&[(3, 0usize), (3, 1), (2, 2), (1, 4)]);
    let mut settings: Vec<(String, String)> = vec![];
    for _ in 0..ns {
        let (k, vs) = g.pick(KNOBS);
        let v = *g.pick(vs);
        if !settings.iter().any(|(x, _)| x == k) {
            settings.push((k.to_string(), v.to_string()));
        }
    }
    if table.stats && g.bool_with(0.8) && !settings.iter().any(|(k, _)| k == "min_marks_per_part_to_load_statistics") {
        settings.push(("min_marks_per_part_to_load_statistics".into(), "0".into()));
    }
    Case { table, ops1, ops2, checks, settings }
}

pub fn settings_sql(s: &[(String, String)]) -> String {
    if s.is_empty() {
        String::new()
    } else {
        format!(" SETTINGS {}", s.iter().map(|(k, v)| format!("{k} = {v}")).collect::<Vec<_>>().join(", "))
    }
}

pub fn render_setup(c: &Case) -> (Vec<String>, Vec<String>) {
    #[allow(non_snake_case)]
    let DB = db();
    let mut s = vec![
        format!("CREATE DATABASE IF NOT EXISTS {DB}"),
        format!("DROP TABLE IF EXISTS {DB}.t SYNC"),
        render_create(&c.table),
        format!("CREATE OR REPLACE VIEW {DB}.v AS SELECT * FROM {DB}.t"),
        format!("SYSTEM STOP MERGES {DB}.t"),
        "SYSTEM DROP QUERY CONDITION CACHE".into(),
    ];
    let mut nidx = c.table.indexes.len();
    let mut added = vec![];
    for op in &c.ops1 {
        s.extend(render_op(&c.table, op, &mut nidx, &mut added));
    }
    let mut s2 = vec![];
    for op in &c.ops2 {
        s2.extend(render_op(&c.table, op, &mut nidx, &mut added));
    }
    s.truncate(s.len());
    (s, s2)
}

// ---------------------------------------------------------------- shrinking

fn shrink_pred(p: &Pred, visit: &mut dyn FnMut(Pred) -> ControlFlow<()>) -> ControlFlow<()> {
    match p {
        Pred::Const(_) => {}
        Pred::Leaf(l) => {
            for l2 in shrink_leaf(l) {
                visit(Pred::Leaf(l2))?;
            }
        }
        Pred::Not(x) => {
            visit((**x).clone())?;
            shrink_pred(x, &mut |y| visit(Pred::Not(Box::new(y))))?;
        }
        Pred::And(v) | Pred::Or(v) => {
            let is_and = matches!(p, Pred::And(_));
            let mk = |v: Vec<Pred>| if is_and { Pred::And(v) } else { Pred::Or(v) };
            for x in v {
                visit(x.clone())?;
            }
            if v.len() > 2 {
                for i in 0..v.len() {
                    let mut w = v.clone();
                    w.remove(i);
                    visit(mk(w))?;
                }
            }
            for i in 0..v.len() {
                shrink_pred(&v[i], &mut |y| {
                    let mut w = v.clone();
                    w[i] = y;
                    visit(mk(w))
                })?;
            }
        }
    }
    ControlFlow::Continue(())
}

fn shrink_int_term(x: &IntTerm) -> Vec<IntTerm> {
    let mut out = vec![];
    for i in 0..x.wraps.len() {
        let mut y = x.clone();
        y.wraps.remove(i);
        out.push(y);
    }
    out
}

fn shrink_leaf(l: &Leaf) -> Vec<Leaf> {
    let mut out = vec![];
    match l {
        Leaf::IntCmp(x, op, c) => {
            for y in shrink_int_term(x) {
                out.push(Leaf::IntCmp(y, *op, *c));
            }
        }
        Leaf::IntBetween(x, lo, hi, n) => {
            for y in shrink_int_term(x) {
                out.push(Leaf::IntBetween(y, *lo, *hi, *n));
            }
        }
        Leaf::IntIn(x, cs, n) => {
            for y in shrink_int_term(x) {
                out.push(Leaf::IntIn(y, cs.clone(), *n));
            }
            if cs.len() > 1 {
                for i in 0..cs.len() {
                    let mut w = cs.clone();
                    w.remove(i);
                    out.push(Leaf::IntIn(x.clone(), w, *n));
                }
            }
        }
        Leaf::IntInSub(x, a, b, c, n) => {
            for y in shrink_int_term(x) {
                out.push(Leaf::IntInSub(y, *a, *b, *c, *n));
            }
        }
        Leaf::StrIn(x, vs, n) if vs.len() > 1 => {
            for i in 0..vs.len() {
                let mut w = vs.clone();
                w.remove(i);
                out.push(Leaf::StrIn(*x, w, *n));
            }
        }
        Leaf::TupleIn(vs, n) if vs.len() > 1 => {
            for i in 0..vs.len() {
                let mut w = vs.clone();
                w.remove(i);
                out.push(Leaf::TupleIn(w, *n));
            }
        }
        Leaf::Token(k, vs, lo) if vs.len() > 1 => {
            for i in 0..vs.len() {
                let mut w = vs.clone();
                w.remove(i);
                out.push(Leaf::Token(*k, w, *lo));
            }
        }
        Leaf::KeyIn(k, vs, n) if vs.len() > 1 => {
            for i in 0..vs.len() {
                let mut w = vs.clone();
                w.remove(i);
                out.push(Leaf::KeyIn(*k, w, *n));
            }
        }
        Leaf::Arr(k, vs) if vs.len() > 1 => {
            for i in 0..vs.len() {
                let mut w = vs.clone();
                w.remove(i);
                out.push(Leaf::Arr(*k, w));
            }
        }
        _ => {}
    }
    out
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    let with = |f: &dyn Fn(&mut Case)| {
        let mut y = c.clone();
        f(&mut y);
        y
    };
    // one check
    if c.checks.len() > 1 {
        for i in 0..c.checks.len() {
            visit(with(&|y| y.checks = vec![c.checks[i].clone()]))?;
        }
    }
    if !c.ops2.is_empty() {
        visit(with(&|y| y.ops2.clear()))?;
        for i in 0..c.ops2.len() {
            visit(with(&|y| {
                y.ops2.remove(i);
            }))?;
        }
        // move the second-phase operations before the first query round
        visit(with(&|y| {
            let o = std::mem::take(&mut y.ops2);
            y.ops1.extend(o);
        }))?;
    }
    for i in 0..c.ops1.len() {
        if c.ops1.len() > 1 {
            visit(with(&|y| {
                y.ops1.remove(i);
            }))?;
        }
    }
    if !c.settings.is_empty() {
        visit(with(&|y| y.settings.clear()))?;
        for i in 0..c.settings.len() {
            visit(with(&|y| {
                y.settings.remove(i);
            }))?;
        }
    }
    let t = &c.table;
    for i in 0..t.indexes.len() {
        visit(with(&|y| {
            y.table.indexes.remove(i);
        }))?;
    }
    if t.partition != Part::None {
        visit(with(&|y| y.table.partition = Part::None))?;
    }
    for i in 0..t.order_by.len() {
        visit(with(&|y| {
            y.table.order_by.remove(i);
            y.table.pk_prefix = None;
        }))?;
    }
    if t.pk_prefix.is_some() {
        visit(with(&|y| y.table.pk_prefix = None))?;
    }
    if t.patch {
        visit(with(&|y| y.table.patch = false))?;
    }
    for (field, v) in [("ta", t.ta), ("tb", t.tb), ("ts", t.ts), ("td", t.td), ("tn", t.tn)] {
        if v != 0 {
            visit(with(&|y| match field {
                "ta" => y.table.ta = 0,
                "tb" => y.table.tb = 0,
                "ts" => y.table.ts = 0,
                "td" => y.table.td = 0,
                _ => y.table.tn = 0,
            }))?;
        }
    }
    if t.wide {
        visit(with(&|y| y.table.wide = false))?;
    }
    if t.stats {
        visit(with(&|y| y.table.stats = false))?;
    }
    for bit in [1u8, 2, 4, 8] {
        if t.extra & bit != 0 {
            visit(with(&|y| y.table.extra &= !bit))?;
        }
    }
    if t.engine != 0 {
        visit(with(&|y| {
            y.table.engine = 0;
            y.checks.iter_mut().for_each(|k| k.fin = false);
        }))?;
    }
    // operations: smaller inserts, simpler predicates
    for (phase, ops) in [(1, &c.ops1), (2, &c.ops2)] {
        for i in 0..ops.len() {
            let set = |y: &mut Case, o: Op| if phase == 1 { y.ops1[i] = o } else { y.ops2[i] = o };
            match &ops[i] {
                Op::Insert { n, seed, mode, small_blocks } => {
                    for m in [1u32, 5, n / 2] {
                        if m < *n && m > 0 {
                            visit(with(&|y| set(y, Op::Insert { n: m, seed: *seed, mode: *mode, small_blocks: *small_blocks })))?;
                        }
                    }
                    if *small_blocks {
                        visit(with(&|y| set(y, Op::Insert { n: *n, seed: *seed, mode: *mode, small_blocks: false })))?;
                    }
                }
                Op::Delete(p) | Op::AlterDelete(p) | Op::AlterUpdate(_, p) | Op::LwUpdate(_, p) => {
                    let o = ops[i].clone();
                    let mut cands = vec![];
                    let _ = shrink_pred(p, &mut |q| {
                        cands.push(q);
                        ControlFlow::Continue(())
                    });
                    for q in cands {
                        let o2 = match &o {
                            Op::Delete(_) => Op::Delete(q),
                            Op::AlterDelete(_) => Op::AlterDelete(q),
                            Op::AlterUpdate(k, _) => Op::AlterUpdate(*k, q),
                            Op::LwUpdate(k, _) => Op::LwUpdate(*k, q),
                            _ => unreachable!(),
                        };
                        visit(with(&|y| set(y, o2.clone())))?;
                    }
                }
                _ => {}
            }
        }
    }
    for (i, ch) in c.checks.iter().enumerate() {
        let setc = |f: &dyn Fn(&mut Check)| {
            let mut y = c.clone();
            f(&mut y.checks[i]);
            y
        };
        if ch.from != From::T {
            visit(setc(&|k| k.from = From::T))?;
        }
        if ch.shape != Shape::Count {
            visit(setc(&|k| k.shape = Shape::Count))?;
        }
        if ch.twice {
            visit(setc(&|k| k.twice = false))?;
        }
        if ch.fin {
            visit(setc(&|k| k.fin = false))?;
        }
        if ch.second.is_some() {
            visit(setc(&|k| k.second = None))?;
        }
        if let Some(pre) = &ch.pre {
            visit(setc(&|k| k.pre = None))?;
            visit(setc(&|k| {
                k.pred = pre.clone();
                k.pre = None
            }))?;
            shrink_pred(pre, &mut |q| visit(setc(&|k| k.pre = Some(q.clone()))))?;
        }
        shrink_pred(&ch.pred, &mut |q| visit(setc(&|k| k.pred = q.clone())))?;
    }
    if t.gran != 8192 && t.gran > 2 {
        visit(with(&|y| y.table.gran = 2))?;
    }
    ControlFlow::Continue(())
}
