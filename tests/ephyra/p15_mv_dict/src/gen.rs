//! Case types, generators and shrinkers.
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

// ---------------------------------------------------------------- incremental and refreshable MVs

/// one row of the MV source table `(id UInt32, k UInt8, v Int32, s String, n Nullable(Int16), arr Array(UInt8))`
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Row {
    pub id: u32,
    pub k: u8,
    pub v: i32,
    pub s: u8,
    pub n: Option<i16>,
    pub arr: Vec<u8>,
}

pub const STRS: &[&str] = &["", "a", "b", "ab", " x", "zz", "é"];
/// the source columns: six inserted ones, then a MATERIALIZED, a DEFAULT and an ALIAS column, computed for every
/// inserted block before it is pushed to the views (inserts list the six columns, JSONEachRow omits `d`)
pub const SRC_COLS: &str = "id UInt32, k UInt8, v Int32, s String, n Nullable(Int16), arr Array(UInt8), \
    m Int64 MATERIALIZED v * 3, d String DEFAULT concat(s, '!'), al Int64 ALIAS v + k";
/// the inserted columns
pub const SRC_NAMES: &str = "id, k, v, s, n, arr";
/// all readable columns of the source and the reference table
pub const ALL_NAMES: &str = "id, k, v, s, n, arr, m, d, al";

/// projection expressions over the source: (expression, name)
pub const PROJ: &[&str] = &[
    "v * 2 + 1",
    "concat(s, toString(k))",
    "coalesce(n, -1)",
    "length(arr) + k",
    "if(v > 0, s, 'neg')",
    "n",
    "arraySum(arr)",
    "arrayMap(z -> z * k, arr)",
    "intDiv(v, k + 1)",
    "toString(n)",
    "m - v",
    "d",
    "al * 2",
    "concat(d, toString(m))",
];
/// filters over the source (the left side of a JOIN)
pub const FILTERS: &[&str] = &["1", "v % 3 != 0", "k IN (1, 3)", "n IS NOT NULL", "s != ''", "length(arr) > 0", "v > 0 AND k != 2"];
/// grouping keys of the aggregating views
pub const AGG_KEYS: &[&str] = &["k", "k % 2", "s", "n"];

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum MvKind {
    /// `SELECT id, k, <PROJ> AS x FROM src WHERE f`
    Proj(u8),
    /// `[LEFT] ARRAY JOIN arr`
    ArrayJoin(bool),
    /// `[LEFT] JOIN dim ON k = dk`
    Join(bool),
    /// AggregatingMergeTree with -State columns, grouped by AGG_KEYS[i]
    AggState(u8),
    /// SummingMergeTree, grouped by AGG_KEYS[i]
    Summing(u8),
    /// AggregatingMergeTree with SimpleAggregateFunction columns
    Simple(u8),
}

impl MvKind {
    pub fn is_agg(&self) -> bool { matches!(self, MvKind::AggState(_) | MvKind::Summing(_) | MvKind::Simple(_)) }
    pub fn name(&self) -> &'static str {
        match self {
            MvKind::Proj(_) => "proj",
            MvKind::ArrayJoin(_) => "arrayjoin",
            MvKind::Join(_) => "join",
            MvKind::AggState(_) => "aggstate",
            MvKind::Summing(_) => "summing",
            MvKind::Simple(_) => "simplestate",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MvDef {
    pub kind: MvKind,
    pub filter: u8,
    /// `TO` table, else an inner table (`ENGINE = ...`)
    pub to_table: bool,
    /// writes into the `TO` table of view i (same kind, another filter): the target holds the union
    #[serde(default)]
    pub into: Option<u8>,
    /// another target engine: `Memory` for the row-wise kinds (no retries in the case), plain `MergeTree` for `Summing`
    #[serde(default)]
    pub alt_target: bool,
}

/// a view over the output of a non-aggregating view: 0 = projection, 1 = SummingMergeTree count/sum
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ChainDef {
    pub parent: u8,
    pub kind: u8,
    pub to_table: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Ins {
    pub rows: Vec<Row>,
    /// 0 = VALUES, 1 = INSERT ... SELECT from the reference table, 2 = async VALUES, 3 = FORMAT JSONEachRow,
    /// 4 = async FORMAT TSV
    pub method: u8,
    pub max_insert_block_size: Option<u16>,
    pub min_insert_block_size_rows: Option<u16>,
    pub max_block_size: Option<u16>,
    pub parallel_view: bool,
    pub token: bool,
    /// repeat the same INSERT (same data, token and settings): a deduplicated retry
    pub retry: bool,
    /// INSERT ... SELECT: `ORDER BY ALL` (a stable SELECT, deduplicated without a token)
    pub order_all: bool,
    /// INSERT ... SELECT without ORDER BY, with several reading and inserting threads (no retry)
    #[serde(default)]
    pub threads: bool,
    /// with `retry`: `deduplicate_insert = 'disable'` on both attempts, so the data is there twice everywhere
    #[serde(default)]
    pub no_dedup: bool,
    /// INSERT ... SELECT only: this many more generated rows in the batch (block size settings are scaled by 100)
    #[serde(default)]
    pub bulk: u16,
    /// the `insert_deduplication_token` of the previous insert (both a single block): this insert is deduplicated
    /// in the source and in every view target although its data differs (documented)
    #[serde(default)]
    pub reuse_token: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct MvCase {
    /// 0 MergeTree, 1 ReplacingMergeTree, 2 Null, 3 Memory
    pub src_engine: u8,
    pub part_by: bool,
    pub dims: Vec<(u8, u8, i32)>,
    pub mvs: Vec<MvDef>,
    pub chain: Option<ChainDef>,
    pub inserts: Vec<Ins>,
    pub dedup_dep: bool,
    pub optimize: bool,
}

impl MvCase {
    /// source keeps a deduplication log
    pub fn src_dedup(&self) -> bool { self.src_engine <= 1 }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct RmvCase {
    pub batches: Vec<Vec<Row>>,
    pub dims: Vec<(u8, u8, i32)>,
    pub kind: MvKind,
    pub filter: u8,
    /// 0 replace, 1 APPEND, 2 APPEND INCREMENTAL
    pub mode: u8,
    pub to_table: bool,
    pub empty: bool,
    /// refresh after inserting batch i (i >= 1)
    pub refresh_after: Vec<bool>,
    /// a dependent view (`DEPENDS ON`) over this view's output: chain kind
    pub dep: Option<u8>,
    /// 0 `AFTER 10 YEAR`, 1 `EVERY 10 YEAR`, 2 `AFTER 100 YEAR` (longer than the time since 1970)
    pub schedule: u8,
}

// ---------------------------------------------------------------- dictionaries

pub const LAYOUTS: &[&str] = &[
    "flat",
    "hashed",
    "sparse_hashed",
    "hashed_array",
    "complex_key_hashed",
    "complex_key_hashed_array",
    "complex_key_sparse_hashed",
    "range_hashed",
    "complex_key_range_hashed",
    "cache",
    "complex_key_cache",
    "direct",
    "complex_key_direct",
    "ip_trie",
];

pub fn layout_complex(l: u8) -> bool { LAYOUTS[l as usize].starts_with("complex_key") }
pub fn layout_range(l: u8) -> bool { LAYOUTS[l as usize].contains("range") }
pub fn layout_cache(l: u8) -> bool { LAYOUTS[l as usize].contains("cache") }
pub fn layout_direct(l: u8) -> bool { LAYOUTS[l as usize].contains("direct") }
pub fn layout_ip(l: u8) -> bool { LAYOUTS[l as usize] == "ip_trie" }

// ip_trie keys: a row key is `[hi, lo, prefix length]`, a lookup key `[hi, lo]`; IPv4 uses `hi` only
pub fn ip_bits(v6: bool) -> u32 { if v6 { 128 } else { 32 } }
pub fn ip_val(v6: bool, k: &[i64]) -> u128 {
    if v6 { ((k[0] as u64 as u128) << 64) | (k[1] as u64 as u128) } else { k[0] as u64 as u128 & 0xFFFF_FFFF }
}
pub fn ip_key(v6: bool, a: u128) -> Vec<i64> {
    if v6 { vec![(a >> 64) as u64 as i64, a as u64 as i64] } else { vec![(a & 0xFFFF_FFFF) as i64, 0] }
}
pub fn ip_mask(v6: bool, len: u32) -> u128 {
    let bits = ip_bits(v6);
    let all: u128 = if v6 { u128::MAX } else { 0xFFFF_FFFF };
    if len == 0 { 0 } else { (all << (bits - len)) & all }
}
pub fn ip_text(v6: bool, a: u128) -> String {
    if v6 {
        (0..8).map(|i| format!("{:x}", (a >> (112 - 16 * i)) & 0xFFFF)).collect::<Vec<_>>().join(":")
    } else {
        (0..4).map(|i| ((a >> (24 - 8 * i)) & 0xFF).to_string()).collect::<Vec<_>>().join(".")
    }
}
const IP4_BASES: &[u128] = &[0x0A00_0000, 0x0A01_0000, 0x0A01_0200, 0x0A01_02FF, 0xC0A8_0001, 0, 0xFFFF_FFFF, 0x7F00_0001];
const IP6_BASES: &[u128] = &[
    0x2001_0db8 << 96,
    (0x2001_0db8_0001_0000 << 64),
    (0x2a02_06b8_0001 << 80) | 0x1,
    0,
    u128::MAX,
    0xfe80 << 112,
    0xffff_0a01_0000,
];
fn gen_ip(g: &mut Source, v6: bool) -> u128 {
    let base = if v6 { *g.pick(IP6_BASES) } else { *g.pick(IP4_BASES) };
    let all: u128 = if v6 { u128::MAX } else { 0xFFFF_FFFF };
    match g.int(0u8..=3) {
        0 => base,
        1 => base ^ g.int(0u64..=255) as u128,
        2 => base ^ ((g.int(0u64..=255) as u128) << if v6 { 64 } else { 8 }),
        _ => (base ^ (g.int(0u64..=u64::MAX) as u128)) & all,
    }
}

/// attribute types
pub const ATYPES: &[&str] = &[
    "Int32",
    "UInt8",
    "String",
    "Float64",
    "Nullable(Int32)",
    "Nullable(String)",
    "Date",
    "Decimal(9, 2)",
    "Array(Int32)",
    "UInt64",
    "Nullable(Float64)",
    "DateTime",
];

/// literal values of an attribute type (index into this list is stored, the SQL text is rendered)
pub fn alit(t: u8, i: u8) -> String {
    let pick = |v: &[&str]| v[i as usize % v.len()].to_string();
    match t {
        0 => pick(&["0", "1", "-7", "100", "-2147483648", "2147483647", "42"]),
        1 => pick(&["0", "1", "255", "7", "128"]),
        2 => pick(&["''", "'a'", "'hello'", "'é'", "'x y'", "'0'"]),
        3 => pick(&["0", "-1.5", "3.25", "1e10", "-0.", "0.1", "inf"]),
        4 => pick(&["NULL", "0", "-3", "17", "NULL", "2147483647"]),
        5 => pick(&["NULL", "''", "'n'", "'null'", "NULL"]),
        6 => pick(&["'1970-01-01'", "'2020-02-29'", "'2149-06-06'", "'2000-01-01'"]),
        7 => pick(&["0", "1.25", "-99.99", "1234567.89", "0.01"]),
        8 => pick(&["[]", "[1]", "[1, 2, 3]", "[-5]", "[0, 0]"]),
        9 => pick(&["0", "18446744073709551615", "5", "4294967296"]),
        10 => pick(&["NULL", "0", "2.5", "-1e-5", "nan"]),
        _ => pick(&["'1970-01-01 00:00:00'", "'2020-01-01 10:00:00'", "'2106-02-07 06:28:15'"]),
    }
}


#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Attr {
    pub ty: u8,
    /// DEFAULT value (an `alit` index), else the type default
    pub default: Option<u8>,
}

/// complex key component types
pub const KTYPES: &[&str] = &["UInt64", "Int32", "String", "UInt8"];

pub fn klit(t: u8, v: i64) -> String {
    match t {
        0 => match v {
            -1 => "18446744073709551615".into(),
            -2 => "9223372036854775808".into(),
            -3 => "4294967296".into(),
            v => v.unsigned_abs().to_string(),
        },
        1 => match v {
            -100 => "-2147483648".into(),
            100 => "2147483647".into(),
            v => v.to_string(),
        },
        2 => chdriver::lit(match v.rem_euclid(7) { 0 => "", 1 => "a", 2 => "b", 3 => "ab", 4 => "é", 5 => "A", _ => "a\\b" }),
        _ => (v.rem_euclid(256)).to_string(),
    }
}

/// range column types
pub const RTYPES: &[&str] = &["UInt32", "Date", "Int64"];

pub fn rlit(t: u8, v: i64) -> String {
    match t {
        0 => v.max(0).to_string(),
        1 => format!("toDate({})", 18000 + v.max(0)),
        _ => (v - 10).to_string(),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DRow {
    pub rid: u32,
    /// key values: one per key column (simple key: one UInt64 value, see `klit`)
    pub key: Vec<i64>,
    pub parent: u64,
    pub vals: Vec<u8>,
    pub lo: i64,
    pub hi: Option<i64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct Lookup {
    /// None: a NULL key (simple keys only)
    pub key: Option<Vec<i64>>,
    pub pt: i64,
    /// dictGetOrDefault default for each attribute (`alit` index)
    pub dflt: Vec<u8>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct DictCase {
    pub layout: u8,
    /// layout parameter: shards, cells, range strategy (layout-dependent)
    pub lparam: u8,
    /// key component types (simple key: `[0]`)
    pub ktypes: Vec<u8>,
    pub attrs: Vec<Attr>,
    pub hier: bool,
    pub rtype: u8,
    pub rows: Vec<DRow>,
    pub lookups: Vec<Lookup>,
    /// 0 MergeTree, 1 Memory, 2 TinyLog
    pub src_engine: u8,
    /// `SOURCE(CLICKHOUSE(QUERY ...))` instead of `TABLE`
    pub src_query: bool,
    /// `SOURCE(CLICKHOUSE(... WHERE 'rid % 3 != 0'))`
    pub src_where: bool,
    pub cache_lifetime: bool,
    /// rows after the source change, followed by `SYSTEM RELOAD DICTIONARY`
    pub phase2: Option<Vec<DRow>>,
    /// how the dictionary is read as a table: 0 by name, 1 `dictionary()`, 2 `Dictionary` engine table
    pub join_src: u8,
    pub max_block_size: Option<u16>,
    /// 20000 more rows loaded with `INSERT ... SELECT FROM numbers` (simple keys, no range or hierarchy), and lookups
    /// among them
    #[serde(default)]
    pub bulk: bool,
}

impl DictCase {
    pub fn simple(&self) -> bool { !layout_complex(self.layout) && !self.ip() }
    pub fn ip(&self) -> bool { layout_ip(self.layout) }
    pub fn v6(&self) -> bool { self.rtype % 2 == 1 }
    pub fn range(&self) -> bool { layout_range(self.layout) }
    pub fn has_null_keys(&self) -> bool { self.lookups.iter().any(|l| l.key.is_none()) }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum Case {
    Mv(MvCase),
    Rmv(RmvCase),
    Dict(DictCase),
}

impl Case {
    pub fn prop(&self) -> &'static str {
        match self {
            Case::Mv(_) => "mv_incremental",
            Case::Rmv(_) => "mv_refreshable",
            Case::Dict(_) => "dict",
        }
    }
}

// ---------------------------------------------------------------- generation

fn gen_row(g: &mut Source, id: u32) -> Row {
    let nlen = g.int(0usize..=3);
    Row {
        id,
        k: g.int(0u8..=4),
        v: if g.bool_with(0.05) { *g.pick(&[i32::MIN, i32::MAX, 0]) } else { g.int(-50i32..=50) },
        s: g.int(0u8..=(STRS.len() as u8 - 1)),
        n: if g.bool_with(0.3) { None } else { Some(g.int(-5i16..=5)) },
        arr: (0..nlen).map(|_| g.int(0u8..=9)).collect(),
    }
}

fn gen_rows(g: &mut Source, next_id: &mut u32, max: usize) -> Vec<Row> {
    let n = if g.bool_with(0.1) { 0 } else { g.int(1usize..=max) };
    (0..n)
        .map(|_| {
            *next_id += g.int(1u32..=3);
            gen_row(g, *next_id)
        })
        .collect()
}

fn gen_dims(g: &mut Source) -> Vec<(u8, u8, i32)> {
    let n = g.int(0usize..=6);
    (0..n).map(|_| (g.int(0u8..=5), g.int(0u8..=(STRS.len() as u8 - 1)), g.int(-9i32..=9))).collect()
}

fn gen_kind(g: &mut Source, allow_agg: bool) -> MvKind {
    let w = if allow_agg { 3 } else { 0 };
    match *g.weighted(&[(4, 0u8), (2, 1), (2, 2), (w, 3), (w, 4), (w, 5)]) {
        0 => MvKind::Proj(g.int(0u8..=(PROJ.len() as u8 - 1))),
        1 => MvKind::ArrayJoin(g.bool()),
        2 => MvKind::Join(g.bool()),
        3 => MvKind::AggState(g.int(0u8..=(AGG_KEYS.len() as u8 - 1))),
        4 => MvKind::Summing(g.int(0u8..=(AGG_KEYS.len() as u8 - 1))),
        _ => MvKind::Simple(g.int(0u8..=(AGG_KEYS.len() as u8 - 1))),
    }
}

fn gen_filter(g: &mut Source) -> u8 {
    if g.bool_with(0.4) { 0 } else { g.int(0u8..=(FILTERS.len() as u8 - 1)) }
}

pub fn gen_mv(g: &mut Source) -> MvCase {
    let src_engine = *g.weighted(&[(4, 0u8), (1, 1), (2, 2), (1, 3)]);
    let nmv = g.int(1usize..=3);
    let mut mvs: Vec<MvDef> = (0..nmv).map(|_| MvDef { kind: gen_kind(g, true), filter: gen_filter(g), to_table: g.bool(), into: None, alt_target: false }).collect();
    if g.bool_with(0.25) {
        // a second view writing into the same `TO` table
        let j = g.index(nmv);
        mvs[j].to_table = true;
        let extra = MvDef { kind: mvs[j].kind.clone(), filter: gen_filter(g), to_table: true, into: Some(j as u8), alt_target: false };
        mvs.push(extra);
    }
    let nmv = mvs.len();
    let nonagg: Vec<usize> = (0..nmv).filter(|&i| !mvs[i].kind.is_agg() && mvs[i].into.is_none()).collect();
    let chain = if !nonagg.is_empty() && g.bool_with(0.3) {
        // the parent writes into a `TO` table: a view that reads `FROM` a view with an inner table is never triggered
        // (inserts are pushed to the views of the inner table), the documented cascades use `TO` tables
        let parent = nonagg[g.index(nonagg.len())];
        mvs[parent].to_table = true;
        Some(ChainDef { parent: parent as u8, kind: g.int(0u8..=1), to_table: g.bool() })
    } else {
        None
    };
    let dedup_dep = g.bool_with(0.7);
    let src_dedup = src_engine <= 1;
    let mut next_id = 0u32;
    let nins = g.int(1usize..=5);
    let part_by = g.bool_with(0.3);
    let mut inserts: Vec<Ins> = Vec::new();
    for _ in 0..nins {
        let ins = {
            let rows = gen_rows(g, &mut next_id, 12);
            let method = *g.weighted(&[(3, 0u8), (2, 1), (2, 2), (1, 3), (1, 4)]);
            let small = |g: &mut Source| if g.bool_with(0.5) { Some(g.int(1u16..=4)) } else { None };
            let token = g.bool_with(0.4);
            let order_all = method == 1 && g.bool_with(0.5);
            // a retry deduplicates only when the source keeps a deduplication log, the views deduplicate too, and an
            // INSERT ... SELECT is stable (a token or ORDER BY ALL)
            let retry = src_dedup && dedup_dep && (method != 1 || token || order_all) && g.bool_with(0.35);
            let threads = method == 1 && !retry && !order_all && g.bool_with(0.5);
            // duplicates collapse in a ReplacingMergeTree source: plain MergeTree only
            let no_dedup = retry && src_engine == 0 && g.bool_with(0.3);
            Ins {
                rows,
                method,
                max_insert_block_size: small(g),
                min_insert_block_size_rows: if g.bool_with(0.5) { Some(g.int(0u16..=3)) } else { None },
                max_block_size: small(g),
                parallel_view: g.bool_with(0.4),
                token,
                retry,
                order_all,
                threads,
                no_dedup,
                reuse_token: false,
                bulk: if method == 1 && g.bool_with(0.25) { *g.pick(&[1000u16, 5000]) } else { 0 },
            }
        };
        let mut ins = ins;
        let single = |i: &Ins| i.method != 1 && i.max_insert_block_size.is_none() && i.min_insert_block_size_rows.is_none() && i.max_block_size.is_none();
        if let Some(p) = inserts.last() {
            if src_dedup && dedup_dep && !part_by && p.token && !p.no_dedup && !p.reuse_token && !p.rows.is_empty() && single(p) && ins.method != 1 && !ins.rows.is_empty() && g.bool_with(0.3) {
                ins = Ins { reuse_token: true, token: true, retry: false, no_dedup: false, max_insert_block_size: None, min_insert_block_size_rows: None, max_block_size: None, ..ins };
            }
        }
        inserts.push(ins);
    }
    let any_retry = inserts.iter().any(|i| i.retry);
    for v in mvs.iter_mut() {
        let row_wise = !v.kind.is_agg();
        if (matches!(v.kind, MvKind::Summing(_)) || (row_wise && !any_retry)) && g.bool_with(0.25) {
            v.alt_target = true;
        }
    }
    MvCase { src_engine, part_by, dims: gen_dims(g), mvs, chain, inserts, dedup_dep, optimize: g.bool_with(0.4) }
}

pub fn gen_rmv(g: &mut Source) -> RmvCase {
    let mode = *g.weighted(&[(3, 0u8), (2, 1), (2, 2)]);
    // APPEND INCREMENTAL rejects JOIN and ARRAY JOIN ("requires exactly one source table")
    let kind = loop {
        let k = gen_kind(g, true);
        if !(mode == 2 && matches!(k, MvKind::Join(_) | MvKind::ArrayJoin(_))) {
            break k;
        }
    };
    // refreshable views write plain results: the aggregating kinds become plain aggregates into MergeTree
    let mut next_id = 0u32;
    let nb = g.int(1usize..=4);
    let batches: Vec<Vec<Row>> = (0..nb).map(|_| gen_rows(g, &mut next_id, 8)).collect();
    let refresh_after = (0..nb).map(|i| i > 0 && g.bool_with(0.7)).collect();
    let dep = if !kind.is_agg() && g.bool_with(0.35) { Some(g.int(0u8..=1)) } else { None };
    let schedule = *g.weighted(&[(6, 0u8), (3, 1), (1, 2)]);
    RmvCase { batches, dims: gen_dims(g), kind, filter: gen_filter(g), mode, to_table: g.bool(), empty: g.bool_with(0.3), refresh_after, dep, schedule }
}

fn gen_key(g: &mut Source, ktypes: &[u8], flat: bool) -> Vec<i64> {
    ktypes
        .iter()
        .map(|&t| {
            if flat {
                return g.int(0i64..=40);
            }
            match t {
                0 => {
                    if g.bool_with(0.1) { *g.pick(&[-1i64, -2, -3, 0]) } else { g.int(0i64..=40) }
                }
                1 => {
                    if g.bool_with(0.1) { *g.pick(&[-100i64, 100]) } else { g.int(-5i64..=30) }
                }
                2 => g.int(0i64..=6),
                _ => g.int(0i64..=20),
            }
        })
        .collect()
}

pub fn gen_dict(g: &mut Source) -> DictCase {
    let layout = g.int(0u8..=(LAYOUTS.len() as u8 - 1));
    let complex = layout_complex(layout);
    let range = layout_range(layout);
    let flat = LAYOUTS[layout as usize] == "flat";
    let ktypes: Vec<u8> = if complex { (0..g.int(1usize..=3)).map(|_| g.int(0u8..=3)).collect() } else { vec![0] };
    let nattr = g.int(1usize..=4);
    let attrs: Vec<Attr> = (0..nattr)
        .map(|_| {
            let mut ty = g.int(0u8..=(ATYPES.len() as u8 - 1));
            if layout_ip(layout) {
                // ip_trie supports neither Nullable nor Array attributes (documented)
                ty = *g.pick(&[0u8, 1, 2, 3, 6, 7, 9, 11]);
            }
            Attr { ty, default: if g.bool_with(0.5) { Some(g.int(0u8..=6)) } else { None } }
        })
        .collect();
    let hier = !complex && !range && !layout_ip(layout) && g.bool_with(0.35);
    let rtype = g.int(0u8..=2);
    let mk_rows = |g: &mut Source, rid0: u32| -> Vec<DRow> {
        let n = g.int(0usize..=14);
        let mut rows: Vec<DRow> = Vec::new();
        let mut seen = BTreeSet::new();
        let mut rid = rid0;
        for _ in 0..n {
            if layout_ip(layout) {
                let v6 = rtype % 2 == 1;
                let len = if g.bool_with(0.7) {
                    *g.pick(if v6 { &[0u32, 16, 32, 48, 64, 96, 120, 128][..] } else { &[0u32, 8, 12, 16, 24, 30, 32][..] })
                } else {
                    g.int(0u32..=ip_bits(v6))
                };
                let a = gen_ip(g, v6) & ip_mask(v6, len);
                let mut key = ip_key(v6, a);
                key.push(len as i64);
                if !seen.insert((key.clone(), 0, None)) {
                    continue;
                }
                rid += 1;
                let vals = attrs.iter().map(|_| g.int(0u8..=6)).collect();
                rows.push(DRow { rid, key, parent: 0, vals, lo: 0, hi: None });
                continue;
            }
            let mut key = gen_key(g, &ktypes, flat);
            if hier {
                // present keys >= 1, so the hierarchy has no cycles: a parent is 0 (no parent), a smaller key or an absent key
                key[0] = key[0].rem_euclid(40) + 1;
            }
            let lo = g.int(0i64..=20);
            let hi = if g.bool_with(0.2) { None } else { Some((lo + g.int(-2i64..=12)).max(0)) };
            let ident = if range { (key.clone(), lo, hi) } else { (key.clone(), 0, None) };
            if !seen.insert(ident) {
                continue;
            }
            rid += 1;
            let vals = attrs.iter().map(|_| g.int(0u8..=6)).collect();
            rows.push(DRow { rid, key, parent: 0, vals, lo, hi });
        }
        if hier {
            let keys: Vec<u64> = rows.iter().map(|r| r.key[0] as u64).collect();
            for r in rows.iter_mut() {
                let smaller: Vec<u64> = keys.iter().copied().filter(|&x| x < r.key[0] as u64).collect();
                r.parent = match g.int(0u8..=2) {
                    0 => 0,
                    1 if !smaller.is_empty() => smaller[g.index(smaller.len())],
                    _ => g.int(41u64..=45),
                };
            }
        }
        rows
    };
    let rows = mk_rows(g, 0);
    let nl = g.int(1usize..=16);
    let null_ok = !complex && !layout_ip(layout) && g.bool_with(0.3);
    let lookups = (0..nl)
        .map(|_| {
            let key = if null_ok && g.bool_with(0.2) {
                None
            } else if layout_ip(layout) {
                let v6 = rtype % 2 == 1;
                if !rows.is_empty() && g.bool_with(0.6) {
                    // inside or just outside a prefix
                    let r = &rows[g.index(rows.len())];
                    let a = ip_val(v6, &r.key);
                    let len = r.key[2] as u32;
                    let host = !ip_mask(v6, len) & ip_mask(v6, ip_bits(v6));
                    let x = match g.int(0u8..=3) {
                        0 => a,
                        1 => a | host,
                        2 => a.wrapping_add(host).wrapping_add(1) & ip_mask(v6, ip_bits(v6)),
                        _ => a | (host & (g.int(0u64..=u64::MAX) as u128)),
                    };
                    Some(ip_key(v6, x))
                } else {
                    Some(ip_key(v6, gen_ip(g, v6)))
                }
            } else if !rows.is_empty() && g.bool_with(0.6) {
                Some(rows[g.index(rows.len())].key.clone())
            } else {
                Some(gen_key(g, &ktypes, false))
            };
            let pt = if !rows.is_empty() && g.bool_with(0.6) {
                let r = &rows[g.index(rows.len())];
                let b = if g.bool() { r.lo } else { r.hi.unwrap_or(r.lo + 30) };
                (b + g.int(-1i64..=1)).max(0)
            } else {
                g.int(0i64..=40)
            };
            Lookup { key, pt, dflt: attrs.iter().map(|_| g.int(0u8..=6)).collect() }
        })
        .collect();
    let phase2 = if g.bool_with(0.4) {
        // keep some rows (some with new values), drop the others, add new ones
        let mut p: Vec<DRow> = Vec::new();
        for r in &rows {
            if !g.bool_with(0.7) {
                continue;
            }
            let mut r = r.clone();
            if g.bool_with(0.4) {
                r.vals = attrs.iter().map(|_| g.int(0u8..=6)).collect();
            }
            p.push(r);
        }
        let mut seen: BTreeSet<(Vec<i64>, i64, Option<i64>)> =
            p.iter().map(|r| if range { (r.key.clone(), r.lo, r.hi) } else { (r.key.clone(), 0, None) }).collect();
        for r in mk_rows(g, 1000) {
            let ident = if range { (r.key.clone(), r.lo, r.hi) } else { (r.key.clone(), 0, None) };
            // a new row may not reuse a key: in the hierarchy a parent must stay acyclic, keep it simple
            if !hier && seen.insert(ident) {
                p.push(r);
            }
        }
        Some(p)
    } else {
        None
    };
    DictCase {
        layout,
        lparam: g.int(0u8..=3),
        ktypes,
        attrs,
        hier,
        rtype,
        rows,
        lookups,
        src_engine: *g.weighted(&[(3, 0u8), (1, 1), (1, 2)]),
        src_query: g.bool_with(0.2),
        src_where: g.bool_with(0.25),
        cache_lifetime: g.bool(),
        phase2,
        join_src: g.int(0u8..=2),
        max_block_size: if g.bool_with(0.3) { Some(g.int(1u16..=3)) } else { None },
        bulk: !complex && !range && !hier && !layout_ip(layout) && g.bool_with(0.2),
    }
}

pub fn gen_case(g: &mut Source) -> Case {
    match *g.weighted(&[(4, 0u8), (2, 1), (4, 2)]) {
        0 => Case::Mv(gen_mv(g)),
        1 => Case::Rmv(gen_rmv(g)),
        _ => Case::Dict(gen_dict(g)),
    }
}

// ---------------------------------------------------------------- shrinking

/// candidates without element i, and with the first/second half
fn shrink_vec<T: Clone>(v: &[T]) -> Vec<Vec<T>> {
    let mut out = Vec::new();
    if v.len() >= 4 {
        out.push(v[..v.len() / 2].to_vec());
        out.push(v[v.len() / 2..].to_vec());
    }
    for i in 0..v.len() {
        let mut w = v.to_vec();
        w.remove(i);
        out.push(w);
    }
    out
}

pub fn shrink_case(c: &Case) -> Vec<Case> {
    let mut out = Vec::new();
    match c {
        Case::Mv(m) => {
            if m.mvs.len() > 1 {
                for i in 0..m.mvs.len() {
                    if m.mvs.iter().any(|v| v.into == Some(i as u8)) {
                        continue;
                    }
                    let mut x = m.clone();
                    x.mvs.remove(i);
                    for v in x.mvs.iter_mut() {
                        if let Some(j) = v.into.as_mut() {
                            if *j as usize > i {
                                *j -= 1;
                            }
                        }
                    }
                    match &x.chain {
                        Some(ch) if ch.parent as usize == i => x.chain = None,
                        Some(ch) if ch.parent as usize > i => x.chain.as_mut().unwrap().parent -= 1,
                        _ => {}
                    }
                    out.push(Case::Mv(x));
                }
            }
            if m.chain.is_some() {
                out.push(Case::Mv(MvCase { chain: None, ..m.clone() }));
            }
            for ins in shrink_vec(&m.inserts) {
                if !ins.is_empty() {
                    out.push(Case::Mv(MvCase { inserts: ins, ..m.clone() }));
                }
            }
            for (i, ins) in m.inserts.iter().enumerate() {
                for rows in shrink_vec(&ins.rows) {
                    let mut x = m.clone();
                    x.inserts[i].rows = rows;
                    out.push(Case::Mv(x));
                }
                let simpler = Ins {
                    method: 0,
                    max_insert_block_size: None,
                    min_insert_block_size_rows: None,
                    max_block_size: None,
                    parallel_view: false,
                    token: false,
                    retry: false,
                    order_all: false,
                    threads: false,
                    no_dedup: false,
                    reuse_token: false,
                    bulk: 0,
                    rows: ins.rows.clone(),
                };
                for f in [
                    Ins { retry: false, no_dedup: false, ..ins.clone() },
                    Ins { reuse_token: false, ..ins.clone() },
                    Ins { bulk: 0, ..ins.clone() },
                    Ins { no_dedup: false, ..ins.clone() },
                    Ins { parallel_view: false, ..ins.clone() },
                    Ins { max_block_size: None, ..ins.clone() },
                    Ins { max_insert_block_size: None, ..ins.clone() },
                    Ins { min_insert_block_size_rows: None, ..ins.clone() },
                    Ins { token: false, ..ins.clone() },
                    simpler,
                ] {
                    if f != *ins && !(f.retry && f.method == 1 && !f.token && !f.order_all) {
                        let mut x = m.clone();
                        x.inserts[i] = f;
                        out.push(Case::Mv(x));
                    }
                }
            }
            for i in 0..m.mvs.len() {
                if m.mvs[i].filter != 0 {
                    let mut x = m.clone();
                    x.mvs[i].filter = 0;
                    out.push(Case::Mv(x));
                }
            }
            for d in shrink_vec(&m.dims) {
                out.push(Case::Mv(MvCase { dims: d, ..m.clone() }));
            }
            if m.optimize {
                out.push(Case::Mv(MvCase { optimize: false, ..m.clone() }));
            }
            if m.part_by {
                out.push(Case::Mv(MvCase { part_by: false, ..m.clone() }));
            }
            if m.src_engine != 0 && !(m.src_engine >= 2 && m.inserts.iter().any(|i| i.retry)) {
                out.push(Case::Mv(MvCase { src_engine: 0, ..m.clone() }));
            }
        }
        Case::Rmv(r) => {
            if r.dep.is_some() {
                out.push(Case::Rmv(RmvCase { dep: None, ..r.clone() }));
            }
            if r.batches.len() > 1 {
                let mut x = r.clone();
                x.batches.pop();
                x.refresh_after.pop();
                out.push(Case::Rmv(x));
            }
            for (i, b) in r.batches.iter().enumerate() {
                for rows in shrink_vec(b) {
                    let mut x = r.clone();
                    x.batches[i] = rows;
                    out.push(Case::Rmv(x));
                }
            }
            for d in shrink_vec(&r.dims) {
                out.push(Case::Rmv(RmvCase { dims: d, ..r.clone() }));
            }
            if r.filter != 0 {
                out.push(Case::Rmv(RmvCase { filter: 0, ..r.clone() }));
            }
            if r.empty {
                out.push(Case::Rmv(RmvCase { empty: false, ..r.clone() }));
            }
            if r.schedule == 1 {
                out.push(Case::Rmv(RmvCase { schedule: 0, ..r.clone() }));
            }
        }
        Case::Dict(d) => {
            for rows in shrink_vec(&d.rows) {
                // hierarchy parents stay valid: a parent missing from the rows is an absent key, still acyclic
                out.push(Case::Dict(DictCase { rows, ..d.clone() }));
            }
            for l in shrink_vec(&d.lookups) {
                if !l.is_empty() {
                    out.push(Case::Dict(DictCase { lookups: l, ..d.clone() }));
                }
            }
            if d.attrs.len() > 1 {
                for i in 0..d.attrs.len() {
                    let mut x = d.clone();
                    x.attrs.remove(i);
                    let drop_val = |r: &mut DRow| {
                        r.vals.remove(i);
                    };
                    x.rows.iter_mut().for_each(drop_val);
                    if let Some(p) = x.phase2.as_mut() {
                        p.iter_mut().for_each(drop_val);
                    }
                    x.lookups.iter_mut().for_each(|l| {
                        l.dflt.remove(i);
                    });
                    out.push(Case::Dict(x));
                }
            }
            for (i, a) in d.attrs.iter().enumerate() {
                if a.default.is_some() {
                    let mut x = d.clone();
                    x.attrs[i].default = None;
                    out.push(Case::Dict(x));
                }
            }
            if let Some(p) = &d.phase2 {
                out.push(Case::Dict(DictCase { phase2: None, ..d.clone() }));
                for q in shrink_vec(p) {
                    out.push(Case::Dict(DictCase { phase2: Some(q), ..d.clone() }));
                }
            }
            if d.hier {
                let mut x = d.clone();
                x.hier = false;
                out.push(Case::Dict(x));
            }
            for (f, x) in [
                (d.src_query, DictCase { src_query: false, ..d.clone() }),
                (d.src_where, DictCase { src_where: false, ..d.clone() }),
                (d.bulk, DictCase { bulk: false, ..d.clone() }),
                (d.max_block_size.is_some(), DictCase { max_block_size: None, ..d.clone() }),
                (d.src_engine != 0, DictCase { src_engine: 0, ..d.clone() }),
                (d.join_src != 0, DictCase { join_src: 0, ..d.clone() }),
            ] {
                if f {
                    out.push(Case::Dict(x));
                }
            }
        }
    }
    out
}
