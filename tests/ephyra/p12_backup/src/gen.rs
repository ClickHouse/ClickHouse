//! Typed generator of backup/restore cases: a source database with tables of many engines and column types,
//! views, a materialized view and a dictionary, a sequence of data changes split into backup points, the backup
//! destination and settings, and the way the backups are restored. Valid by construction; `shrink_case` removes
//! objects, operations, rows, columns, backup points and settings.
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Eng {
    MT,
    Replacing,
    ReplacingDel,
    Summing,
    Aggregating,
    Collapsing,
    VCollapsing,
    Log,
    TinyLog,
    StripeLog,
    Memory,
    Set,
    Join,
}

pub const ENGS: &[(u32, Eng)] = &[
    (16, Eng::MT),
    (6, Eng::Replacing),
    (4, Eng::ReplacingDel),
    (4, Eng::Summing),
    (4, Eng::Aggregating),
    (4, Eng::Collapsing),
    (4, Eng::VCollapsing),
    (2, Eng::Log),
    (2, Eng::TinyLog),
    (2, Eng::StripeLog),
    (4, Eng::Memory),
    // Set and Join lose their rows in every backup (a known finding): rare, to save time
    (1, Eng::Set),
    (1, Eng::Join),
];

impl Eng {
    pub fn is_mt(self) -> bool {
        matches!(self, Eng::MT | Eng::Replacing | Eng::ReplacingDel | Eng::Summing | Eng::Aggregating | Eng::Collapsing | Eng::VCollapsing)
    }
    /// the rows read by a plain SELECT do not depend on background merges
    pub fn raw_canonical(self) -> bool { matches!(self, Eng::MT | Eng::Log | Eng::TinyLog | Eng::StripeLog | Eng::Memory) }
    /// rows are a model state (paired sign rows): no updates, deletes only of whole keys
    pub fn collapsing(self) -> bool { matches!(self, Eng::Collapsing | Eng::VCollapsing) }
    pub fn label(self) -> &'static str {
        match self {
            Eng::MT => "mergetree",
            Eng::Replacing => "replacing",
            Eng::ReplacingDel => "replacing_is_deleted",
            Eng::Summing => "summing",
            Eng::Aggregating => "aggregating",
            Eng::Collapsing => "collapsing",
            Eng::VCollapsing => "versioned_collapsing",
            Eng::Log => "log",
            Eng::TinyLog => "tinylog",
            Eng::StripeLog => "stripelog",
            Eng::Memory => "memory",
            Eng::Set => "set",
            Eng::Join => "join",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Ty {
    I64,
    U32,
    I32,
    F64,
    Dec,
    Str,
    FStr,
    NI32,
    LcStr,
    LcNStr,
    ArrI32,
    ArrNStr,
    MapSI,
    Tup,
    Json,
    JsonLim,
    Variant,
    Dynamic,
    DT64,
    Enum,
    Uuid,
    Bool,
    Date32,
    Ip4,
}

pub const TYS: &[Ty] = &[
    Ty::I64, Ty::U32, Ty::I32, Ty::F64, Ty::Dec, Ty::Str, Ty::FStr, Ty::NI32, Ty::LcStr, Ty::LcNStr, Ty::ArrI32, Ty::ArrNStr,
    Ty::MapSI, Ty::Tup, Ty::Json, Ty::JsonLim, Ty::Variant, Ty::Dynamic, Ty::DT64, Ty::Enum, Ty::Uuid, Ty::Bool, Ty::Date32, Ty::Ip4,
];
/// types summed by SummingMergeTree (values are positive, so a sum is never zero)
pub const SUM_TYS: &[Ty] = &[Ty::I64, Ty::U32, Ty::I32];
/// types that support minmax, set and bloom_filter skip indexes
pub const IDX_TYS: &[Ty] = &[Ty::I64, Ty::U32, Ty::I32, Ty::Str, Ty::LcStr, Ty::FStr, Ty::NI32, Ty::DT64, Ty::Date32];

const STRS: &[&str] = &["", "a", "b", "ab", "x y", "\u{e9}t\u{e9}", "tab\there", "new\nline", "q'uote", "back\\slash", "zzzzzzzzzzzzzzzzzzzz"];

impl Ty {
    pub fn sql(self) -> &'static str {
        match self {
            Ty::I64 => "Int64",
            Ty::U32 => "UInt32",
            Ty::I32 => "Int32",
            Ty::F64 => "Float64",
            Ty::Dec => "Decimal(18, 4)",
            Ty::Str => "String",
            Ty::FStr => "FixedString(4)",
            Ty::NI32 => "Nullable(Int32)",
            Ty::LcStr => "LowCardinality(String)",
            Ty::LcNStr => "LowCardinality(Nullable(String))",
            Ty::ArrI32 => "Array(Int32)",
            Ty::ArrNStr => "Array(Nullable(String))",
            Ty::MapSI => "Map(String, Int64)",
            Ty::Tup => "Tuple(a Int32, s String)",
            Ty::Json => "JSON",
            Ty::JsonLim => "JSON(max_dynamic_paths = 1, a.b UInt32)",
            Ty::Variant => "Variant(Int64, String, Array(Int32))",
            Ty::Dynamic => "Dynamic(max_types = 2)",
            Ty::DT64 => "DateTime64(3, 'UTC')",
            Ty::Enum => "Enum8('a' = 1, 'b' = 2, 'c' = 3)",
            Ty::Uuid => "UUID",
            Ty::Bool => "Bool",
            Ty::Date32 => "Date32",
            Ty::Ip4 => "IPv4",
        }
    }
    pub fn label(self) -> &'static str {
        match self {
            Ty::Json | Ty::JsonLim => "json",
            Ty::Variant => "variant",
            Ty::Dynamic => "dynamic",
            Ty::LcStr | Ty::LcNStr => "lowcardinality",
            Ty::NI32 => "nullable",
            Ty::ArrI32 | Ty::ArrNStr => "array",
            Ty::MapSI => "map",
            Ty::Tup => "tuple",
            _ => "scalar",
        }
    }

    /// literal of seed `v` (-50..=50)
    pub fn lit(self, v: i64) -> String {
        let a = v.unsigned_abs() as usize;
        let s = |i: usize| chdriver::lit(STRS[i % STRS.len()]);
        match self {
            Ty::I64 => match v {
                50 => i64::MAX.to_string(),
                -50 => i64::MIN.to_string(),
                _ => (v * 1_000_003).to_string(),
            },
            Ty::U32 => if v == 50 { u32::MAX.to_string() } else { (a + 1).to_string() },
            Ty::I32 => match v {
                50 => i32::MAX.to_string(),
                -50 => i32::MIN.to_string(),
                _ => v.to_string(),
            },
            Ty::F64 => match v {
                -49 => "nan".into(),
                49 => "inf".into(),
                -48 => "-0.".into(),
                _ => format!("{}", v as f64 / 4.0),
            },
            Ty::Dec => format!("{}{}.{:04}", if v < 0 { "-" } else { "" }, a, (a * 37) % 10000),
            Ty::Str | Ty::LcStr => s(a),
            Ty::FStr => chdriver::lit(&"abcd"[..a % 5]),
            Ty::NI32 => if v < -35 { "NULL".into() } else { v.to_string() },
            Ty::LcNStr => if v < -35 { "NULL".into() } else { s(a) },
            Ty::ArrI32 => format!("[{}]", (0..a % 4).map(|i| (v + i as i64).to_string()).collect::<Vec<_>>().join(", ")),
            Ty::ArrNStr => format!("[{}]", (0..a % 4).map(|i| if i == 1 { "NULL".into() } else { s(a + i) }).collect::<Vec<_>>().join(", ")),
            Ty::MapSI => format!("{{{}}}", (0..a % 3).map(|i| format!("'k{i}': {}", v * 3 + i as i64)).collect::<Vec<_>>().join(", ")),
            Ty::Tup => format!("({v}, {})", s(a)),
            Ty::Json | Ty::JsonLim => {
                let j = match a % 5 {
                    0 => "{}".to_string(),
                    1 => format!("{{\"a\": {{\"b\": {a}}}}}"),
                    2 => format!("{{\"a\": {{\"b\": {a}, \"c\": \"s{v}\"}}, \"arr\": [1, {a}]}}"),
                    3 => format!("{{\"x\": {v}, \"y\": [{{\"z\": {a}}}]}}"),
                    _ => format!("{{\"a\": {{\"b\": {a}}}, \"k{}\": {v}}}", a % 7),
                };
                chdriver::lit(&j)
            }
            Ty::Variant => match a % 4 {
                0 => "NULL".into(),
                1 => format!("{}::Int64", v),
                2 => format!("{}::String", s(a)),
                _ => format!("[{v}]::Array(Int32)"),
            },
            Ty::Dynamic => match a % 5 {
                0 => "NULL".into(),
                1 => format!("{}::Int64", v),
                2 => format!("{}::String", s(a)),
                3 => format!("[{v}]::Array(Int32)"),
                _ => format!("{}::Float64", v as f64 / 2.0),
            },
            Ty::DT64 => format!("'2024-01-{:02} 10:{:02}:{:02}.{:03}'", 1 + a % 28, a % 60, (a * 7) % 60, (a * 13) % 1000),
            Ty::Enum => ["'a'", "'b'", "'c'"][a % 3].into(),
            Ty::Uuid => format!("'00000000-0000-0000-0000-{:012x}'", a * 7919),
            Ty::Bool => if v % 2 == 0 { "true".into() } else { "false".into() },
            Ty::Date32 => format!("'{}-03-15'", 1900 + a * 3),
            Ty::Ip4 => format!("'10.0.{}.{}'", a % 256, (a * 7) % 256),
        }
    }

    /// expression of `number` for bulk inserts
    pub fn bulk(self) -> String {
        match self {
            Ty::I64 => "toInt64(number * 7919 % 1000) - 500".into(),
            Ty::U32 => "toUInt32(number % 1000 + 1)".into(),
            Ty::I32 => "toInt32(number % 100) + 1".into(),
            Ty::F64 => "number / 8".into(),
            Ty::Dec => "toDecimal64(number % 1000 / 8, 4)".into(),
            Ty::Str | Ty::LcStr => "toString(number % 97)".into(),
            Ty::FStr => "toFixedString(toString(number % 100), 4)".into(),
            Ty::NI32 => "if(number % 5 = 0, NULL, toInt32(number % 50))".into(),
            Ty::LcNStr => "if(number % 7 = 0, NULL, toString(number % 10))".into(),
            Ty::ArrI32 => "arrayMap(x -> toInt32(x), range(number % 4))".into(),
            Ty::ArrNStr => "arrayMap(x -> if(x = 1, NULL, toString(x)), range(number % 3))".into(),
            Ty::MapSI => "map('a', toInt64(number), 'b', toInt64(number % 3))".into(),
            Ty::Tup => "tuple(toInt32(number % 10), toString(number))".into(),
            Ty::Json | Ty::JsonLim => "concat('{\"a\":{\"b\":', toString(number % 10), '},\"k', toString(number % 3), '\":\"', toString(number % 5), '\"}')".into(),
            Ty::Variant => "multiIf(number % 3 = 0, CAST(toInt64(number) AS Variant(Int64, String, Array(Int32))), number % 3 = 1, CAST(concat('s', toString(number)) AS Variant(Int64, String, Array(Int32))), CAST([toInt32(number)] AS Variant(Int64, String, Array(Int32))))".into(),
            Ty::Dynamic => "multiIf(number % 3 = 0, toInt64(number)::Dynamic, number % 3 = 1, concat('s', toString(number))::Dynamic, (number / 2)::Dynamic)".into(),
            Ty::DT64 => "toDateTime64('2024-01-01 00:00:00', 3, 'UTC') + toIntervalMillisecond(number * 1001)".into(),
            Ty::Enum => "CAST(['a', 'b', 'c'][number % 3 + 1] AS Enum8('a' = 1, 'b' = 2, 'c' = 3))".into(),
            Ty::Uuid => "toUUID(concat('00000000-0000-0000-0000-', leftPad(lower(hex(toUInt32(number))), 12, '0')))".into(),
            Ty::Bool => "number % 2 = 0".into(),
            Ty::Date32 => "toDate32('1950-01-01') + number % 1000".into(),
            Ty::Ip4 => "toIPv4(toUInt32(number))".into(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Table {
    pub eng: Eng,
    pub cols: Vec<Ty>,
    pub partitioned: bool,
    pub ttl: bool,
    /// 0: none, 1: normal projection, 2: aggregate projection (plain MergeTree only)
    pub projection: u8,
    /// skip index: column, type (0 minmax, 1 set, 2 bloom_filter)
    pub index: Option<(usize, u8)>,
    pub granularity: u32,
    pub wide: bool,
    pub sparse: bool,
    /// block number/offset columns: lightweight UPDATE (patch parts) allowed
    pub patch: bool,
    /// column codecs on the value columns (MergeTree family)
    #[serde(default)]
    pub codecs: bool,
    /// MATERIALIZED and ALIAS columns and a column comment (MergeTree family and Memory)
    #[serde(default)]
    pub derived: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Row {
    pub k: u32,
    pub vals: Vec<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum Cond {
    Key(u32),
    Part(u8),
    KMod(u8, u8),
}

impl Cond {
    pub fn sql(self) -> String {
        match self {
            Cond::Key(k) => format!("k = {k}"),
            Cond::Part(p) => format!("p = {p}"),
            Cond::KMod(m, r) => format!("k % {m} = {r}"),
        }
    }
    /// does a key match (all rows of a key share p)
    pub fn matches(self, k: u32) -> bool {
        match self {
            Cond::Key(x) => k == x,
            Cond::Part(p) => part_of(k) == p as u32,
            Cond::KMod(m, r) => k % m as u32 == r as u32,
        }
    }
}

pub fn part_of(k: u32) -> u32 { k % 4 }

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Op {
    Insert { t: usize, rows: Vec<Row> },
    Bulk { t: usize, n: u32 },
    /// lightweight DELETE FROM
    Delete { t: usize, cond: Cond },
    /// ALTER TABLE DELETE; `sync` waits (mutations_sync = 2), otherwise it is in flight at the next backup
    AlterDelete { t: usize, cond: Cond, sync: bool },
    AlterUpdate { t: usize, col: usize, seed: i64, cond: Cond, sync: bool },
    /// lightweight UPDATE: patch parts
    Update { t: usize, col: usize, seed: i64, cond: Cond },
    Optimize { t: usize },
    DropPartition { t: usize, p: u8 },
    Truncate { t: usize },
    AddColumn { t: usize, ty: Ty },
    DropColumn { t: usize },
}

impl Op {
    pub fn table(&self) -> usize {
        match self {
            Op::Insert { t, .. }
            | Op::Bulk { t, .. }
            | Op::Delete { t, .. }
            | Op::AlterDelete { t, .. }
            | Op::AlterUpdate { t, .. }
            | Op::Update { t, .. }
            | Op::Optimize { t }
            | Op::DropPartition { t, .. }
            | Op::Truncate { t }
            | Op::AddColumn { t, .. }
            | Op::DropColumn { t } => *t,
        }
    }
    pub fn label(&self) -> &'static str {
        match self {
            Op::Insert { .. } => "insert",
            Op::Bulk { .. } => "bulk",
            Op::Delete { .. } => "lightweight_delete",
            Op::AlterDelete { sync: false, .. } | Op::AlterUpdate { sync: false, .. } => "mutation_in_flight",
            Op::AlterDelete { .. } => "alter_delete",
            Op::AlterUpdate { .. } => "alter_update",
            Op::Update { .. } => "patch_update",
            Op::Optimize { .. } => "optimize",
            Op::DropPartition { .. } => "drop_partition",
            Op::Truncate { .. } => "truncate",
            Op::AddColumn { .. } => "add_column",
            Op::DropColumn { .. } => "drop_column",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Fmt {
    Dir,
    Zip,
    Tar,
    TarGz,
    TarZst,
    TarXz,
    TarBz2,
}

impl Fmt {
    pub fn ext(self) -> &'static str {
        match self {
            Fmt::Dir => "",
            Fmt::Zip => ".zip",
            Fmt::Tar => ".tar",
            Fmt::TarGz => ".tar.gz",
            Fmt::TarZst => ".tar.zst",
            Fmt::TarXz => ".tar.xz",
            Fmt::TarBz2 => ".tar.bz2",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BSet {
    /// zip compression method and level
    pub zip_method: Option<(String, i8)>,
    pub password: bool,
    pub dedup_files: Option<bool>,
    pub packed: bool,
    pub checksum_names: bool,
    pub async_backup: bool,
    pub async_restore: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Scope {
    /// BACKUP DATABASE, RESTORE DATABASE AS
    Database,
    /// BACKUP TABLE ..., RESTORE TABLE ... AS into a new database
    Tables,
    /// BACKUP DATABASE, RESTORE TABLE ... AS of the tables only
    DatabaseToTables,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StructOnly {
    No,
    Backup,
    Restore,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Case {
    pub tables: Vec<Table>,
    pub view: Option<usize>,
    /// materialized view over table i, with a TO target table
    pub mv: Option<(usize, bool)>,
    pub dict: bool,
    /// steps[i]: operations, then backup i
    pub steps: Vec<Vec<Op>>,
    pub incremental: bool,
    pub scope: Scope,
    pub file: bool,
    pub fmt: Fmt,
    pub bset: BSet,
    /// partitions in BACKUP (table scope) and in RESTORE
    pub bparts: Option<Vec<u8>>,
    pub rparts: Option<Vec<u8>>,
    pub struct_only: StructOnly,
    /// EXCEPT DATA FROM TABLE t_i (database scope)
    pub except_data: Option<usize>,
    /// RESTORE again into the restored table with allow_non_empty_tables = 1
    pub non_empty: bool,
    /// source and backups on the previous version server
    pub xver: bool,
    /// after the other restores: drop the source database and restore the last backup point under its own name
    #[serde(default)]
    pub inplace: bool,
    /// a Distributed and a Merge table over table i (database scope)
    #[serde(default)]
    pub proxies: Option<usize>,
    /// table scopes: create the destination tables before RESTORE (restore into existing empty tables)
    #[serde(default)]
    pub precreate: bool,
    /// table scope: backup_create_database_for_tables = 1 and RESTORE creates the destination database
    #[serde(default)]
    pub create_db: bool,
    /// CHECK TABLE on the source and restored MergeTree tables (slow: in a part of the cases)
    #[serde(default)]
    pub check_table: bool,
}

// ---------------------------------------------------------------- generation

fn wpick<T: Copy>(g: &mut Source, xs: &[(u32, T)]) -> T {
    let total: u32 = xs.iter().map(|x| x.0).sum();
    let mut r = g.int(0..=total - 1);
    for &(w, x) in xs {
        if r < w {
            return x;
        }
        r -= w;
    }
    xs[0].1
}

pub fn gen_table(g: &mut Source) -> Table {
    let eng = wpick(g, ENGS);
    let cols: Vec<Ty> = match eng {
        Eng::Summing => (0..g.int(1..=3usize)).map(|_| *g.pick(SUM_TYS)).collect(),
        Eng::Aggregating => vec![Ty::I64, Ty::Str, Ty::I64, Ty::I64],
        Eng::Collapsing | Eng::VCollapsing => vec![Ty::I64, Ty::Str],
        Eng::Set => vec![],
        Eng::Join => vec![*g.pick(&[Ty::Str, Ty::I64, Ty::NI32, Ty::ArrI32])],
        // the Log engines do not support columns with dynamic structure (ILLEGAL_COLUMN), nor Variant
        Eng::Log | Eng::TinyLog | Eng::StripeLog => (0..g.int(0..=4usize))
            .map(|_| *g.pick(TYS))
            .filter(|t| !matches!(t, Ty::Json | Ty::JsonLim | Ty::Dynamic | Ty::Variant))
            .collect(),
        _ => (0..g.int(0..=4usize)).map(|_| *g.pick(TYS)).collect(),
    };
    let mt = eng.is_mt();
    let projection = if eng == Eng::MT && g.bool_with(0.3) { g.int(1..=2u8) } else { 0 };
    let idx_cols: Vec<usize> = cols.iter().enumerate().filter(|(_, t)| IDX_TYS.contains(t)).map(|(i, _)| i).collect();
    let index = if mt && !eng.collapsing() && eng != Eng::Aggregating && !idx_cols.is_empty() && g.bool_with(0.35) {
        let c = *g.pick(&idx_cols);
        let kind = if matches!(cols[c], Ty::DT64 | Ty::Date32) { g.int(0..=1u8) } else { g.int(0..=2u8) };
        Some((c, kind))
    } else {
        None
    };
    Table {
        eng,
        cols,
        partitioned: mt && g.bool_with(0.6),
        ttl: mt && g.bool_with(0.25),
        projection,
        index,
        granularity: if mt { *g.pick(&[8192, 8192, 3, 2, 1]) } else { 8192 },
        wide: mt && g.bool_with(0.5),
        sparse: mt && g.bool_with(0.3),
        patch: mt && matches!(eng, Eng::MT | Eng::Replacing | Eng::ReplacingDel) && g.bool_with(0.35),
        codecs: mt && g.bool_with(0.25),
        derived: (mt || eng == Eng::Memory) && g.bool_with(0.25),
    }
}

fn gen_row(g: &mut Source, t: &Table, k_hi: u32) -> Row {
    let k = g.int(0..=k_hi);
    let n = match t.eng {
        Eng::Set => 0,
        Eng::Aggregating => 4,
        Eng::Collapsing | Eng::VCollapsing => 2,
        _ => t.cols.len(),
    };
    let vals = (0..n)
        .map(|_| if g.bool_with(0.1) { *g.pick(&[-50i64, 50, -49, 49, -48, -40, 0]) } else { g.int(-30i64..=30) })
        .collect();
    Row { k, vals }
}

fn gen_cond(g: &mut Source) -> Cond {
    match g.int(0..=2u8) {
        0 => Cond::Key(g.int(0..=20u32)),
        1 => Cond::Part(g.int(0..=3u8)),
        _ => {
            let m = g.int(2..=5u8);
            Cond::KMod(m, g.int(0..=m - 1))
        }
    }
}

/// value columns that an UPDATE may set: not in a skip index (keeps it simple) and engine allows it
fn updatable(t: &Table) -> Vec<usize> {
    match t.eng {
        Eng::MT | Eng::Replacing | Eng::ReplacingDel | Eng::Summing | Eng::Memory => (0..t.cols.len()).collect(),
        _ => vec![],
    }
}

pub fn gen_op(g: &mut Source, c: &Case, step: usize) -> Op {
    let t = g.int(0..=c.tables.len() - 1);
    let tb = &c.tables[t];
    let e = tb.eng;
    let k_hi = if g.bool_with(0.3) { 3 } else { 30 };
    let mut choices: Vec<(u32, u8)> = vec![(10, 0), (2, 1)];
    if e.is_mt() || e == Eng::Memory {
        if e.is_mt() {
            choices.push((3, 2)); // lightweight delete
            choices.push((2, 6)); // optimize
            if tb.partitioned {
                choices.push((1, 7));
            }
        }
        choices.push((2, 3)); // alter delete
        if !updatable(tb).is_empty() {
            choices.push((3, 4));
            if tb.patch {
                choices.push((4, 5));
            }
        }
    }
    if !matches!(e, Eng::Set | Eng::Join) {
        choices.push((1, 8)); // truncate
    }
    if matches!(e, Eng::MT | Eng::Replacing | Eng::ReplacingDel | Eng::Memory) {
        choices.push((1, 9)); // add column
        if !tb.cols.is_empty() {
            choices.push((1, 10)); // drop the last column
        }
    }
    let _ = step;
    match wpick(g, &choices) {
        0 => {
            let n = if g.bool_with(0.2) { g.int(0..=2usize) } else { g.int(1..=12usize) };
            Op::Insert { t, rows: (0..n).map(|_| gen_row(g, tb, k_hi)).collect() }
        }
        1 => Op::Bulk { t, n: *g.pick(&[10u32, 100, 1000, 9000, 20000]) },
        2 => Op::Delete { t, cond: gen_cond(g) },
        3 => Op::AlterDelete { t, cond: gen_cond(g), sync: g.bool_with(0.5) },
        4 => {
            let u = updatable(tb);
            Op::AlterUpdate { t, col: *g.pick(&u), seed: g.int(-30i64..=30), cond: gen_cond(g), sync: g.bool_with(0.5) }
        }
        5 => {
            let u = updatable(tb);
            Op::Update { t, col: *g.pick(&u), seed: g.int(-30i64..=30), cond: gen_cond(g) }
        }
        6 => Op::Optimize { t },
        7 => Op::DropPartition { t, p: g.int(0..=3u8) },
        8 => Op::Truncate { t },
        9 => Op::AddColumn { t, ty: *g.pick(&[Ty::I64, Ty::Str, Ty::NI32, Ty::ArrI32, Ty::LcStr]) },
        _ => Op::DropColumn { t },
    }
}

pub fn gen_case(g: &mut Source, xver_ok: bool) -> Case {
    let nt = if g.bool_with(0.4) { 1 } else { g.int(2..=4usize) };
    let tables: Vec<Table> = (0..nt).map(|_| gen_table(g)).collect();
    let view_src: Vec<usize> = (0..nt).filter(|&i| tables[i].eng.raw_canonical() && !tables[i].ttl).collect();
    let mv_src: Vec<usize> = (0..nt).filter(|&i| !matches!(tables[i].eng, Eng::Set | Eng::Join)).collect();
    let view = if !view_src.is_empty() && g.bool_with(0.3) { Some(*g.pick(&view_src)) } else { None };
    let mv = if !mv_src.is_empty() && g.bool_with(0.3) { Some((*g.pick(&mv_src), g.bool())) } else { None };
    let dict = g.bool_with(0.25);
    let nsteps = if g.bool_with(0.55) { 1 } else { g.int(2..=4usize) };
    let mut c = Case {
        tables,
        view,
        mv,
        dict,
        steps: vec![],
        incremental: nsteps > 1 && g.bool_with(0.75),
        scope: wpick(g, &[(6, Scope::Database), (3, Scope::Tables), (1, Scope::DatabaseToTables)]),
        file: g.bool(),
        fmt: wpick(g, &[(8, Fmt::Dir), (4, Fmt::Zip), (2, Fmt::Tar), (1, Fmt::TarGz), (1, Fmt::TarZst), (1, Fmt::TarXz), (1, Fmt::TarBz2)]),
        bset: BSet {
            zip_method: None,
            password: false,
            dedup_files: if g.bool_with(0.3) { Some(g.bool()) } else { None },
            packed: g.bool_with(0.15),
            checksum_names: g.bool_with(0.15),
            async_backup: g.bool_with(0.2),
            async_restore: g.bool_with(0.2),
        },
        bparts: None,
        rparts: None,
        struct_only: StructOnly::No,
        except_data: None,
        non_empty: false,
        xver: xver_ok && g.bool_with(0.2),
        inplace: false,
        proxies: None,
        precreate: false,
        create_db: false,
        check_table: false,
    };
    c.check_table = g.bool_with(0.3);
    if c.scope != Scope::Database {
        c.precreate = g.bool_with(0.3);
    }
    if c.scope == Scope::Tables && !c.precreate {
        c.create_db = g.bool_with(0.3);
    }

    c.inplace = c.scope == Scope::Database && g.bool_with(0.25);
    let proxy_src: Vec<usize> = (0..nt).filter(|&i| !matches!(c.tables[i].eng, Eng::Set | Eng::Join)).collect();
    if c.scope == Scope::Database && !proxy_src.is_empty() && g.bool_with(0.2) {
        c.proxies = Some(*g.pick(&proxy_src));
    }
    if c.fmt == Fmt::Zip {
        if g.bool_with(0.4) {
            c.bset.zip_method = Some((g.pick(&["store", "deflate", "bzip2", "lzma", "zstd", "xz"]).to_string(), *g.pick(&[-1i8, 1, 3, 9])));
        }
        c.bset.password = g.bool_with(0.3);
    }
    let part_tables: Vec<usize> = (0..nt).filter(|&i| c.tables[i].eng.is_mt() && c.tables[i].partitioned).collect();
    if !part_tables.is_empty() && g.bool_with(0.3) {
        let ps: Vec<u8> = (0..4u8).filter(|_| g.bool()).collect();
        let ps = if ps.is_empty() { vec![g.int(0..=3u8)] } else { ps };
        if c.scope == Scope::Tables && g.bool() {
            c.bparts = Some(ps);
        } else if c.scope != Scope::Database {
            c.rparts = Some(ps);
        }
    }
    if nsteps == 1 && g.bool_with(0.12) {
        c.struct_only = if g.bool() { StructOnly::Backup } else { StructOnly::Restore };
    }
    if c.scope == Scope::Database && g.bool_with(0.12) {
        c.except_data = Some(g.int(0..=nt - 1));
    }
    c.non_empty = g.bool_with(0.15);
    // packed backups are only written to directories (BAD_ARGUMENTS for an archive destination)
    if c.fmt != Fmt::Dir {
        c.bset.packed = false;
    }
    // RESTORE DATABASE from a table backup has no per-table PARTITIONS
    if c.create_db {
        c.rparts = None;
    }
    // packed backups need deduplicate_files (BAD_ARGUMENTS otherwise)
    if c.bset.packed && c.bset.dedup_files == Some(false) {
        c.bset.dedup_files = None;
    }
    // the previous version does not know these settings and clauses
    if c.xver {
        c.create_db = false;
        c.bset.packed = false;
        c.bset.checksum_names = false;
        c.except_data = None;
    }
    for s in 0..nsteps {
        let n = if s == 0 { g.int(1..=7usize) } else { g.int(1..=5usize) };
        let ops: Vec<Op> = (0..n).map(|_| gen_op(g, &c, s)).collect();
        c.steps.push(ops);
    }
    c
}

// ---------------------------------------------------------------- shrinking

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    // whole tables (renumber ops and references)
    if c.tables.len() > 1 {
        for i in 0..c.tables.len() {
            if let Some(d) = remove_table(c, i) {
                visit(d)?;
            }
        }
    }
    if c.view.is_some() { visit(Case { view: None, ..c.clone() })?; }
    if c.proxies.is_some() { visit(Case { proxies: None, ..c.clone() })?; }
    if c.inplace { visit(Case { inplace: false, ..c.clone() })?; }
    if c.precreate { visit(Case { precreate: false, ..c.clone() })?; }
    if c.create_db { visit(Case { create_db: false, ..c.clone() })?; }
    if c.check_table { visit(Case { check_table: false, ..c.clone() })?; }
    if c.mv.is_some() { visit(Case { mv: None, ..c.clone() })?; }
    if c.dict { visit(Case { dict: false, ..c.clone() })?; }
    if c.non_empty { visit(Case { non_empty: false, ..c.clone() })?; }
    if c.except_data.is_some() { visit(Case { except_data: None, ..c.clone() })?; }
    if c.struct_only != StructOnly::No { visit(Case { struct_only: StructOnly::No, ..c.clone() })?; }
    if c.bparts.is_some() { visit(Case { bparts: None, ..c.clone() })?; }
    if c.rparts.is_some() { visit(Case { rparts: None, ..c.clone() })?; }
    // backup points: drop the last ones, merge a step into the next one
    let n = c.steps.len();
    if n > 1 {
        let mut d = c.clone();
        d.steps.truncate(n - 1);
        visit(d)?;
        for i in 0..n - 1 {
            let mut d = c.clone();
            let ops = d.steps.remove(i);
            d.steps[i].splice(0..0, ops);
            visit(d)?;
        }
        if c.incremental { visit(Case { incremental: false, ..c.clone() })?; }
    }
    // settings and destination
    let b = &c.bset;
    if b.async_backup { visit(Case { bset: BSet { async_backup: false, ..b.clone() }, ..c.clone() })?; }
    if b.async_restore { visit(Case { bset: BSet { async_restore: false, ..b.clone() }, ..c.clone() })?; }
    if b.packed { visit(Case { bset: BSet { packed: false, ..b.clone() }, ..c.clone() })?; }
    if b.checksum_names { visit(Case { bset: BSet { checksum_names: false, ..b.clone() }, ..c.clone() })?; }
    if b.dedup_files.is_some() { visit(Case { bset: BSet { dedup_files: None, ..b.clone() }, ..c.clone() })?; }
    if b.password { visit(Case { bset: BSet { password: false, ..b.clone() }, ..c.clone() })?; }
    if b.zip_method.is_some() { visit(Case { bset: BSet { zip_method: None, ..b.clone() }, ..c.clone() })?; }
    if c.fmt != Fmt::Dir {
        visit(Case { fmt: Fmt::Dir, bset: BSet { password: false, zip_method: None, ..b.clone() }, ..c.clone() })?;
    }
    if c.file { visit(Case { file: false, ..c.clone() })?; }
    if c.scope != Scope::Database && c.rparts.is_none() && c.bparts.is_none() {
        visit(Case { scope: Scope::Database, ..c.clone() })?;
    }
    // operations
    for s in 0..n {
        for i in 0..c.steps[s].len() {
            let mut d = c.clone();
            d.steps[s].remove(i);
            visit(d)?;
        }
    }
    for s in 0..n {
        for i in 0..c.steps[s].len() {
            match &c.steps[s][i] {
                Op::Insert { t, rows } if rows.len() > 1 => {
                    let h = rows.len() / 2;
                    for part in [&rows[..h], &rows[h..]] {
                        let mut d = c.clone();
                        d.steps[s][i] = Op::Insert { t: *t, rows: part.to_vec() };
                        visit(d)?;
                    }
                    for j in 0..rows.len() {
                        let mut d = c.clone();
                        let mut r = rows.clone();
                        r.remove(j);
                        d.steps[s][i] = Op::Insert { t: *t, rows: r };
                        visit(d)?;
                    }
                }
                Op::Bulk { t, n } if *n > 10 => {
                    let mut d = c.clone();
                    d.steps[s][i] = Op::Bulk { t: *t, n: n / 10 };
                    visit(d)?;
                }
                Op::AlterDelete { t, cond, sync: false } => {
                    let mut d = c.clone();
                    d.steps[s][i] = Op::AlterDelete { t: *t, cond: *cond, sync: true };
                    visit(d)?;
                }
                Op::AlterUpdate { t, col, seed, cond, sync: false } => {
                    let mut d = c.clone();
                    d.steps[s][i] = Op::AlterUpdate { t: *t, col: *col, seed: *seed, cond: *cond, sync: true };
                    visit(d)?;
                }
                _ => {}
            }
        }
    }
    // table features
    for i in 0..c.tables.len() {
        let t = &c.tables[i];
        let try_t = |nt: Table, visit: &mut dyn FnMut(Case) -> ControlFlow<()>| {
            let mut d = c.clone();
            d.tables[i] = nt;
            visit(d)
        };
        if t.projection != 0 { try_t(Table { projection: 0, ..t.clone() }, visit)?; }
        if t.index.is_some() { try_t(Table { index: None, ..t.clone() }, visit)?; }
        if t.ttl { try_t(Table { ttl: false, ..t.clone() }, visit)?; }
        if t.sparse { try_t(Table { sparse: false, ..t.clone() }, visit)?; }
        if t.partitioned && c.bparts.is_none() && c.rparts.is_none() { try_t(Table { partitioned: false, ..t.clone() }, visit)?; }
        if t.granularity != 8192 { try_t(Table { granularity: 8192, ..t.clone() }, visit)?; }
        if t.wide { try_t(Table { wide: false, ..t.clone() }, visit)?; }
        if t.codecs { try_t(Table { codecs: false, ..t.clone() }, visit)?; }
        if t.derived { try_t(Table { derived: false, ..t.clone() }, visit)?; }
        if t.patch && !c.steps.iter().flatten().any(|o| matches!(o, Op::Update { t: x, .. } if *x == i)) {
            try_t(Table { patch: false, ..t.clone() }, visit)?;
        }
        // value columns of free-form engines
        if matches!(t.eng, Eng::MT | Eng::Replacing | Eng::ReplacingDel | Eng::Summing | Eng::Log | Eng::TinyLog | Eng::StripeLog | Eng::Memory) {
            for j in 0..t.cols.len() {
                if t.eng == Eng::Summing && t.cols.len() == 1 {
                    break;
                }
                if let Some(d) = remove_column(c, i, j) {
                    visit(d)?;
                }
            }
        }
    }
    ControlFlow::Continue(())
}

fn remove_table(c: &Case, i: usize) -> Option<Case> {
    let mut d = c.clone();
    d.tables.remove(i);
    let fix = |x: usize| if x > i { x - 1 } else { x };
    if let Some(v) = d.view {
        if v == i { d.view = None } else { d.view = Some(fix(v)) }
    }
    if let Some(v) = d.proxies {
        if v == i { d.proxies = None } else { d.proxies = Some(fix(v)) }
    }
    if let Some((m, to)) = d.mv {
        if m == i { d.mv = None } else { d.mv = Some((fix(m), to)) }
    }
    if let Some(e) = d.except_data {
        if e == i { d.except_data = None } else { d.except_data = Some(fix(e)) }
    }
    for s in d.steps.iter_mut() {
        s.retain(|o| o.table() != i);
        for o in s.iter_mut() {
            set_table(o, fix(o.table()));
        }
    }
    Some(d)
}

fn set_table(o: &mut Op, v: usize) {
    match o {
        Op::Insert { t, .. }
        | Op::Bulk { t, .. }
        | Op::Delete { t, .. }
        | Op::AlterDelete { t, .. }
        | Op::AlterUpdate { t, .. }
        | Op::Update { t, .. }
        | Op::Optimize { t }
        | Op::DropPartition { t, .. }
        | Op::Truncate { t }
        | Op::AddColumn { t, .. }
        | Op::DropColumn { t } => *t = v,
    }
}

/// remove value column j of table i when no ALTER changes the column list of the table
fn remove_column(c: &Case, i: usize, j: usize) -> Option<Case> {
    if c.steps.iter().flatten().any(|o| o.table() == i && matches!(o, Op::AddColumn { .. } | Op::DropColumn { .. })) {
        return None;
    }
    let mut d = c.clone();
    let t = &mut d.tables[i];
    t.cols.remove(j);
    match t.index {
        Some((x, _)) if x == j => t.index = None,
        Some((x, k)) if x > j => t.index = Some((x - 1, k)),
        _ => {}
    }
    for s in d.steps.iter_mut() {
        s.retain(|o| !(o.table() == i && matches!(o, Op::AlterUpdate { col, .. } | Op::Update { col, .. } if *col == j)));
        for o in s.iter_mut() {
            if o.table() != i {
                continue;
            }
            match o {
                Op::Insert { rows, .. } => rows.iter_mut().for_each(|r| {
                    r.vals.remove(j);
                }),
                Op::AlterUpdate { col, .. } | Op::Update { col, .. } if *col > j => *col -= 1,
                _ => {}
            }
        }
    }
    Some(d)
}

/// value columns of each table at each point: the column types after the ALTERs of the previous operations
pub fn columns_after(c: &Case, upto_step: usize, upto_op: usize) -> Vec<Vec<Ty>> {
    let mut cols: Vec<Vec<Ty>> = c.tables.iter().map(|t| t.cols.clone()).collect();
    for (s, ops) in c.steps.iter().enumerate() {
        for (i, o) in ops.iter().enumerate() {
            if s > upto_step || (s == upto_step && i >= upto_op) {
                return cols;
            }
            match o {
                Op::AddColumn { t, ty } => cols[*t].push(*ty),
                Op::DropColumn { t } => {
                    cols[*t].pop();
                }
                _ => {}
            }
        }
    }
    cols
}

/// counts of each construct, for the stats
pub fn constructs(c: &Case) -> BTreeMap<String, u64> {
    let mut m = BTreeMap::new();
    let mut inc = |k: String| *m.entry(k).or_default() += 1;
    for t in &c.tables {
        inc(format!("engine_{}", t.eng.label()));
        for ty in &t.cols {
            inc(format!("type_{:?}", ty));
        }
        if t.projection != 0 { inc(format!("projection_{}", t.projection)); }
        if t.index.is_some() { inc("skip_index".into()); }
        if t.ttl { inc("ttl".into()); }
        if t.sparse { inc("sparse".into()); }
        if t.codecs { inc("codecs".into()); }
        if t.derived { inc("materialized_alias_columns".into()); }
        if t.eng.is_mt() { inc(if t.wide { "wide".into() } else { "compact".into() }); }
        if t.partitioned { inc("partitioned".into()); }
        if t.patch { inc("patch_columns".into()); }
    }
    for o in c.steps.iter().flatten() {
        inc(format!("op_{}", o.label()));
    }
    if c.view.is_some() { inc("view".into()); }
    if let Some((_, to)) = c.mv { inc(if to { "mv_to".into() } else { "mv_inner".into() }); }
    if c.dict { inc("dictionary".into()); }
    inc(format!("steps_{}", c.steps.len()));
    if c.incremental { inc("incremental".into()); }
    inc(format!("scope_{:?}", c.scope));
    inc(format!("dest_{}_{:?}", if c.file { "file" } else { "disk" }, c.fmt));
    if let Some((m, _)) = &c.bset.zip_method { inc(format!("zip_{m}")); }
    if c.bset.password { inc("password".into()); }
    if let Some(d) = c.bset.dedup_files { inc(format!("deduplicate_files_{}", d as u8)); }
    if c.bset.packed { inc("packed".into()); }
    if c.bset.checksum_names { inc("checksum_names".into()); }
    if c.bset.async_backup { inc("async_backup".into()); }
    if c.bset.async_restore { inc("async_restore".into()); }
    if c.bparts.is_some() { inc("backup_partitions".into()); }
    if c.rparts.is_some() { inc("restore_partitions".into()); }
    if c.struct_only != StructOnly::No { inc(format!("structure_only_{:?}", c.struct_only)); }
    if c.except_data.is_some() { inc("except_data".into()); }
    if c.non_empty { inc("allow_non_empty_tables".into()); }
    if c.xver { inc("cross_version".into()); }
    if c.precreate { inc("restore_into_existing_tables".into()); }
    if c.create_db { inc("backup_create_database_for_tables".into()); }
    if c.inplace { inc("restore_in_place".into()); }
    if c.proxies.is_some() { inc("distributed_merge".into()); }
    m
}
