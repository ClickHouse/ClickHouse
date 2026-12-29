//! p12_backup: property-based testing of ClickHouse `BACKUP` / `RESTORE`.
//!
//!   p12_backup search <seed> <secs> <out>
//!   p12_backup repro <case.sql>          (exit 1 = the saved failure still reproduces, 0 = it does not)
//!   p12_backup sample <seed> <n>         (print generated cases, dry run)
//!
//! Server: number 12 (`CH_SERVER` overrides; HTTP 18112, TCP 19112). The previous version runs as server 62
//! (N + 50) for the cross-version property. The harness installs `config.d/p12_backups.xml` on both: a local
//! disk `p12_backups` and `backups.allowed_path`, both under `srv/12/backups/`. Every backup a case makes is
//! deleted by its exact path after the case.
//!
//! Environment: `EPHYRA_HOME`, `EPHYRA_SRV`, `CLICKHOUSE_BIN` (via `chdriver`), `CH_SERVER`, and
//! `CLICKHOUSE_PREV_BIN` (the previous release; the cross-version property is skipped when it is unset).
//!
//! Properties (sources: docs/concepts/features/backup-restore/{overview,local-disk,restore-settings}.mdx and
//! docs/snippets/_generic_settings.mdx; and the universal rules: no LOGICAL_ERROR, no crash, no data loss):
//! 1. Round trip. A source database (MergeTree family: plain, Replacing (with is_deleted), Summing,
//!    Aggregating, Collapsing, VersionedCollapsing; partitions, projections, skip indexes, TTL, compact and wide
//!    parts, sparse serialization, Nullable/LowCardinality/Array/Map/Tuple/JSON/Variant/Dynamic columns,
//!    lightweight deletes, patch parts from lightweight UPDATE, mutations in flight; Log, TinyLog, StripeLog,
//!    Memory, Set, Join; a view, a materialized view and a dictionary) backed up with `BACKUP DATABASE` or
//!    `BACKUP TABLE` to `Disk` or `File` (directory, zip, tar, compressed tar) and restored `AS` a new name into
//!    a new database gives the same data (merge-invariant canonical reads: FINAL where the engine needs it,
//!    sums of sign for collapsing engines, rows compared as multisets) and the same `SHOW CREATE` modulo the
//!    database name.
//! 2. Incremental and partial. A chain of 2-4 backups with `base_backup`, with data changes between them,
//!    restores each point exactly; `PARTITIONS` in BACKUP or RESTORE restores exactly those partitions.
//! 3. Settings. `structure_only` (in BACKUP or RESTORE) restores empty objects with the same definitions;
//!    `EXCEPT DATA FROM TABLE` restores that table empty; `allow_non_empty_tables` appends the backup rows to the
//!    existing rows; `compression_method`/`compression_level`/`password` (zip), `deduplicate_files`,
//!    `backup_use_packed_format`, `data_file_name_generator` do not change what is restored; ASYNC backups and
//!    restores polled in `system.backups` reach a final state. Also: restore into existing empty tables, RESTORE
//!    DATABASE from a table backup made with `backup_create_database_for_tables`, and an in-place restore under
//!    the original name after the source database is dropped. Restored MergeTree tables pass `CHECK TABLE`.
//! 4. Cross version (only with `CLICKHOUSE_PREV_BIN`): backups made by the previous version (server 62)
//!    restore on the version under test with the same data.
//! 5. Always: no LOGICAL_ERROR, no crash, no hang, no backup that reports success and cannot be restored.
//!
//! Masked (counted in stats.json `masked`): the database argument of a restored `Distributed` table is not
//! renamed by `RESTORE ... AS` (`DDLRenamingVisitor::visitTableEngine` renames only Merge, Dictionary and
//! Overlay arguments; a Distributed table names tables on the shards), so its expected definition keeps the
//! source database name and its data is not read.
//!
//! Signatures: `<property>_data__<feature>` (property: roundtrip, incremental, partial, structure_only,
//! except_data, non_empty, in_place, crossver; feature: the most specific operation or table feature of the
//! shrunk case, e.g. `mutation_in_flight`, `patch_update`, `set`), `<property>_create__<object>`,
//! `backup_failed__<error code>`, `restore_failed__<error code>`, `logical_error__<words>`, `crash`, `hang`.
mod gen;

use chdriver::{msg_words, Ch, ChErr};
use ephyra::{Config, GenExt, Run, Source};
use gen::*;
use serde::{Deserialize, Serialize};
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::rc::Rc;
use std::time::{Duration, Instant};

const N: u32 = 12;
const SRC: &str = "p12_src";
const DISK: &str = "p12_backups";

fn dst(s: usize) -> String { format!("p12_r{s}") }

#[derive(Default, Serialize, Debug)]
pub struct Stats {
    discards: BTreeMap<String, u64>,
    masked: BTreeMap<String, u64>,
    checks: BTreeMap<String, u64>,
    constructs: BTreeMap<String, u64>,
    skipped: BTreeMap<String, u64>,
    /// milliseconds spent in cases and in shrinking
    timing: BTreeMap<String, u64>,
}

fn inc(m: &mut BTreeMap<String, u64>, k: impl Into<String>) { *m.entry(k.into()).or_default() += 1; }

#[derive(Debug, Clone)]
pub struct Fail {
    /// crash, hang, logical_error, error, diff
    class: &'static str,
    /// the signature without the feature suffix: shrinking keeps it
    coarse: String,
    feature: Option<String>,
    msg: String,
    script: String,
}

impl Fail {
    fn sig(&self) -> String {
        match &self.feature {
            Some(f) => format!("{}__{}", self.coarse, f),
            None => self.coarse.clone(),
        }
    }
}

/// stable class of an error message: the error code name, e.g. `cannot_pack_archive`
fn err_class(msg: &str) -> String {
    let first = msg.lines().next().unwrap_or("");
    let mut best = None;
    let b = first.as_bytes();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'(' {
            let j = first[i + 1..].find(')').map(|x| x + i + 1);
            if let Some(j) = j {
                let inner = &first[i + 1..j];
                if inner.len() > 2 && inner.chars().all(|c| c.is_ascii_uppercase() || c == '_') {
                    best = Some(inner.to_ascii_lowercase());
                    break;
                }
            }
        }
        i += 1;
    }
    best.unwrap_or_else(|| msg_words(msg))
}

/// the case is not applicable (setup refused): counted, not a failure
struct Discard(String);

enum E {
    Fail(Fail),
    Discard(Discard),
}

impl From<Fail> for E {
    fn from(f: Fail) -> E { E::Fail(f) }
}

// ---------------------------------------------------------------- servers and paths

fn backups_root() -> PathBuf { chdriver::home().join(format!("srv/{N}/backups")) }

fn config_xml() -> String {
    let r = backups_root();
    format!(
        "<clickhouse>\n  <storage_configuration><disks><{DISK}><type>local</type><path>{}/disk/</path></{DISK}></disks></storage_configuration>\n  <backups><allowed_disk>{DISK}</allowed_disk><allowed_path>{}/file/</allowed_path></backups>\n</clickhouse>\n",
        r.display(),
        r.display()
    )
}

fn prev_bin() -> Option<String> { std::env::var("CLICKHOUSE_PREV_BIN").ok().filter(|s| !s.is_empty()) }

/// the server of the previous version: number N + 50, started with `CLICKHOUSE_PREV_BIN`
struct Old {
    ch: Ch,
    bin: String,
}

impl Old {
    fn start(&self) -> bool {
        if self.ch.alive() {
            return true;
        }
        let st = std::process::Command::new(chdriver::srv_sh())
            .args(["start", &self.ch.n.to_string()])
            .env("CLICKHOUSE_BIN", &self.bin)
            .stdout(std::process::Stdio::null())
            .status();
        matches!(st, Ok(s) if s.success())
    }
    fn setup(&self) -> bool {
        let dir = chdriver::home().join(format!("srv/{}/config.d", self.ch.n));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("p12_backups.xml");
        let xml = config_xml();
        if std::fs::read_to_string(&path).ok().as_deref() != Some(xml.as_str()) {
            std::fs::write(&path, xml).unwrap();
            let _ = std::process::Command::new(chdriver::srv_sh()).args(["stop", &self.ch.n.to_string()]).status();
        }
        self.start()
    }
}

fn setup_servers() -> (Ch, Option<Old>) {
    let ch = Ch::from_env(N);
    std::fs::create_dir_all(backups_root().join("disk")).unwrap();
    std::fs::create_dir_all(backups_root().join("file")).unwrap();
    ch.install_config("p12_backups", &config_xml());
    ch.ensure_up();
    let old = prev_bin().map(|bin| Old { ch: Ch::new(ch.n + 50), bin });
    let old = old.filter(|o| {
        let ok = o.setup();
        if !ok {
            eprintln!("previous version server {} does not start: cross-version property skipped", o.ch.n);
        }
        ok
    });
    (ch, old)
}

// ---------------------------------------------------------------- rendering

fn d_expr(k: &str) -> String { format!("if({k} % 2 = 0, toDate('2000-01-01') + {k} % 28, toDate('2100-01-01') + {k} % 28)") }

fn d_lit(k: u32) -> String {
    if k % 2 == 0 { format!("'2000-01-{:02}'", k % 28 + 1) } else { format!("'2100-01-{:02}'", k % 28 + 1) }
}

fn tname(i: usize) -> String { format!("t{i}") }

fn create_table(db: &str, i: usize, t: &Table) -> String {
    let mut cols = vec!["k UInt32".to_string()];
    if t.eng != Eng::Set && t.eng != Eng::Join {
        cols.push("p UInt8".into());
        cols.push("d Date".into());
    }
    match t.eng {
        Eng::Replacing => cols.push("ver UInt64".into()),
        Eng::ReplacingDel => {
            cols.push("ver UInt64".into());
            cols.push("del UInt8".into());
        }
        Eng::Aggregating => {
            cols.push("s SimpleAggregateFunction(sum, Int64)".into());
            cols.push("m SimpleAggregateFunction(max, String)".into());
            cols.push("a AggregateFunction(uniqExact, Int64)".into());
            cols.push("b AggregateFunction(sum, Int64)".into());
        }
        Eng::Collapsing => cols.extend(["sign Int8".into(), "v Int64".into(), "s String".into()]),
        Eng::VCollapsing => cols.extend(["sign Int8".into(), "ver UInt32".into(), "v Int64".into(), "s String".into()]),
        _ => {}
    }
    if !matches!(t.eng, Eng::Aggregating | Eng::Collapsing | Eng::VCollapsing) {
        for (j, ty) in t.cols.iter().enumerate() {
            cols.push(format!("c{j} {}{}", ty.sql(), codec(t, j, *ty)));
        }
    }
    if t.derived {
        cols.push("mat UInt64 MATERIALIZED cityHash64(k) COMMENT 'materialized'".into());
        cols.push("al String ALIAS concat('k', toString(k))".into());
    }
    if let Some((c, kind)) = t.index {
        let ty = ["minmax", "set(10)", "bloom_filter"][kind as usize];
        cols.push(format!("INDEX ix c{c} TYPE {ty} GRANULARITY 1"));
    }
    match t.projection {
        1 => cols.push("PROJECTION pr (SELECT k, p ORDER BY p)".into()),
        2 => cols.push("PROJECTION pa (SELECT p, count(), sum(k) GROUP BY p)".into()),
        _ => {}
    }
    let engine = match t.eng {
        Eng::MT => "MergeTree".to_string(),
        Eng::Replacing => "ReplacingMergeTree(ver)".into(),
        Eng::ReplacingDel => "ReplacingMergeTree(ver, del)".into(),
        Eng::Summing => "SummingMergeTree".into(),
        Eng::Aggregating => "AggregatingMergeTree".into(),
        Eng::Collapsing => "CollapsingMergeTree(sign)".into(),
        Eng::VCollapsing => "VersionedCollapsingMergeTree(sign, ver)".into(),
        Eng::Log => "Log".into(),
        Eng::TinyLog => "TinyLog".into(),
        Eng::StripeLog => "StripeLog".into(),
        Eng::Memory => "Memory".into(),
        Eng::Set => "Set".into(),
        Eng::Join => "Join(ANY, LEFT, k)".into(),
    };
    let mut s = format!("CREATE TABLE {db}.{} ({}) ENGINE = {engine}", tname(i), cols.join(", "));
    if t.eng.is_mt() {
        if t.partitioned {
            s.push_str(" PARTITION BY p");
        }
        s.push_str(" ORDER BY (k, d, p)");
        if t.ttl {
            s.push_str(" TTL d + INTERVAL 1 DAY");
        }
        let mut st = vec![format!("index_granularity = {}", t.granularity)];
        st.push(format!("min_bytes_for_wide_part = {}", if t.wide { 0 } else { 1_000_000_000 }));
        if t.sparse {
            st.push("ratio_of_defaults_for_sparse_serialization = 0.01".into());
        }
        if t.patch {
            st.push("enable_block_number_column = 1, enable_block_offset_column = 1".into());
        }
        if t.projection != 0 {
            st.push("lightweight_mutation_projection_mode = 'rebuild'".into());
        }
        s.push_str(&format!(" SETTINGS {}", st.join(", ")));
    }
    s
}

fn codec(t: &Table, j: usize, ty: Ty) -> String {
    if !t.codecs || !t.eng.is_mt() {
        return String::new();
    }
    let c = match (ty, j % 3) {
        (Ty::I64 | Ty::I32 | Ty::U32, 0) => "Delta, ZSTD(1)",
        (Ty::I64 | Ty::I32 | Ty::U32, 1) => "T64, LZ4",
        (Ty::F64, _) => "Gorilla, LZ4HC(3)",
        (Ty::DT64, _) => "DoubleDelta",
        (_, 0) => "ZSTD(3)",
        (_, 1) => "LZ4HC(9)",
        _ => "NONE",
    };
    format!(" CODEC({c})")
}

/// model state that makes the rendered rows well formed: unique versions for Replacing, paired sign rows for
/// the collapsing engines
#[derive(Default)]
struct Model {
    ver: u64,
    /// per table: key -> (state values, version)
    coll: BTreeMap<usize, BTreeMap<u32, (Vec<i64>, u32)>>,
    bulk_no: u32,
}

#[derive(Clone, Debug)]
pub struct Stmt {
    sql: String,
    settings: Vec<(&'static str, String)>,
}

fn st(sql: String) -> Stmt { Stmt { sql, settings: vec![] } }

fn insert_cols(t: &Table, cols: &[Ty]) -> Vec<String> {
    let mut v = vec!["k".to_string()];
    if t.eng != Eng::Set && t.eng != Eng::Join {
        v.push("p".into());
        v.push("d".into());
    }
    match t.eng {
        Eng::Replacing => v.push("ver".into()),
        Eng::ReplacingDel => v.extend(["ver".into(), "del".into()]),
        Eng::Aggregating => v.extend(["s".into(), "m".into(), "a".into(), "b".into()]),
        Eng::Collapsing => v.extend(["sign".into(), "v".into(), "s".into()]),
        Eng::VCollapsing => v.extend(["sign".into(), "ver".into(), "v".into(), "s".into()]),
        _ => {}
    }
    if !matches!(t.eng, Eng::Aggregating | Eng::Collapsing | Eng::VCollapsing) {
        for j in 0..cols.len() {
            v.push(format!("c{j}"));
        }
    }
    v
}

fn value_lit(t: &Table, ty: Ty, seed: i64) -> String {
    if t.eng == Eng::Summing {
        (seed.unsigned_abs() % 1000 + 1).to_string()
    } else {
        ty.lit(seed)
    }
}

fn render_insert(model: &mut Model, ti: usize, t: &Table, cols: &[Ty], rows: &[Row]) -> Option<Stmt> {
    let target = format!("{SRC}.{}", tname(ti));
    let names = insert_cols(t, cols).join(", ");
    let mut tuples: Vec<String> = vec![];
    match t.eng {
        Eng::Collapsing | Eng::VCollapsing => {
            let state = model.coll.entry(ti).or_default();
            let mut seen = std::collections::BTreeSet::new();
            for r in rows {
                // one row per key and insert: the order of equal keys within a block is not specified
                if !seen.insert(r.k) {
                    continue;
                }
                let base = format!("{}, {}, {}", r.k, part_of(r.k), d_lit(r.k));
                let vc = t.eng == Eng::VCollapsing;
                let row = |sign: i8, vals: &[i64], ver: u32| {
                    let v = Ty::I64.lit(vals[0]);
                    let s = Ty::Str.lit(vals[1]);
                    if vc { format!("({base}, {sign}, {ver}, {v}, {s})") } else { format!("({base}, {sign}, {v}, {s})") }
                };
                let ver = match state.get(&r.k) {
                    Some((old, ov)) => {
                        tuples.push(row(-1, old, *ov));
                        ov + 1
                    }
                    None => 1,
                };
                tuples.push(row(1, &r.vals, ver));
                state.insert(r.k, (r.vals.clone(), ver));
            }
        }
        Eng::Aggregating => {
            let mut sel = vec![];
            for r in rows {
                sel.push(format!(
                    "({}, {}, {}, {}, {}, {}, {})",
                    r.k,
                    part_of(r.k),
                    d_lit(r.k),
                    Ty::I64.lit(r.vals[0]),
                    Ty::Str.lit(r.vals[1]),
                    Ty::I64.lit(r.vals[2]),
                    Ty::I64.lit(r.vals[3])
                ));
            }
            if sel.is_empty() {
                return None;
            }
            return Some(st(format!(
                "INSERT INTO {target} ({names}) SELECT k, p, d, s, m, initializeAggregation('uniqExactState', x), initializeAggregation('sumState', y) FROM values('k UInt32, p UInt8, d Date, s Int64, m String, x Int64, y Int64', {})",
                sel.join(", ")
            )));
        }
        _ => {
            for r in rows {
                let mut v = vec![r.k.to_string()];
                if t.eng != Eng::Set && t.eng != Eng::Join {
                    v.push(part_of(r.k).to_string());
                    v.push(d_lit(r.k));
                }
                if matches!(t.eng, Eng::Replacing | Eng::ReplacingDel) {
                    model.ver += 1;
                    v.push(model.ver.to_string());
                    if t.eng == Eng::ReplacingDel {
                        v.push(((model.ver % 5 == 0) as u8).to_string());
                    }
                }
                for (j, ty) in cols.iter().enumerate() {
                    let seed = r.vals.get(j).copied().unwrap_or((r.k as i64 * 7 + j as i64) % 31);
                    v.push(value_lit(t, *ty, seed));
                }
                tuples.push(format!("({})", v.join(", ")));
            }
        }
    }
    if tuples.is_empty() {
        return None;
    }
    Some(st(format!("INSERT INTO {target} ({names}) VALUES {}", tuples.join(", "))))
}

fn render_bulk(model: &mut Model, ti: usize, t: &Table, cols: &[Ty], n: u32) -> Stmt {
    // tiny granules make large inserts slow to write, back up and check
    let n = if t.granularity < 100 { n.min(2000) } else { n };
    let target = format!("{SRC}.{}", tname(ti));
    let names = insert_cols(t, cols).join(", ");
    model.bulk_no += 1;
    let kx = match t.eng {
        // fresh keys that the row inserts never use: no model state to pair with
        Eng::Collapsing | Eng::VCollapsing => format!("toUInt32({} + number)", 100_000 * model.bulk_no),
        Eng::Set | Eng::Join => "toUInt32(number)".into(),
        _ => "toUInt32(number % 50)".into(),
    };
    let mut sel = vec!["k".to_string()];
    if t.eng != Eng::Set && t.eng != Eng::Join {
        sel.push("toUInt8(k % 4) AS p".into());
        sel.push(format!("{} AS d", d_expr("k")));
    }
    match t.eng {
        Eng::Replacing | Eng::ReplacingDel => {
            let base = model.ver + 1;
            model.ver += n as u64;
            sel.push(format!("{base} + number AS ver"));
            if t.eng == Eng::ReplacingDel {
                sel.push(format!("toUInt8(({base} + number) % 5 = 0) AS del"));
            }
        }
        Eng::Aggregating => sel.extend([
            "toInt64(number % 100) AS s".into(),
            "toString(number % 13) AS m".into(),
            "initializeAggregation('uniqExactState', toInt64(number % 7)) AS a".into(),
            "initializeAggregation('sumState', toInt64(number)) AS b".into(),
        ]),
        Eng::Collapsing => sel.extend(["toInt8(1) AS sign".into(), "toInt64(number) AS v".into(), "toString(number % 9) AS s".into()]),
        Eng::VCollapsing => sel.extend([
            "toInt8(1) AS sign".into(),
            "toUInt32(1) AS ver".into(),
            "toInt64(number) AS v".into(),
            "toString(number % 9) AS s".into(),
        ]),
        _ => {}
    }
    if !matches!(t.eng, Eng::Aggregating | Eng::Collapsing | Eng::VCollapsing) {
        for (j, ty) in cols.iter().enumerate() {
            let e = if t.eng == Eng::Summing { "number % 1000 + 1".to_string() } else { ty.bulk() };
            sel.push(format!("{e} AS c{j}"));
        }
    }
    st(format!("INSERT INTO {target} ({names}) SELECT {} FROM (SELECT number, {kx} AS k FROM numbers({n}))", sel.join(", ")))
}

fn upd_value(t: &Table, ty: Ty, seed: i64) -> String {
    if ty == Ty::MapSI {
        // `{...}` in an expression is a query parameter: a Map value is written with map()
        let a = seed.unsigned_abs() as usize;
        let kv: Vec<String> = (0..a % 3).map(|i| format!("'k{i}', {}", seed * 3 + i as i64)).collect();
        return format!("CAST(map({}) AS {})", kv.join(", "), ty.sql());
    }
    if t.eng == Eng::Summing {
        format!("CAST({} AS {})", seed.unsigned_abs() % 1000 + 1, ty.sql())
    } else {
        format!("CAST({} AS {})", ty.lit(seed), ty.sql())
    }
}

fn model_delete(model: &mut Model, ti: usize, f: impl Fn(u32) -> bool) {
    if let Some(m) = model.coll.get_mut(&ti) {
        m.retain(|k, _| !f(*k));
    }
}

/// the statements of one operation; None when the operation does not apply (dropped column)
fn render_op(model: &mut Model, c: &Case, s: usize, i: usize, op: &Op) -> Vec<Stmt> {
    let cols_all = columns_after(c, s, i);
    let ti = op.table();
    let t = &c.tables[ti];
    let cols = &cols_all[ti];
    let target = format!("{SRC}.{}", tname(ti));
    let sync = |x: bool| vec![("mutations_sync", if x { "2".to_string() } else { "0".to_string() })];
    match op {
        Op::Insert { rows, .. } => render_insert(model, ti, t, cols, rows).into_iter().collect(),
        Op::Bulk { n, .. } => vec![render_bulk(model, ti, t, cols, *n)],
        Op::Delete { cond, .. } => {
            model_delete(model, ti, |k| cond.matches(k));
            vec![st(format!("DELETE FROM {target} WHERE {}", cond.sql()))]
        }
        Op::AlterDelete { cond, sync: y, .. } => {
            model_delete(model, ti, |k| cond.matches(k));
            vec![Stmt { sql: format!("ALTER TABLE {target} DELETE WHERE {}", cond.sql()), settings: sync(*y) }]
        }
        Op::AlterUpdate { col, seed, cond, sync: y, .. } => match cols.get(*col) {
            Some(ty) => vec![Stmt {
                sql: format!("ALTER TABLE {target} UPDATE c{col} = {} WHERE {}", upd_value(t, *ty, *seed), cond.sql()),
                settings: sync(*y),
            }],
            None => vec![],
        },
        Op::Update { col, seed, cond, .. } => match cols.get(*col) {
            Some(ty) => vec![st(format!("UPDATE {target} SET c{col} = {} WHERE {}", upd_value(t, *ty, *seed), cond.sql()))],
            None => vec![],
        },
        Op::Optimize { .. } => vec![st(format!("OPTIMIZE TABLE {target} FINAL"))],
        Op::DropPartition { p, .. } => {
            model_delete(model, ti, |k| part_of(k) == *p as u32);
            vec![st(format!("ALTER TABLE {target} DROP PARTITION {p}"))]
        }
        Op::Truncate { .. } => {
            model_delete(model, ti, |_| true);
            vec![st(format!("TRUNCATE TABLE {target}"))]
        }
        Op::AddColumn { ty, .. } => vec![st(format!("ALTER TABLE {target} ADD COLUMN c{} {}", cols.len(), ty.sql()))],
        Op::DropColumn { .. } => {
            if cols.is_empty() {
                vec![]
            } else {
                vec![Stmt { sql: format!("ALTER TABLE {target} DROP COLUMN c{}", cols.len() - 1), settings: sync(true) }]
            }
        }
    }
}

/// a `CREATE` statement of the source database besides the tables
fn setup_extra(c: &Case) -> Vec<String> {
    let mut v = vec![];
    if c.dict {
        v.push(format!("CREATE TABLE {SRC}.dsrc (k UInt64, v String) ENGINE = MergeTree ORDER BY k"));
        v.push(format!("INSERT INTO {SRC}.dsrc SELECT number, toString(number * 3) FROM numbers(20)"));
        v.push(format!(
            "CREATE DICTIONARY {SRC}.dict (k UInt64, v String) PRIMARY KEY k SOURCE(CLICKHOUSE(DB '{SRC}' TABLE 'dsrc')) LAYOUT(HASHED()) LIFETIME(0)"
        ));
    }
    if let Some((i, to)) = c.mv {
        if to {
            v.push(format!("CREATE TABLE {SRC}.mvt (k UInt32, p UInt8) ENGINE = MergeTree ORDER BY k"));
            v.push(format!("CREATE MATERIALIZED VIEW {SRC}.mv TO {SRC}.mvt AS SELECT k, p FROM {SRC}.{}", tname(i)));
        } else {
            v.push(format!("CREATE MATERIALIZED VIEW {SRC}.mv ENGINE = MergeTree ORDER BY k AS SELECT k, p FROM {SRC}.{}", tname(i)));
        }
    }
    if let Some(i) = c.view {
        v.push(format!("CREATE VIEW {SRC}.v AS SELECT k, p FROM {SRC}.{} WHERE p > 0", tname(i)));
    }
    if let Some(i) = c.proxies {
        let t = tname(i);
        v.push(format!("CREATE TABLE {SRC}.dist AS {SRC}.{t} ENGINE = Distributed(two_shards, {SRC}, {t})"));
        v.push(format!("CREATE TABLE {SRC}.mrg AS {SRC}.{t} ENGINE = Merge({SRC}, '^{t}$')"));
    }
    v
}

// ---------------------------------------------------------------- objects and canonical reads

#[derive(Clone, Debug)]
struct Obj {
    name: String,
    /// TABLE or DICTIONARY (for SHOW CREATE)
    kw: &'static str,
    /// label for signatures
    label: String,
    table: Option<usize>,
    /// (check, SELECT with `{T}` for the full name)
    checks: Vec<(String, String)>,
    /// can be restored a second time into a non-empty table, with the rows appended
    appendable: bool,
    /// data excluded by EXCEPT DATA FROM TABLE (or a view on such a table)
    no_data: bool,
}

fn where_sql(conds: &[String]) -> String {
    if conds.is_empty() { String::new() } else { format!(" WHERE {}", conds.join(" AND ")) }
}

fn table_obj(c: &Case, i: usize, cols: &[Ty], parts: Option<&[u8]>) -> Obj {
    let t = &c.tables[i];
    let mut conds = vec![];
    if t.ttl {
        conds.push("d + INTERVAL 1 DAY > now()".to_string());
    }
    if let (Some(ps), true) = (parts, t.is_partitioned()) {
        conds.push(format!("p IN ({})", ps.iter().map(|p| p.to_string()).collect::<Vec<_>>().join(", ")));
    }
    let w = where_sql(&conds);
    let mut checks = vec![];
    let data = match t.eng {
        Eng::MT | Eng::Log | Eng::TinyLog | Eng::StripeLog | Eng::Memory => format!("SELECT * FROM {{T}}{w}"),
        Eng::Replacing | Eng::ReplacingDel | Eng::Summing => format!("SELECT * FROM {{T}} FINAL{w}"),
        Eng::Aggregating => format!("SELECT k, p, d, s, m, finalizeAggregation(a), finalizeAggregation(b) FROM {{T}} FINAL{w}"),
        Eng::Collapsing | Eng::VCollapsing => format!(
            "SELECT k, p, sum(sign), sum(sign * v), sum(sign * cityHash64(s)) FROM {{T}}{w} GROUP BY k, p HAVING NOT (sum(sign) = 0 AND sum(sign * v) = 0 AND sum(sign * cityHash64(s)) = 0)"
        ),
        Eng::Set => "SELECT number FROM numbers(40) WHERE toUInt32(number) IN {T}".into(),
        Eng::Join => "SELECT * FROM {T}".into(),
    };
    checks.push(("data".to_string(), data));
    if t.derived {
        checks.push(("derived".into(), format!("SELECT k, mat, al FROM {{T}}{w}")));
    }
    if t.eng.is_mt() && c.check_table {
        checks.push(("check_table".into(), "CHECK TABLE {T} SETTINGS check_query_single_value_result = 1".into()));
    }
    if t.projection != 0 {
        checks.push(("projection".into(), format!("SELECT p, count(), sum(k) FROM {{T}}{w} GROUP BY p")));
    }
    if let Some((ci, _)) = t.index {
        if let Some(ty) = cols.get(ci) {
            let mut cc = conds.clone();
            cc.push(format!("c{ci} = {}", ty.lit(1)));
            checks.push(("skip_index".into(), format!("SELECT count() FROM {{T}}{}", where_sql(&cc))));
        }
    }
    Obj {
        name: tname(i),
        kw: "TABLE",
        label: t.eng.label().into(),
        table: Some(i),
        checks,
        appendable: t.eng.raw_canonical(),
        no_data: c.except_data == Some(i),
    }
}

impl Table {
    fn is_partitioned(&self) -> bool { self.eng.is_mt() && self.partitioned }
}

/// the objects of the source database that a restore of backup point `s` brings back
fn scope_objects(c: &Case, s: usize, parts: Option<&[u8]>) -> Vec<Obj> {
    let cols = columns_after(c, s, usize::MAX);
    let mut v: Vec<Obj> = (0..c.tables.len()).map(|i| table_obj(c, i, &cols[i], parts)).collect();
    if c.scope != Scope::Database {
        return v;
    }
    let simple = |name: &str, kw: &'static str, label: &str, no_data: bool| Obj {
        name: name.into(),
        kw,
        label: label.into(),
        table: None,
        checks: vec![("data".into(), "SELECT * FROM {T}".into())],
        appendable: false,
        no_data,
    };
    if c.dict {
        v.push(simple("dsrc", "TABLE", "dict_source", false));
        v.push(simple("dict", "DICTIONARY", "dictionary", false));
    }
    if let Some((_, to)) = c.mv {
        v.push(simple("mv", "TABLE", if to { "mv_to" } else { "mv_inner" }, false));
        if to {
            v.push(simple("mvt", "TABLE", "mv_target", false));
        }
    }
    if let Some(i) = c.view {
        v.push(simple("v", "TABLE", "view", c.except_data == Some(i)));
    }
    if let Some(i) = c.proxies {
        for (name, label) in [("dist", "distributed"), ("mrg", "merge")] {
            let mut o = simple(name, "TABLE", label, c.except_data == Some(i));
            // the restored Distributed table still points to the source database: only its definition is compared
            o.checks = if name == "dist" { vec![] } else { vec![("count".into(), "SELECT count() FROM {T}".into())] };
            v.push(o);
        }
    }
    v
}

#[derive(Clone, Debug, Default)]
struct Snap {
    create: String,
    results: Vec<(String, Vec<String>)>,
}

// ---------------------------------------------------------------- the case runner

struct Ctx<'a> {
    ch: &'a Ch,
    st: &'a mut Stats,
    log: Vec<String>,
}

fn show(sql: &str, s: &[(&'static str, String)]) -> String {
    if s.is_empty() {
        return sql.to_string();
    }
    let set: Vec<String> = s.iter().map(|(k, v)| format!("SET {k} = {v};\n")).collect();
    let reset: Vec<String> = s.iter().map(|(k, _)| format!(";\nSET {k} = DEFAULT")).collect();
    format!("{}{}{}", set.join(""), sql, reset.join(""))
}

impl Ctx<'_> {
    fn script(&self) -> String { self.log.iter().map(|s| format!("{s};\n")).collect() }

    fn fail(&self, class: &'static str, coarse: String, feature: Option<String>, msg: String) -> Fail {
        Fail { class, coarse, feature, msg: msg.chars().take(3000).collect(), script: self.script() }
    }

    /// run on `ch`; a bug-signature error is a failure, other errors are returned
    fn q_on(&mut self, ch: &Ch, sql: &str, s: &[(&'static str, String)], logged: bool) -> Result<Result<String, ChErr>, Fail> {
        if logged {
            self.log.push(show(sql, s));
        }
        let sv: Vec<(&str, &str)> = s.iter().map(|(k, v)| (*k, v.as_str())).collect();
        let r = ch.q_with(sql, &sv);
        if let Err(e) = &r {
            if let Some(sig) = ch.bug_signature(e) {
                let class = if sig == "crash" { "crash" } else if sig == "hang" { "hang" } else { "logical_error" };
                let mut msg = e.msg().to_string();
                if class == "crash" {
                    msg.push_str("\n--- server log tail\n");
                    msg.push_str(&ch.server_log_tail(30));
                    ch.ensure_up();
                }
                return Err(self.fail(class, sig, None, msg));
            }
        }
        Ok(r)
    }
}

fn dest_sql(c: &Case, name: &str) -> String {
    if c.file { format!("File('{name}')") } else { format!("Disk('{DISK}', '{name}')") }
}

fn dest_path(c: &Case, name: &str) -> PathBuf { backups_root().join(if c.file { "file" } else { "disk" }).join(name) }

fn backup_settings(c: &Case, base: Option<&str>) -> Vec<String> {
    let b = &c.bset;
    let mut v = vec![];
    if let Some(base) = base {
        v.push(format!("base_backup = {base}"));
        if b.password {
            v.push("use_same_password_for_base_backup = 1".into());
        }
    }
    if let Some((m, l)) = &b.zip_method {
        v.push(format!("compression_method = '{m}'"));
        if *l >= 0 {
            v.push(format!("compression_level = {l}"));
        }
    }
    if b.password {
        v.push("password = 'p12pw'".into());
    }
    if let Some(d) = b.dedup_files {
        v.push(format!("deduplicate_files = {}", d as u8));
    }
    if b.packed {
        v.push("backup_use_packed_format = 1, backup_pack_size = 4096, backup_pack_min_size = 1024".into());
    }
    if b.checksum_names {
        v.push("data_file_name_generator = 'checksum', data_file_name_prefix_length = 2".into());
    }
    if c.struct_only == StructOnly::Backup {
        v.push("structure_only = 1".into());
    }
    if c.create_db {
        v.push("backup_create_database_for_tables = 1".into());
    }
    v
}

fn restore_settings(c: &Case, extra: &[&str]) -> Vec<String> {
    let mut v: Vec<String> = extra.iter().map(|s| s.to_string()).collect();
    if c.bset.password {
        v.push("password = 'p12pw'".into());
        if c.incremental {
            v.push("use_same_password_for_base_backup = 1".into());
        }
    }
    if c.struct_only == StructOnly::Restore {
        v.push("structure_only = 1".into());
    }
    v
}

fn settings_clause(v: &[String]) -> String { if v.is_empty() { String::new() } else { format!(" SETTINGS {}", v.join(", ")) } }

fn parts_clause(t: &Table, parts: Option<&Vec<u8>>) -> String {
    match parts {
        Some(ps) if t.is_partitioned() => format!(" PARTITIONS {}", ps.iter().map(|p| p.to_string()).collect::<Vec<_>>().join(", ")),
        _ => String::new(),
    }
}

fn backup_sql(c: &Case, dest: &str, base: Option<&str>) -> String {
    let what = match c.scope {
        Scope::Database | Scope::DatabaseToTables => {
            let mut s = format!("DATABASE {SRC}");
            if let Some(i) = c.except_data {
                s.push_str(&format!(" EXCEPT DATA FROM TABLE {SRC}.{}", tname(i)));
            }
            s
        }
        Scope::Tables => (0..c.tables.len())
            .map(|i| format!("TABLE {SRC}.{}{}", tname(i), parts_clause(&c.tables[i], c.bparts.as_ref())))
            .collect::<Vec<_>>()
            .join(", "),
    };
    format!("BACKUP {what} TO {dest}{}{}", settings_clause(&backup_settings(c, base)), if c.bset.async_backup { " ASYNC" } else { "" })
}

fn restore_sql(c: &Case, s: usize, dest: &str, tables: Option<&[usize]>, extra: &[&str], is_async: bool) -> String {
    let what = match (c.scope, tables) {
        (Scope::Database, None) => format!("DATABASE {SRC} AS {}", dst(s)),
        // a table backup with backup_create_database_for_tables holds the CREATE DATABASE query
        (Scope::Tables, None) if c.create_db => format!("DATABASE {SRC} AS {}", dst(s)),
        (_, t) => {
            let all: Vec<usize> = (0..c.tables.len()).collect();
            t.unwrap_or(&all)
                .iter()
                .map(|&i| format!("TABLE {SRC}.{} AS {}.{}{}", tname(i), dst(s), tname(i), parts_clause(&c.tables[i], c.rparts.as_ref())))
                .collect::<Vec<_>>()
                .join(", ")
        }
    };
    format!("RESTORE {what} FROM {dest}{}{}", settings_clause(&restore_settings(c, extra)), if is_async { " ASYNC" } else { "" })
}

/// run a BACKUP or RESTORE; with ASYNC, poll `system.backups` until a final status.
/// Ok(Ok(())) done, Ok(Err(msg)) an ordinary error
fn run_br(cx: &mut Ctx, ch: &Ch, sql: &str, is_async: bool, what: &str) -> Result<Result<(), String>, Fail> {
    let r = cx.q_on(ch, sql, &[], true)?;
    let out = match r {
        Ok(o) => o,
        Err(e) => return Ok(Err(e.msg().to_string())),
    };
    let mut f = out.trim().split('\t');
    let id = f.next().unwrap_or("").to_string();
    let mut status = f.next().unwrap_or("").to_string();
    let done_ok = if what == "backup" { "BACKUP_CREATED" } else { "RESTORED" };
    if is_async {
        let t0 = Instant::now();
        loop {
            match ch.q(&format!("SELECT status, error FROM system.backups WHERE id = '{id}' FORMAT TSVRaw")) {
                Ok(o) => {
                    let mut p = o.trim_end_matches('\n').splitn(2, '\t');
                    status = p.next().unwrap_or("").to_string();
                    let err = p.next().unwrap_or("").to_string();
                    if !matches!(status.as_str(), "CREATING_BACKUP" | "RESTORING" | "") {
                        cx.log.push(format!("-- ASYNC {what} {id} finished with {status}\nSELECT status, error FROM system.backups WHERE id = '{id}'"));
                        if status != done_ok {
                            if err.contains("Code: 49.") || err.contains("LOGICAL_ERROR") {
                                return Err(cx.fail("logical_error", format!("logical_error__{}", msg_words(&err)), None, err));
                            }
                            return Ok(Err(err));
                        }
                        break;
                    }
                }
                Err(e) => {
                    if let Some(sig) = ch.bug_signature(&e) {
                        if sig == "crash" {
                            ch.ensure_up();
                        }
                        return Err(cx.fail(if sig == "crash" { "crash" } else { "hang" }, sig, None, e.msg().to_string()));
                    }
                }
            }
            if t0.elapsed() > Duration::from_secs(120) {
                return Err(cx.fail("hang", format!("async_{what}_never_finishes"), None, format!("status {status} after 120 s: {sql}")));
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }
    if status != done_ok {
        return Err(cx.fail("error", format!("{what}_status__{}", status.to_lowercase()), None, format!("{sql}\nreturned {out}")));
    }
    Ok(Ok(()))
}

/// wait for the mutations of a database; Err(reason) when one fails or it takes too long
fn wait_mutations(ch: &Ch, db: &str) -> Result<(), String> {
    let t0 = Instant::now();
    loop {
        let r = ch.q(&format!(
            "SELECT countIf(NOT is_done), any(latest_fail_reason) FROM system.mutations WHERE database = '{db}' AND (NOT is_done OR latest_fail_reason != '') FORMAT TSVRaw"
        ));
        match r {
            Ok(o) => {
                let mut f = o.trim_end_matches('\n').splitn(2, '\t');
                let n: u64 = f.next().unwrap_or("0").parse().unwrap_or(0);
                let reason = f.next().unwrap_or("").to_string();
                if !reason.is_empty() {
                    return Err(format!("mutation failed: {reason}"));
                }
                if n == 0 {
                    return Ok(());
                }
            }
            Err(e) => return Err(format!("cannot read system.mutations: {}", e.msg())),
        }
        if t0.elapsed() > Duration::from_secs(30) {
            return Err("mutations not done after 30 s".into());
        }
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// SHOW CREATE and the canonical reads of each object
fn snapshot(cx: &mut Ctx, ch: &Ch, db: &str, objs: &[Obj], log: bool) -> Result<Result<BTreeMap<String, Snap>, String>, Fail> {
    let mut m = BTreeMap::new();
    for o in objs {
        let full = format!("{db}.{}", o.name);
        let mut sn = Snap::default();
        match cx.q_on(ch, &format!("SHOW CREATE {} {full} FORMAT TSVRaw", o.kw), &[], log)? {
            Ok(s) => sn.create = s,
            Err(e) => return Ok(Err(format!("show_create {}: {}", o.name, e.msg()))),
        }
        for (name, sql) in &o.checks {
            let q = format!("{} FORMAT TSVRaw", sql.replace("{T}", &full));
            match cx.q_on(ch, &q, &[], log)? {
                Ok(s) => sn.results.push((name.clone(), chdriver::sorted_lines(&s))),
                Err(e) => return Ok(Err(format!("read {} {name}: {}", o.name, e.msg()))),
            }
        }
        m.insert(o.name.clone(), sn);
    }
    Ok(Ok(m))
}

/// the most specific feature of a table's history up to backup point `s`: names a data-difference signature
fn feature_of(c: &Case, ti: Option<usize>, s: usize) -> String {
    let Some(ti) = ti else { return "object".into() };
    let t = &c.tables[ti];
    if matches!(t.eng, Eng::Set | Eng::Join) {
        return t.eng.label().into();
    }
    let ops: Vec<&Op> = c.steps.iter().take(s + 1).flatten().filter(|o| o.table() == ti).collect();
    let has = |l: &str| ops.iter().any(|o| o.label() == l);
    for l in [
        "patch_update",
        "mutation_in_flight",
        "lightweight_delete",
        "alter_update",
        "alter_delete",
        "add_column",
        "drop_column",
        "drop_partition",
        "truncate",
        "optimize",
    ] {
        if has(l) {
            return l.into();
        }
    }
    if t.projection != 0 {
        return "projection".into();
    }
    if t.ttl {
        return "ttl".into();
    }
    if t.index.is_some() {
        return "skip_index".into();
    }
    if c.bset.packed {
        return "packed".into();
    }
    if c.bset.checksum_names {
        return "checksum_names".into();
    }
    if c.fmt != Fmt::Dir {
        return "archive".into();
    }
    for ty in &t.cols {
        let l = ty.label();
        if l != "scalar" {
            return l.into();
        }
    }
    t.eng.label().into()
}

fn prop_of(c: &Case, s: usize, o: &Obj) -> &'static str {
    if c.xver {
        "crossver"
    } else if o.no_data {
        "except_data"
    } else if c.struct_only != StructOnly::No {
        "structure_only"
    } else if c.bparts.is_some() || c.rparts.is_some() {
        "partial"
    } else if s > 0 && c.incremental {
        "incremental"
    } else {
        "roundtrip"
    }
}

/// expected reads after the restore: structure only and excluded data give empty objects
fn expected_results(c: &Case, o: &Obj, sn: &Snap) -> Vec<(String, Vec<String>)> {
    if o.checks.is_empty() {
        return vec![];
    }
    if c.struct_only != StructOnly::No || o.no_data {
        return vec![("count".into(), vec!["0".into()])];
    }
    sn.results.clone()
}

fn checks_for(c: &Case, o: &Obj) -> Vec<(String, String)> {
    if o.checks.is_empty() {
        return vec![];
    }
    if c.struct_only != StructOnly::No || o.no_data {
        let sql = if o.label == "set" {
            "SELECT count() FROM numbers(40) WHERE toUInt32(number) IN {T}".to_string()
        } else {
            "SELECT count() FROM {T}".to_string()
        };
        return vec![("count".into(), sql)];
    }
    o.checks.clone()
}

fn diff_text(exp: &[String], act: &[String]) -> String {
    let mut s = String::new();
    s.push_str(&format!("expected {} rows, got {} rows\n", exp.len(), act.len()));
    let (mut i, mut j) = (0, 0);
    let mut shown = 0;
    while (i < exp.len() || j < act.len()) && shown < 20 {
        if i < exp.len() && j < act.len() && exp[i] == act[j] {
            i += 1;
            j += 1;
        } else if j >= act.len() || (i < exp.len() && exp[i] < act[j]) {
            s.push_str(&format!("- {}\n", exp[i]));
            i += 1;
            shown += 1;
        } else {
            s.push_str(&format!("+ {}\n", act[j]));
            j += 1;
            shown += 1;
        }
    }
    s
}

/// restore checks of one backup point into database `dst(s)`
fn check_restored(cx: &mut Ctx, c: &Case, s: usize, db: &str, objs: &[Obj], exp: &BTreeMap<String, Snap>, prop_override: Option<&'static str>) -> Result<(), Fail> {
    let ch = cx.ch;
    let db = db.to_string();
    if let Err(e) = wait_mutations(ch, &db) {
        let prop = prop_override.unwrap_or("roundtrip");
        return Err(cx.fail("error", format!("{prop}_restored_mutation"), Some(feature_of(c, objs.iter().find_map(|o| o.table), s)), e));
    }
    for o in objs {
        let full = format!("{db}.{}", o.name);
        let prop = prop_override.unwrap_or_else(|| prop_of(c, s, o));
        let sn = &exp[&o.name];
        // definition
        if !c.xver {
            let q = format!("SHOW CREATE {} {full} FORMAT TSVRaw", o.kw);
            match cx.q_on(ch, &q, &[], true)? {
                Ok(got) => {
                    let mut want = sn.create.replace(SRC, &db);
                    // RESTORE ... AS renames the database in Merge, Dictionary and dictionary sources, but not in the
                    // arguments of Distributed (it names tables on the shards: DDLRenamingVisitor::visitTableEngine)
                    let dist_new = format!("Distributed('two_shards', '{db}'");
                    if want.contains(&dist_new) && db != SRC {
                        want = want.replace(&dist_new, &format!("Distributed('two_shards', '{SRC}'"));
                        inc(&mut cx.st.masked, "distributed_database_argument_not_renamed");
                    }
                    inc(&mut cx.st.checks, "create");
                    if got != want {
                        let msg = format!("SHOW CREATE differs for {}\nexpected: {want}\nactual:   {got}", o.name);
                        return Err(cx.fail("diff", format!("{prop}_create"), Some(o.label.clone()), msg));
                    }
                }
                Err(e) => {
                    let msg = format!("restored object {} is missing or unreadable: {}", o.name, e.msg());
                    return Err(cx.fail("diff", format!("{prop}_missing"), Some(o.label.clone()), msg));
                }
            }
        } else {
            inc(&mut cx.st.skipped, "crossver_create_not_compared");
        }
        let want_all = expected_results(c, o, sn);
        let checks = checks_for(c, o);
        for ((name, sql), (_, want)) in checks.iter().zip(want_all.iter()) {
            let q = format!("{} FORMAT TSVRaw", sql.replace("{T}", &full));
            let got = match cx.q_on(ch, &q, &[], true)? {
                Ok(g) => chdriver::sorted_lines(&g),
                Err(e) => {
                    let msg = format!("read of restored {} ({name}) fails: {}", o.name, e.msg());
                    return Err(cx.fail("diff", format!("{prop}_unreadable"), Some(feature_of(c, o.table, s)), msg));
                }
            };
            inc(&mut cx.st.checks, format!("{prop}_{name}"));
            if &got != want {
                let msg = format!("{} check {name} of {} differs after restore of backup point {s}:\n{}", o.label, o.name, diff_text(want, &got));
                let feat = if o.table.is_some() { feature_of(c, o.table, s) } else { o.label.clone() };
                cx.log.push(format!("-- expected {} rows for the previous query, got {}", want.len(), got.len()));
                return Err(cx.fail("diff", format!("{prop}_data"), Some(feat), msg));
            }
        }
    }
    Ok(())
}

fn drop_all(ch: &Ch) {
    let _ = ch.q(&format!("DROP DATABASE IF EXISTS {SRC} SYNC"));
    for s in 0..5 {
        let _ = ch.q(&format!("DROP DATABASE IF EXISTS {} SYNC", dst(s)));
    }
}

fn remove_backup(p: &PathBuf) {
    if let Ok(md) = std::fs::symlink_metadata(p) {
        if md.is_dir() {
            let _ = std::fs::remove_dir_all(p);
        } else {
            let _ = std::fs::remove_file(p);
        }
    }
}

static CASE_NO: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn run_case(ch: &Ch, old: Option<&Old>, c: &Case, st: &mut Stats) -> Result<(), E> {
    let no = CASE_NO.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let id = format!("c{}_{no}", std::process::id() % 100_000);
    let src: &Ch = match (c.xver, old) {
        (true, Some(o)) => {
            if !o.start() {
                return Err(E::Discard(Discard("old_server_down".into())));
            }
            &o.ch
        }
        (true, None) => return Err(E::Discard(Discard("no_previous_version".into()))),
        _ => ch,
    };
    let mut cx = Ctx { ch, st, log: vec![] };
    let mut paths: Vec<PathBuf> = vec![];
    drop_all(ch);
    if c.xver {
        drop_all(src);
    }
    let r = run_case_inner(&mut cx, src, c, &id, &mut paths);
    drop_all(ch);
    if c.xver {
        drop_all(src);
    }
    for p in &paths {
        remove_backup(p);
    }
    r
}

fn run_case_inner(cx: &mut Ctx, src: &Ch, c: &Case, id: &str, paths: &mut Vec<PathBuf>) -> Result<(), E> {
    for (k, v) in constructs(c) {
        *cx.st.constructs.entry(k).or_default() += v;
    }
    if c.xver {
        cx.log.push("-- the statements up to the last BACKUP run on the previous version (server N+50)".into());
    }
    // setup
    let mut setup = vec![format!("CREATE DATABASE {SRC}")];
    for (i, t) in c.tables.iter().enumerate() {
        setup.push(create_table(SRC, i, t));
    }
    setup.extend(setup_extra(c));
    for s in &setup {
        if let Err(e) = cx.q_on(src, s, &[], true)? {
            return Err(E::Discard(Discard(format!("setup__{}", msg_words(e.msg())))));
        }
    }
    // operations and backups
    let mut model = Model::default();
    let mut exp: Vec<(Vec<Obj>, BTreeMap<String, Snap>)> = vec![];
    let mut dests: Vec<String> = vec![];
    for s in 0..c.steps.len() {
        for (i, op) in c.steps[s].iter().enumerate() {
            for stmt in render_op(&mut model, c, s, i, op) {
                if let Err(e) = cx.q_on(src, &stmt.sql, &stmt.settings, true)? {
                    inc(&mut cx.st.skipped, format!("op_{}__{}", op.label(), msg_words(e.msg())));
                }
            }
        }
        let name = format!("{id}_b{s}{}", c.fmt.ext());
        let dest = dest_sql(c, &name);
        paths.push(dest_path(c, &name));
        let base = if c.incremental && s > 0 { Some(dests[s - 1].clone()) } else { None };
        let sql = backup_sql(c, &dest, base.as_deref());
        match run_br(cx, src, &sql, c.bset.async_backup, "backup")? {
            Ok(()) => {}
            Err(msg) => {
                return Err(E::Fail(cx.fail("error", format!("backup_failed__{}", err_class(&msg)), None, msg)));
            }
        }
        dests.push(dest);
        // the expected state: the source after the mutations that were in flight during the backup
        if let Err(e) = wait_mutations(src, SRC) {
            return Err(E::Discard(Discard(format!("source_mutation__{}", msg_words(&e)))));
        }
        let parts = c.bparts.as_ref().or(c.rparts.as_ref()).map(|v| v.as_slice());
        let objs = scope_objects(c, s, parts);
        let sn = match snapshot(cx, src, SRC, &objs, false)? {
            Ok(m) => m,
            Err(e) => return Err(E::Discard(Discard(format!("source_read__{}", msg_words(&e))))),
        };
        exp.push((objs, sn));
    }
    if c.xver {
        cx.log.push("-- the restores run on the version under test".into());
    }
    // restores
    let ch = cx.ch;
    for s in 0..c.steps.len() {
        let (objs, sn) = &exp[s];
        if c.scope != Scope::Database && !c.create_db {
            if let Err(e) = cx.q_on(ch, &format!("CREATE DATABASE {}", dst(s)), &[], true)? {
                return Err(E::Discard(Discard(format!("create_dst__{}", msg_words(e.msg())))));
            }
        }
        if c.scope != Scope::Database && c.precreate {
            // restore into existing empty tables with the same definitions
            for o in objs.iter().filter(|o| o.table.is_some()) {
                let create = sn[&o.name].create.replace(SRC, &dst(s));
                if let Err(e) = cx.q_on(ch, &create, &[], true)? {
                    return Err(E::Discard(Discard(format!("precreate__{}", msg_words(e.msg())))));
                }
            }
        }
        let sql = restore_sql(c, s, &dests[s], None, &[], c.bset.async_restore);
        if let Err(msg) = run_br(cx, ch, &sql, c.bset.async_restore, "restore")? {
            let f = cx.fail("error", format!("restore_failed__{}", err_class(&msg)), None, msg);
            return Err(E::Fail(f));
        }
        check_restored(cx, c, s, &dst(s), objs, sn, None)?;
        // append the backup rows a second time
        if c.non_empty {
            let app: Vec<usize> = objs.iter().filter(|o| o.appendable).filter_map(|o| o.table).collect();
            if !app.is_empty() {
                let sql = restore_sql(c, s, &dests[s], Some(&app), &["allow_non_empty_tables = 1"], false);
                if let Err(msg) = run_br(cx, ch, &sql, false, "restore")? {
                        return Err(E::Fail(cx.fail("error", format!("restore_non_empty_failed__{}", err_class(&msg)), None, msg)));
                }
                let objs2: Vec<Obj> = objs.iter().filter(|o| o.appendable && o.table.is_some()).cloned().collect();
                let mut sn2 = BTreeMap::new();
                for o in &objs2 {
                    let mut x = sn[&o.name].clone();
                    if c.struct_only == StructOnly::No && !o.no_data {
                        // only the full-row read doubles; the other reads are aggregates
                        x.results.retain(|(n, _)| n == "data");
                        for (_, rows) in x.results.iter_mut() {
                            let mut d = rows.clone();
                            d.extend(rows.iter().cloned());
                            d.sort();
                            *rows = d;
                        }
                    }
                    sn2.insert(o.name.clone(), x);
                }
                let objs2: Vec<Obj> = objs2
                    .into_iter()
                    .map(|mut o| {
                        o.checks.retain(|(n, _)| n == "data");
                        o
                    })
                    .collect();
                check_restored(cx, c, s, &dst(s), &objs2, &sn2, Some("non_empty"))?;
            }
        }
        let _ = ch.q(&format!("DROP DATABASE IF EXISTS {} SYNC", dst(s)));
    }
    // the last backup point restored under the original name, after the source database is dropped
    if c.inplace && c.scope == Scope::Database {
        let s = c.steps.len() - 1;
        let (objs, sn) = &exp[s];
        if let Err(e) = cx.q_on(ch, &format!("DROP DATABASE IF EXISTS {SRC} SYNC"), &[], true)? {
            return Err(E::Discard(Discard(format!("drop_source__{}", msg_words(e.msg())))));
        }
        let sql = format!("RESTORE DATABASE {SRC} FROM {}{}", dests[s], settings_clause(&restore_settings(c, &[])));
        if let Err(msg) = run_br(cx, ch, &sql, false, "restore")? {
            return Err(E::Fail(cx.fail("error", format!("restore_in_place_failed__{}", err_class(&msg)), None, msg)));
        }
        check_restored(cx, c, s, SRC, objs, sn, Some("in_place"))?;
    }
    Ok(())
}

// ---------------------------------------------------------------- property and search

thread_local! {
    /// while shrinking: the coarse signature being shrunk; other failures count as passes
    static TARGET: RefCell<Option<String>> = const { RefCell::new(None) };
    static OLD: RefCell<Option<Rc<Old>>> = const { RefCell::new(None) };
}

fn property(ch: &Ch, c: &Case, st: &mut Stats) {
    let old = OLD.with(|o| o.borrow().clone());
    let t0 = Instant::now();
    let r = run_case(ch, old.as_deref(), c, st);
    *st.timing.entry("case_ms".into()).or_default() += t0.elapsed().as_millis() as u64;
    *st.timing.entry("case_runs".into()).or_default() += 1;
    match r {
        Ok(()) => {}
        Err(E::Discard(d)) => {
            inc(&mut st.discards, d.0);
        }
        Err(E::Fail(f)) => {
            let other = TARGET.with(|t| t.borrow().as_ref().is_some_and(|s| *s != f.coarse));
            if other {
                return;
            }
            match f.class {
                "crash" => panic!("SIG:{}|{}", f.coarse, f.msg),
                "hang" => panic!("SIG:{}|{}", f.coarse, f.msg),
                "logical_error" => panic!("SIG:{}|{}", f.coarse, f.msg),
                "diff" => panic!("SIG:{}|{}", f.coarse, f.msg),
                _ => panic!("SIG:{}|{}", f.coarse, f.msg),
            }
        }
    }
}

fn case_gen(xver_ok: bool) -> impl ephyra::Gen<Value = Case> { (move |g: &mut Source| gen_case(g, xver_ok)).with_shrink(shrink_case) }

#[derive(Serialize, Deserialize)]
struct CaseFile {
    signature: String,
    case: Case,
}

const CASE_JSON: &str = "-- case-json: ";

fn finding_config_note() -> String {
    format!(
        "Server config needed (config.d/p12_backups.xml; replace ROOT with a writable directory):\n{}\n",
        config_xml().replace(&backups_root().display().to_string(), "ROOT")
    )
}

fn write_finding(out: &str, f: &Fail, c: &Case, origin: &str) {
    let sig = f.sig();
    let cf = CaseFile { signature: sig.clone(), case: c.clone() };
    let mut sql = format!("-- signature: {sig}\n-- {origin}\n{CASE_JSON}{}\n", serde_json::to_string(&cf).unwrap());
    sql.push_str(&format!("DROP DATABASE IF EXISTS {SRC} SYNC;\n"));
    for s in 0..c.steps.len() {
        sql.push_str(&format!("DROP DATABASE IF EXISTS {} SYNC;\n", dst(s)));
    }
    sql.push_str(&f.script);
    let detail = format!("signature: {sig}\nclass: {}\n\n{}\n\n{}", f.class, f.msg, finding_config_note());
    let base = std::path::Path::new(out).join("findings").join(&sig);
    let k = std::fs::read_dir(&base).map(|d| d.count()).unwrap_or(0);
    if k >= 5 {
        return;
    }
    chdriver::save_finding(std::path::Path::new(out), &sig, &sql, &detail);
}

fn write_stats(out: &str, cases: u64, st: &Stats, sigs: &BTreeMap<String, u64>, t0: Instant, cov: &serde_json::Value) {
    let el = t0.elapsed().as_secs_f64();
    let mut v = serde_json::to_value(st).unwrap();
    let m = v.as_object_mut().unwrap();
    let disc: u64 = st.discards.values().sum();
    m.insert("cases".into(), cases.into());
    m.insert("discarded".into(), disc.into());
    m.insert("seconds".into(), (el as u64).into());
    m.insert("cases_per_s".into(), serde_json::json!(((cases as f64 / el.max(0.001)) * 100.0).round() / 100.0));
    m.insert("failures_by_signature".into(), serde_json::to_value(sigs).unwrap());
    m.insert("feature_coverage".into(), cov.clone());
    let tmp = format!("{out}/stats.json.tmp");
    std::fs::write(&tmp, serde_json::to_string_pretty(&v).unwrap()).unwrap();
    std::fs::rename(tmp, format!("{out}/stats.json")).unwrap();
}

fn rerun(ch: &Ch, c: &Case) -> Option<Fail> {
    let old = OLD.with(|o| o.borrow().clone());
    let mut scratch = Stats::default();
    match run_case(ch, old.as_deref(), c, &mut scratch) {
        Err(E::Fail(f)) => Some(f),
        _ => None,
    }
}

fn search(seed: u64, secs: u64, out: &str) {
    std::fs::create_dir_all(format!("{out}/findings")).unwrap();
    let (ch, old) = setup_servers();
    if !ch.alive() {
        eprintln!("server {} is not up", ch.n);
        std::process::exit(2);
    }
    let xver_ok = old.is_some();
    OLD.with(|o| *o.borrow_mut() = old.map(Rc::new));
    let ch = Rc::new(ch);
    let t0 = Instant::now();
    let deadline = t0 + Duration::from_secs(secs);
    let st = Rc::new(RefCell::new(Stats::default()));
    let mut cases = 0u64;
    let mut sigs: BTreeMap<String, u64> = BTreeMap::new();
    // quick signatures (feature of the unshrunk case) already shrunk often enough
    let mut quick: BTreeMap<String, u64> = BTreeMap::new();
    let mut last = Instant::now();
    let mut round = 0u64;
    let nullcov = serde_json::Value::Null;
    while Instant::now() < deadline {
        round += 1;
        let rseed = seed.wrapping_mul(1_000_003).wrapping_add(round);
        let left = deadline.saturating_duration_since(Instant::now());
        let budget = left.min(Duration::from_secs(120));
        let mut config = Config::default().seed(rseed).tests(u64::MAX / 2).budget(budget).no_regressions().name("p12_backup");
        config.shrink.timeout_ms = Some(40_000);
        let (ch2, st2) = (ch.clone(), st.clone());
        let mut run = Run::new(&config, case_gen(xver_ok), move |c: Case| property(&ch2, &c, &mut st2.borrow_mut()));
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
        let Some(first) = rerun(&ch, &orig) else {
            *sigs.entry("flaky".into()).or_default() += 1;
            continue;
        };
        let q = first.sig();
        let qn = quick.entry(q.clone()).or_default();
        *qn += 1;
        if *qn > 2 || sigs.get(&q).copied().unwrap_or(0) >= 5 {
            *sigs.entry(q).or_default() += 1;
            continue;
        }
        TARGET.with(|t| *t.borrow_mut() = Some(first.coarse.clone()));
        let ts = Instant::now();
        let shrunk = if first.class == "hang" { orig.clone() } else { run.shrink().cloned().unwrap_or(orig.clone()) };
        *st.borrow_mut().timing.entry("shrink_ms".into()).or_default() += ts.elapsed().as_millis() as u64;
        TARGET.with(|t| *t.borrow_mut() = None);
        let (mut c, mut f) = (shrunk.clone(), rerun(&ch, &shrunk));
        if f.as_ref().map(|f| &f.coarse) != Some(&first.coarse) {
            c = orig.clone();
            f = Some(first.clone());
        }
        let f = f.unwrap();
        let again = rerun(&ch, &c).map(|g| g.sig());
        if again.as_deref() != Some(f.sig().as_str()) {
            *sigs.entry(format!("flaky_{}", f.coarse)).or_default() += 1;
            continue;
        }
        let sig = f.sig();
        *sigs.entry(sig.clone()).or_default() += 1;
        write_finding(out, &f, &c, &format!("search seed {seed} round {round} (ephyra seed {rseed})"));
        eprintln!("FINDING {sig} ({cases} cases)");
    }
    let cov = ch.feature_coverage();
    write_stats(out, cases, &st.borrow(), &sigs, t0, &cov);
    eprintln!("done: {cases} cases, {} signatures", sigs.len());
}

fn repro(path: &str) -> i32 {
    let text = std::fs::read_to_string(path).unwrap();
    let Some(line) = text.lines().find(|l| l.starts_with(CASE_JSON)) else {
        eprintln!("{path}: no `{CASE_JSON}` line");
        return 2;
    };
    let cf: CaseFile = serde_json::from_str(&line[CASE_JSON.len()..]).unwrap();
    let (ch, old) = setup_servers();
    if cf.case.xver && old.is_none() {
        eprintln!("the case needs CLICKHOUSE_PREV_BIN");
        return 2;
    }
    OLD.with(|o| *o.borrow_mut() = old.map(Rc::new));
    for attempt in 0..3 {
        match rerun(&ch, &cf.case) {
            Some(f) if f.sig() == cf.signature => {
                println!("reproduced {} (attempt {}):\n{}", f.sig(), attempt + 1, f.msg);
                return 1;
            }
            Some(f) => println!("different failure {}: {}", f.sig(), f.msg),
            None => println!("passed"),
        }
    }
    0
}

fn sample(seed: u64, n: u64) {
    for i in 0..n {
        let mut g = Source::new(seed.wrapping_add(i), 20);
        let c = gen_case(&mut g, prev_bin().is_some());
        println!("-- case {i}: {} tables, {} backup points, scope {:?}, {:?} {:?}, incremental {}, xver {}", c.tables.len(), c.steps.len(), c.scope, if c.file { "File" } else { "Disk" }, c.fmt, c.incremental, c.xver);
        println!("CREATE DATABASE {SRC};");
        for (j, t) in c.tables.iter().enumerate() {
            println!("{};", create_table(SRC, j, t));
        }
        for s in setup_extra(&c) {
            println!("{s};");
        }
        let mut model = Model::default();
        let mut dests: Vec<String> = vec![];
        for s in 0..c.steps.len() {
            for (j, op) in c.steps[s].iter().enumerate() {
                for stmt in render_op(&mut model, &c, s, j, op) {
                    println!("{};", show(&stmt.sql, &stmt.settings).chars().take(300).collect::<String>());
                }
            }
            let dest = dest_sql(&c, &format!("cX_b{s}{}", c.fmt.ext()));
            let base = if c.incremental && s > 0 { Some(dests[s - 1].clone()) } else { None };
            println!("{};", backup_sql(&c, &dest, base.as_deref()));
            dests.push(dest);
        }
        for s in 0..c.steps.len() {
            println!("{};", restore_sql(&c, s, &dests[s], None, &[], c.bset.async_restore));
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
        Some("search") if args.len() == 5 => search(args[2].parse().unwrap(), args[3].parse().unwrap(), &args[4]),
        Some("repro") if args.len() == 3 => std::process::exit(repro(&args[2])),
        Some("sample") if args.len() == 4 => sample(args[2].parse().unwrap(), args[3].parse().unwrap()),
        _ => {
            eprintln!("usage: p12_backup search <seed> <secs> <out> | repro <case.sql> | sample <seed> <n>");
            std::process::exit(2);
        }
    }
}
