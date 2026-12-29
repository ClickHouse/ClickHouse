//! Case = table schema + cache disks under test + a sequence of operations. Operations refer to
//! targets by index modulo the number of targets, so every subsequence of a case is valid: the shrinker
//! drops and simplifies operations.
use crate::disks::{fps_for, FpScope, CACHES};
use ephyra::Source;
use serde::{Deserialize, Serialize};
use std::ops::ControlFlow;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq)]
pub enum Engine {
    Merge,
    Replacing,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Schema {
    pub engine: Engine,
    pub part_by: bool,
    pub granularity: u32,
    pub wide: bool,
    /// bit 1: minmax(v), 2: bloom_filter(s), 4: set(n)
    pub idx: u8,
    pub s_codec_none: bool,
    /// session `enable_filesystem_cache_on_write_operations`
    pub cow: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Ins {
    pub rows: u32,
    pub seed: u32,
    pub kmod: u32,
    /// a single partition (an INSERT that makes exactly one part when it is one block)
    pub p: Option<u8>,
    /// max number of 16-char hex chunks per string
    pub maxl: u8,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Pred {
    True,
    KRange(u32, u32),
    KMod(u32, u32),
    VGt(i64),
    SLike(char),
    NNull,
    ArrHas(u16),
    PEq(u8),
    Not(Box<Pred>),
    And(Box<Pred>, Box<Pred>),
    Or(Box<Pred>, Box<Pred>),
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub enum QKind {
    Rows(u32),
    Agg,
    Hash,
    Sub,
    /// many groups: external aggregation spills into the temporary data cache
    Group,
}

impl QKind {
    pub fn tag(&self) -> &'static str {
        match self {
            QKind::Rows(_) => "rows",
            QKind::Agg => "agg",
            QKind::Hash => "hash",
            QKind::Sub => "subcolumns",
            QKind::Group => "group",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Query {
    pub kind: QKind,
    pub prewhere: Pred,
    pub where_: Pred,
}

pub type QSet = Vec<(String, String)>;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Op {
    Insert(Ins, Vec<String>),
    /// target index, query, settings, failpoints
    Query(u8, Query, QSet, Vec<String>),
    /// concurrent queries on the targets, with an optional concurrent `SYSTEM DROP FILESYSTEM CACHE`
    Concurrent(Vec<(u8, Query, QSet)>, bool),
    /// None: all caches
    DropCache(Option<u8>),
    SyncCache(u8),
    /// mark, uncompressed, query condition and page caches: the next read goes to the filesystem cache again
    DropOtherCaches,
    Optimize(bool, Vec<String>),
    Update(Pred),
    Delete(Pred),
    LwDelete(Pred),
    DropPartition(u8),
    DetachAttach,
    Restart,
}

impl Op {
    pub fn kind(&self) -> &'static str {
        match self {
            Op::Insert(_, f) if f.is_empty() => "insert",
            Op::Insert(..) => "insert_fp",
            Op::Query(_, _, _, f) if f.is_empty() => "query",
            Op::Query(..) => "query_fp",
            Op::Concurrent(_, false) => "concurrent",
            Op::Concurrent(_, true) => "concurrent_drop",
            Op::DropCache(_) => "drop_cache",
            Op::SyncCache(_) => "sync_cache",
            Op::DropOtherCaches => "drop_other_caches",
            Op::Optimize(_, f) if f.is_empty() => "optimize",
            Op::Optimize(..) => "optimize_fp",
            Op::Update(_) => "update",
            Op::Delete(_) => "delete",
            Op::LwDelete(_) => "lw_delete",
            Op::DropPartition(_) => "drop_partition",
            Op::DetachAttach => "detach_attach",
            Op::Restart => "restart",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Case {
    pub schema: Schema,
    /// indices into `disks::CACHES`, distinct
    pub targets: Vec<u8>,
    pub ops: Vec<Op>,
}

pub const NPART: u8 = 4;

// ---------------------------------------------------------------- query settings

/// query settings applied to the reads of the cache tables only (the reference is read with defaults)
pub const QSETTINGS: &[(&str, &[&str])] = &[
    ("enable_filesystem_cache", &["0", "1"]),
    ("read_from_filesystem_cache_if_exists_otherwise_bypass_cache", &["0", "1"]),
    ("skip_download_if_exceeds_query_cache", &["0", "1"]),
    ("filesystem_cache_max_download_size", &["1000", "65536", "137438953472"]),
    ("filesystem_cache_skip_download_if_exceeds_per_query_cache_write_limit", &["0", "1"]),
    ("filesystem_cache_segments_batch_size", &["0", "1", "2", "3", "20"]),
    ("filesystem_cache_reserve_space_wait_lock_timeout_milliseconds", &["0", "1", "1000"]),
    ("filesystem_cache_wait_for_concurrent_download_timeout_milliseconds", &["0", "1", "1000"]),
    ("filesystem_cache_prefer_bigger_buffer_size", &["0", "1"]),
    ("filesystem_cache_boundary_alignment", &["0", "1", "4096", "100000"]),
    ("filesystem_cache_allow_background_download", &["0", "1"]),
    ("remote_filesystem_read_method", &["'read'", "'threadpool'"]),
    ("remote_filesystem_read_prefetch", &["0", "1"]),
    ("max_read_buffer_size", &["4096", "65536", "1048576"]),
    ("max_read_buffer_size_remote_fs", &["4096", "65536", "1048576"]),
    ("prefetch_buffer_size", &["4096", "1048576"]),
    ("merge_tree_min_bytes_for_concurrent_read", &["0", "1", "1000000"]),
    ("merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem", &["0", "1", "1000000"]),
    ("merge_tree_min_rows_for_concurrent_read_for_remote_filesystem", &["0", "1", "20000"]),
    ("allow_prefetched_read_pool_for_remote_filesystem", &["0", "1"]),
    ("filesystem_prefetch_step_marks", &["0", "1", "5"]),
    ("filesystem_prefetch_step_bytes", &["0", "100000"]),
    ("filesystem_prefetches_limit", &["0", "1", "200"]),
    ("max_threads", &["1", "2", "4", "8"]),
    ("max_block_size", &["7", "100", "65409"]),
    ("use_skip_indexes", &["0", "1"]),
    ("optimize_move_to_prewhere", &["0", "1"]),
    ("optimize_read_in_order", &["0", "1"]),
    ("use_uncompressed_cache", &["0", "1"]),
    ("load_marks_asynchronously", &["0", "1"]),
    ("use_reader_executor", &["0", "1"]),
    ("reader_executor_use_long_connections", &["0", "1"]),
    ("reader_executor_min_bytes_for_seek", &["0", "4096", "2097152"]),
    ("reader_executor_max_tail_for_drain", &["0", "1048576"]),
    ("read_from_filesystem_cache_if_exists_otherwise_cache_temporarily", &["0", "1"]),
    // spill to temporary data, which the server keeps in the cache `p13_c_tmp` (`temporary_data_in_cache`)
    ("max_bytes_before_external_sort", &["1", "1000000"]),
    ("max_bytes_before_external_group_by", &["1", "1000000"]),
];

/// `reader_executor_*` sizes that are valid together (window <= look_ahead / 2, all in [128 KiB, 40 MiB])
const EXECUTOR_SIZES: &[(&str, &str, &str)] = &[
    ("131072", "131072", "262144"),
    ("262144", "131072", "1048576"),
    ("8388608", "1048576", "16777216"),
];

fn gen_qset(g: &mut Source) -> QSet {
    let mut v: QSet = Vec::new();
    let n = *g.weighted(&[(2, 0usize), (3, 2), (4, 5), (2, 9), (1, 16)]);
    for _ in 0..n {
        let (name, vals) = QSETTINGS[g.index(QSETTINGS.len())];
        if v.iter().any(|(k, _)| k == name) {
            continue;
        }
        v.push((name.to_string(), vals[g.index(vals.len())].to_string()));
    }
    // profiles that switch whole code paths on, more often than independent draws would
    let set = |v: &mut QSet, k: &str, x: &str| {
        v.retain(|(n, _)| n != k);
        v.push((k.to_string(), x.to_string()));
    };
    if g.bool_with(0.2) {
        set(&mut v, "use_reader_executor", "1");
    }
    if g.bool_with(0.12) {
        set(&mut v, "max_bytes_before_external_group_by", "1");
    }
    if g.bool_with(0.04) {
        // cancel reads in the middle of downloads: TIMEOUT_EXCEEDED, then later reads see partial segments
        set(&mut v, "max_execution_time", *g.pick(&["0.02", "0.1", "0.3"]));
    }
    // the ReaderExecutor serves only reads without async prefetch (`ReadPipeline::tryBuildReaderExecutor`)
    if v.iter().any(|(k, x)| k == "use_reader_executor" && x == "1") && g.bool_with(0.8) {
        v.retain(|(k, _)| k != "remote_filesystem_read_method");
        v.push(("remote_filesystem_read_method".into(), "'read'".into()));
    }
    // external aggregation needs two-level aggregation
    if v.iter().any(|(k, x)| k == "max_bytes_before_external_group_by" && x == "1") && g.bool_with(0.8) {
        v.push(("group_by_two_level_threshold".into(), "1".into()));
        v.push(("group_by_two_level_threshold_bytes".into(), "1".into()));
    }
    if v.iter().any(|(k, x)| k == "use_reader_executor" && x == "1") && g.bool() {
        let (w, b, l) = EXECUTOR_SIZES[g.index(EXECUTOR_SIZES.len())];
        v.push(("reader_executor_window_size".into(), w.into()));
        v.push(("reader_executor_block_size".into(), b.into()));
        v.push(("reader_executor_plan_look_ahead".into(), l.into()));
    }
    v
}

fn gen_fps(g: &mut Source, scope: FpScope, p: f64) -> Vec<String> {
    if !g.bool_with(p) {
        return vec![];
    }
    let all = fps_for(scope);
    let mut v: Vec<String> = Vec::new();
    for _ in 0..*g.weighted(&[(4, 1usize), (1, 2)]) {
        let f = all[g.index(all.len())].to_string();
        if !v.contains(&f) {
            v.push(f);
        }
    }
    v
}

// ---------------------------------------------------------------- generation

const HEX: &[char] = &['0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 'A', 'B', 'C', 'D', 'E', 'F'];

fn gen_pred(g: &mut Source, depth: u32) -> Pred {
    if depth > 0 && g.bool_with(0.25) {
        let a = Box::new(gen_pred(g, depth - 1));
        return match g.int(0u8..=2) {
            0 => Pred::Not(a),
            1 => Pred::And(a, Box::new(gen_pred(g, depth - 1))),
            _ => Pred::Or(a, Box::new(gen_pred(g, depth - 1))),
        };
    }
    match *g.weighted(&[(3, 0u8), (3, 1), (2, 2), (2, 3), (2, 4), (1, 5), (1, 6), (1, 7)]) {
        0 => Pred::True,
        1 => {
            let a = g.int(0u32..=60000);
            Pred::KRange(a, a + *g.pick(&[10u32, 1000, 20000]))
        }
        2 => Pred::KMod(*g.pick(&[2u32, 3, 7, 100]), g.int(0u32..=1)),
        3 => Pred::VGt(g.int(-1_000_000i64..=1_000_000)),
        4 => Pred::SLike(*g.pick(HEX)),
        5 => Pred::NNull,
        6 => Pred::ArrHas(g.int(0u16..=499)),
        _ => Pred::PEq(g.int(0u8..NPART)),
    }
}

fn gen_query(g: &mut Source) -> Query {
    let kind = match *g.weighted(&[(3, 0u8), (2, 1), (4, 2), (2, 3), (2, 4)]) {
        0 => QKind::Rows(*g.pick(&[1u32, 10, 100, 300])),
        1 => QKind::Agg,
        2 => QKind::Hash,
        3 => QKind::Sub,
        _ => QKind::Group,
    };
    let prewhere = if g.bool_with(0.3) { gen_pred(g, 1) } else { Pred::True };
    let where_ = if g.bool_with(0.6) { gen_pred(g, 2) } else { Pred::True };
    Query { kind, prewhere, where_ }
}

fn gen_ins(g: &mut Source, part_by: bool) -> Ins {
    let rows = match *g.weighted(&[(2, 0u8), (5, 1), (3, 2), (1, 3)]) {
        0 => g.int(0u32..=10),
        1 => g.int(100u32..=3000),
        2 => g.int(5000u32..=30000),
        _ => g.int(50000u32..=100000),
    };
    Ins {
        rows,
        seed: g.int(0u32..=1_000_000),
        kmod: *g.pick(&[50u32, 5000, 100000]),
        p: if part_by && g.bool_with(0.4) { Some(g.int(0u8..NPART)) } else { None },
        maxl: *g.pick(&[0u8, 2, 8, 20, 64]),
    }
}

pub fn gen_case(g: &mut Source) -> Case {
    let schema = Schema {
        engine: if g.bool_with(0.3) { Engine::Replacing } else { Engine::Merge },
        part_by: g.bool(),
        granularity: *g.pick(&[3u32, 64, 1024, 8192]),
        wide: g.bool(),
        idx: g.int(0u8..=7),
        s_codec_none: g.bool_with(0.3),
        cow: g.bool_with(0.7),
    };
    let nt = *g.weighted(&[(3, 1usize), (2, 2)]);
    let mut targets: Vec<u8> = Vec::new();
    while targets.len() < nt {
        let t = g.index(CACHES.len()) as u8;
        if !targets.contains(&t) {
            targets.push(t);
        }
    }
    let nops = g.int(3usize..=24);
    let mut ops = vec![Op::Insert(gen_ins(g, schema.part_by), vec![])];
    for _ in 0..nops {
        let t = g.int(0u8..=1);
        let op = match *g.weighted(&[
            (5, 0u8),
            (12, 1),
            (3, 2),
            (3, 3),
            (1, 4),
            (2, 5),
            (1, 6),
            (1, 7),
            (1, 8),
            (1, 9),
            (1, 10),
            (1, 11),
            (3, 12),
        ]) {
            0 => {
                let ins = gen_ins(g, schema.part_by);
                let fps = if ins.p.is_some() || !schema.part_by { gen_fps(g, FpScope::Write, 0.25) } else { vec![] };
                Op::Insert(ins, fps)
            }
            1 => Op::Query(t, gen_query(g), gen_qset(g), gen_fps(g, FpScope::Read, 0.3)),
            2 => {
                let n = g.int(2usize..=4);
                Op::Concurrent((0..n).map(|_| (g.int(0u8..=1), gen_query(g), gen_qset(g))).collect(), g.bool_with(0.4))
            }
            3 => Op::DropCache(if g.bool_with(0.3) { None } else { Some(t) }),
            4 => Op::SyncCache(t),
            5 => Op::Optimize(g.bool_with(0.7), gen_fps(g, FpScope::Write, 0.2)),
            6 => Op::Update(gen_pred(g, 1)),
            7 => Op::Delete(gen_pred(g, 1)),
            8 => Op::LwDelete(gen_pred(g, 1)),
            9 => Op::DropPartition(g.int(0u8..NPART)),
            10 => Op::DetachAttach,
            12 => Op::DropOtherCaches,
            _ => {
                if g.bool_with(0.3) {
                    Op::Restart
                } else {
                    Op::Query(t, gen_query(g), gen_qset(g), vec![])
                }
            }
        };
        ops.push(op);
    }
    Case { schema, targets, ops }
}

// ---------------------------------------------------------------- shrinking

fn simpler_pred(p: &Pred) -> Vec<Pred> {
    match p {
        Pred::True => vec![],
        Pred::Not(a) => vec![Pred::True, (**a).clone()],
        Pred::And(a, b) | Pred::Or(a, b) => vec![Pred::True, (**a).clone(), (**b).clone()],
        _ => vec![Pred::True],
    }
}

fn simpler_query(q: &Query) -> Vec<Query> {
    let mut v = Vec::new();
    for p in simpler_pred(&q.where_) {
        v.push(Query { where_: p, ..q.clone() });
    }
    for p in simpler_pred(&q.prewhere) {
        v.push(Query { prewhere: p, ..q.clone() });
    }
    if q.kind != QKind::Hash {
        v.push(Query { kind: QKind::Hash, ..q.clone() });
    }
    v
}

fn simpler_qset(s: &QSet) -> Vec<QSet> {
    let mut v = Vec::new();
    if s.len() > 1 {
        v.push(vec![]);
        v.push(s[..s.len() / 2].to_vec());
        v.push(s[s.len() / 2..].to_vec());
    }
    for i in 0..s.len() {
        let mut d = s.clone();
        d.remove(i);
        v.push(d);
    }
    v
}

fn simpler_fps(f: &[String]) -> Vec<Vec<String>> {
    (0..f.len()).filter(|_| f.len() > 1).map(|i| {
        let mut d = f.to_vec();
        d.remove(i);
        d
    }).collect()
}

fn simpler_ins(i: &Ins) -> Vec<Ins> {
    let mut v = Vec::new();
    for r in [0u32, 1, 10, 100, 1000, i.rows / 2] {
        if r < i.rows {
            v.push(Ins { rows: r, ..i.clone() });
        }
    }
    if i.maxl > 0 {
        v.push(Ins { maxl: 0, ..i.clone() });
    }
    v
}

fn simplify_op(op: &Op) -> Vec<Op> {
    let mut v = Vec::new();
    match op {
        Op::Insert(i, f) => {
            for f2 in simpler_fps(f) {
                v.push(Op::Insert(i.clone(), f2));
            }
            for i2 in simpler_ins(i) {
                v.push(Op::Insert(i2, f.clone()));
            }
        }
        Op::Query(t, q, s, f) => {
            if !f.is_empty() {
                // a failure without the failpoint is the simpler case (it then has another signature: the
                // signature filter of the shrinker rejects it unless it is the same failure)
                v.push(Op::Query(*t, q.clone(), s.clone(), vec![]));
            }
            for f2 in simpler_fps(f) {
                v.push(Op::Query(*t, q.clone(), s.clone(), f2));
            }
            for s2 in simpler_qset(s) {
                v.push(Op::Query(*t, q.clone(), s2, f.clone()));
            }
            for q2 in simpler_query(q) {
                v.push(Op::Query(*t, q2, s.clone(), f.clone()));
            }
            if *t != 0 {
                v.push(Op::Query(0, q.clone(), s.clone(), f.clone()));
            }
        }
        Op::Concurrent(qs, d) => {
            if *d {
                v.push(Op::Concurrent(qs.clone(), false));
            }
            for (t, q, s) in qs {
                v.push(Op::Query(*t, q.clone(), s.clone(), vec![]));
            }
            if qs.len() > 2 {
                for i in 0..qs.len() {
                    let mut d2 = qs.clone();
                    d2.remove(i);
                    v.push(Op::Concurrent(d2, *d));
                }
            }
            for i in 0..qs.len() {
                for s2 in simpler_qset(&qs[i].2) {
                    let mut d2 = qs.clone();
                    d2[i].2 = s2;
                    v.push(Op::Concurrent(d2, *d));
                }
            }
        }
        Op::Optimize(fin, f) => {
            for f2 in simpler_fps(f) {
                v.push(Op::Optimize(*fin, f2));
            }
        }
        Op::Update(p) => v.extend(simpler_pred(p).into_iter().map(Op::Update)),
        Op::Delete(p) => v.extend(simpler_pred(p).into_iter().map(Op::Delete)),
        Op::LwDelete(p) => v.extend(simpler_pred(p).into_iter().map(Op::LwDelete)),
        Op::DropCache(Some(_)) => v.push(Op::DropCache(None)),
        _ => {}
    }
    v
}

pub fn shrink_case(c: &Case, visit: &mut dyn FnMut(Case) -> ControlFlow<()>) -> ControlFlow<()> {
    let n = c.ops.len();
    let mut size = (n / 2).max(1);
    loop {
        let mut i = 0;
        while i + size <= n {
            let mut d = c.clone();
            d.ops.drain(i..i + size);
            visit(d)?;
            i += size;
        }
        if size == 1 {
            break;
        }
        size /= 2;
    }
    if c.targets.len() > 1 {
        for j in 0..c.targets.len() {
            let mut d = c.clone();
            d.targets.remove(j);
            visit(d)?;
        }
    }
    for i in 0..n {
        for s in simplify_op(&c.ops[i]) {
            let mut d = c.clone();
            d.ops[i] = s;
            visit(d)?;
        }
    }
    let s = &c.schema;
    let mut simpler = Vec::new();
    if s.idx != 0 {
        simpler.push(Schema { idx: 0, ..s.clone() });
    }
    if s.part_by {
        simpler.push(Schema { part_by: false, ..s.clone() });
    }
    if s.engine == Engine::Replacing {
        simpler.push(Schema { engine: Engine::Merge, ..s.clone() });
    }
    if s.s_codec_none {
        simpler.push(Schema { s_codec_none: false, ..s.clone() });
    }
    if s.granularity != 8192 {
        simpler.push(Schema { granularity: 8192, ..s.clone() });
    }
    for s2 in simpler {
        let mut d = c.clone();
        d.schema = s2;
        visit(d)?;
    }
    ControlFlow::Continue(())
}

// ---------------------------------------------------------------- rendering

pub fn render_pred(p: &Pred) -> String {
    match p {
        Pred::True => "1".into(),
        Pred::KRange(a, b) => format!("k BETWEEN {a} AND {b}"),
        Pred::KMod(m, r) => format!("k % {m} = {r}"),
        Pred::VGt(c) => format!("v > {c}"),
        Pred::SLike(c) => format!("s LIKE '{c}%'"),
        Pred::NNull => "n IS NULL".into(),
        Pred::ArrHas(x) => format!("has(arr, {x})"),
        Pred::PEq(x) => format!("p = {x}"),
        Pred::Not(a) => format!("NOT ({})", render_pred(a)),
        Pred::And(a, b) => format!("({}) AND ({})", render_pred(a), render_pred(b)),
        Pred::Or(a, b) => format!("({}) OR ({})", render_pred(a), render_pred(b)),
    }
}

/// a deterministic query: total ORDER BY or aggregation by the grouping key only
pub fn render_query(q: &Query, table: &str, fin: bool) -> String {
    let from = format!("{table}{}", if fin { " FINAL" } else { "" });
    let mut cond = String::new();
    if !matches!(q.prewhere, Pred::True) {
        cond.push_str(&format!(" PREWHERE {}", render_pred(&q.prewhere)));
    }
    if !matches!(q.where_, Pred::True) {
        cond.push_str(&format!(" WHERE {}", render_pred(&q.where_)));
    }
    match &q.kind {
        QKind::Rows(l) => format!("SELECT k, p, v, s, n, arr FROM {from}{cond} ORDER BY k, p, v, s, n, arr LIMIT {l}"),
        QKind::Agg => format!(
            "SELECT p, count(), sum(v), min(s), max(s), sum(length(s)), countIf(n IS NULL), sum(arraySum(arr)) FROM {from}{cond} GROUP BY p ORDER BY p"
        ),
        QKind::Hash => format!("SELECT count(), sum(cityHash64(k, p, v, s, ifNull(n, -1), arr)) FROM {from}{cond}"),
        QKind::Sub => format!("SELECT count(), sum(length(s)), sum(arr.size0), countIf(n.null), max(k) FROM {from}{cond}"),
        QKind::Group => format!(
            "SELECT g, c, sv, ms FROM (SELECT k % 1000 AS g, count() AS c, sum(v) AS sv, max(s) AS ms FROM {from}{cond} GROUP BY g) ORDER BY sv, g LIMIT 50"
        ),
    }
}

pub fn render_settings(s: &QSet) -> String {
    if s.is_empty() {
        return String::new();
    }
    let kv: Vec<String> = s.iter().map(|(k, v)| format!("{k} = {v}")).collect();
    format!(" SETTINGS {}", kv.join(", "))
}

pub fn render_insert(i: &Ins, table: &str, ver_base: u64) -> String {
    let sd = i.seed;
    let p = match i.p {
        Some(p) => format!("{p}"),
        None => format!("toUInt8(cityHash64(number, {sd}, 3) % {NPART})"),
    };
    format!(
        "INSERT INTO {table} SELECT toUInt32((number * 2654435761 + {sd}) % {km}) AS k, {p} AS p, \
         toInt64(cityHash64(number, {sd}) % 2000001) - 1000000 AS v, \
         arrayStringConcat(arrayMap(i -> hex(cityHash64(number, {sd}, i)), range(cityHash64(number, {sd}, 99) % {ml}))) AS s, \
         if(cityHash64(number, {sd}, 7) % 5 = 0, NULL, toInt32(cityHash64(number, {sd}, 8) % 1000)) AS n, \
         arrayMap(i -> toUInt16(cityHash64(number, {sd}, i, 5) % 500), range(cityHash64(number, {sd}, 6) % 6)) AS arr, \
         {ver_base} + number AS ver FROM numbers({rows})",
        km = i.kmod,
        ml = i.maxl as u32 + 1,
        rows = i.rows
    )
}
